package proxy

import (
	"context"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/registry"
	"github.com/sachhg/pgpilot/internal/router"
	"github.com/sachhg/pgpilot/internal/scram"
)

const (
	fakeUser     = "pgpilot"
	fakePassword = "secret"
)

// fakePG is a tiny stand-in for a Postgres server: enough of the protocol for
// pgpilot's routing to run against it with no database. It speaks SCRAM, the
// simple query protocol and the extended protocol (unnamed and named
// statements, portals, Flush, Sync, COPY FROM STDIN). Every statement it runs
// answers with a row naming the server and the SQL, so a test can see exactly
// where each one went and in what order. A replica refuses writes the way a
// hot standby does.
type fakePG struct {
	name    string
	replica bool
	ln      net.Listener
	lsn     atomic.Uint64 // current WAL position (primary) or replayed one (replica)
	// lsnFails makes pg_current_wal_lsn() fail, like a primary in trouble.
	lsnFails atomic.Bool

	// failParse makes a Parse whose SQL contains it fail, like a statement
	// whose table was dropped since it was first prepared.
	failParse atomic.Value // string
	// wide is the type of the last result column of any statement whose SQL
	// says "wide", like a table column whose type can change. A statement
	// keeps the type it was parsed with, and is refused with 0A000 once that
	// isn't the type any more, as Postgres refuses a cached plan whose
	// result type changed.
	wide atomic.Uint32
	// hidden makes every connection report a statement made with SQL
	// PREPARE, as if a trigger had planted one.
	hidden atomic.Bool
	// hangCancels makes the server take a CancelRequest and then never
	// close the connection, like a backend that's stuck or far away.
	hangCancels atomic.Bool

	mu sync.Mutex
	// cancels is every CancelRequest this server got, in order.
	cancels []fakeCancel
	byPID   map[uint32]*fakeConn
	nextID  int      // connection counter, for row tags
	execs   []string // every statement run, in order
	resets  int      // statement resets run between transactions
	conns   map[net.Conn]bool
	state   map[string]*fakeConn // by connection id
	wg      sync.WaitGroup
}

func startFakePG(t *testing.T, name string, replica bool) *fakePG {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakePG{name: name, replica: replica, ln: ln, conns: map[net.Conn]bool{}, state: map[string]*fakeConn{}, byPID: map[uint32]*fakeConn{}}
	f.failParse.Store("")
	f.wide.Store(textOID)
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns[c] = true
			f.mu.Unlock()
			f.wg.Add(1)
			go func() {
				defer f.wg.Done()
				f.serve(c)
				_ = c.Close()
				f.mu.Lock()
				delete(f.conns, c)
				f.mu.Unlock()
			}()
		}
	}()
	t.Cleanup(f.stop)
	return f
}

func (f *fakePG) addr() string { return f.ln.Addr().String() }

// stop closes the listener and every open connection, like a server going away.
func (f *fakePG) stop() {
	_ = f.ln.Close()
	f.mu.Lock()
	for c := range f.conns {
		_ = c.Close()
	}
	f.mu.Unlock()
	f.wg.Wait()
}

// ran returns the statements this server has run.
func (f *fakePG) ran() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.execs...)
}

// statements returns the named prepared statements on each open connection,
// by connection id.
func (f *fakePG) statements() map[string][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string][]string{}
	for id, fc := range f.state {
		for name := range fc.stmts {
			if name != "" {
				out[id] = append(out[id], name)
			}
		}
	}
	return out
}

// parses counts the Parses this server has run for sql.
func (f *fakePG) parses(sql string) int {
	n := 0
	for _, r := range f.ran() {
		if r == "parse "+sql {
			n++
		}
	}
	return n
}

// dropStatements deletes every statement named name on every connection, the
// way a DEALLOCATE pgpilot can't see would.
func (f *fakePG) dropStatements(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, fc := range f.state {
		delete(fc.stmts, name)
	}
}

func (f *fakePG) record(sql string) {
	f.mu.Lock()
	f.execs = append(f.execs, sql)
	f.mu.Unlock()
}

// fakeConn is one client connection's server-side state.
type fakeConn struct {
	f        *fakePG
	id       string // tags every row, so a test can tell connections apart
	be       *pgproto3.Backend
	tx       byte
	stmts    map[string]string
	params   map[string]int // parameter types each statement declared
	portals  map[string]string
	types    map[string]uint32 // last column type of each statement, and of each portal
	ptypes   map[string]uint32
	skipping bool // after an error in an extended batch, until Sync

	// pid and key are what this connection sent in BackendKeyData.
	pid, key uint32
	// current is the last statement the client sent, and sleeping is set
	// while a pg_sleep runs, for a cancel to close. Both are under f.mu.
	current  string
	sleeping chan struct{}
}

// fakeCancel is one CancelRequest a fakePG got.
type fakeCancel struct {
	conn   string // the connection it named, "" for an unknown key
	during string // that connection's last statement when it arrived
	hit    bool   // it stopped a pg_sleep
}

func (f *fakePG) serve(c net.Conn) {
	be := pgproto3.NewBackend(c, c)
	first, err := be.ReceiveStartupMessage()
	if err != nil {
		return
	}
	if cr, ok := first.(*pgproto3.CancelRequest); ok {
		f.cancel(c, cr)
		return
	}
	f.mu.Lock()
	f.nextID++
	id := fmt.Sprintf("%s#%d", f.name, f.nextID)
	fc := &fakeConn{f: f, id: id, be: be, tx: 'I', stmts: map[string]string{}, params: map[string]int{}, portals: map[string]string{},
		types: map[string]uint32{}, ptypes: map[string]uint32{}, pid: uint32(1000 + f.nextID), key: uint32(f.nextID)*7919 + 17}
	f.mu.Unlock()
	if err := f.startup(be, fc); err != nil {
		return
	}
	f.mu.Lock()
	f.state[id] = fc
	f.byPID[fc.pid] = fc
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(f.state, id)
		delete(f.byPID, fc.pid)
		f.mu.Unlock()
	}()
	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		if !fc.handle(msg) {
			return
		}
	}
}

// cancel acts on a CancelRequest the way Postgres does: a pg_sleep running
// on the connection it names stops with 57014, and otherwise nothing
// happens. It never answers; the caller closes the connection.
func (f *fakePG) cancel(c net.Conn, cr *pgproto3.CancelRequest) {
	if f.hangCancels.Load() {
		_, _ = io.Copy(io.Discard, c) // until the other end gives up
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var got fakeCancel
	if fc := f.byPID[cr.ProcessID]; fc != nil && fc.key == cr.SecretKey {
		got.conn, got.during = fc.id, fc.current
		if fc.sleeping != nil {
			close(fc.sleeping)
			fc.sleeping = nil
			got.hit = true
		}
	}
	f.cancels = append(f.cancels, got)
}

// cancelsSeen returns the CancelRequests this server has got.
func (f *fakePG) cancelsSeen() []fakeCancel {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeCancel(nil), f.cancels...)
}

func (f *fakePG) startup(be *pgproto3.Backend, fc *fakeConn) error {
	srv, err := scram.NewServer(fakePassword, false)
	if err != nil {
		return err
	}
	be.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{scramMechanism}})
	if err := be.Flush(); err != nil {
		return err
	}
	if err := be.SetAuthType(pgproto3.AuthTypeSASL); err != nil {
		return err
	}
	msg, err := be.Receive()
	if err != nil {
		return err
	}
	first, ok := msg.(*pgproto3.SASLInitialResponse)
	if !ok {
		return fmt.Errorf("want SASLInitialResponse, got %T", msg)
	}
	serverFirst, err := srv.HandleClientFirst(string(first.Data))
	if err != nil {
		return err
	}
	be.Send(&pgproto3.AuthenticationSASLContinue{Data: []byte(serverFirst)})
	if err := be.Flush(); err != nil {
		return err
	}
	if err := be.SetAuthType(pgproto3.AuthTypeSASLContinue); err != nil {
		return err
	}
	if msg, err = be.Receive(); err != nil {
		return err
	}
	final, ok := msg.(*pgproto3.SASLResponse)
	if !ok {
		return fmt.Errorf("want SASLResponse, got %T", msg)
	}
	serverFinal, err := srv.HandleClientFinal(string(final.Data))
	if err != nil {
		return err
	}
	be.Send(&pgproto3.AuthenticationSASLFinal{Data: []byte(serverFinal)})
	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.ParameterStatus{Name: "server_version", Value: "16.0"})
	be.Send(&pgproto3.BackendKeyData{ProcessID: fc.pid, SecretKey: fc.key})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	return be.Flush()
}

// handle answers one message and reports whether to keep the connection.
func (fc *fakeConn) handle(msg pgproto3.FrontendMessage) bool {
	be := fc.be
	switch m := msg.(type) {
	case *pgproto3.Query:
		fc.f.mu.Lock()
		delete(fc.stmts, "") // a simple query drops the unnamed statement
		fc.current = m.String
		fc.f.mu.Unlock()
		switch {
		case strings.TrimSpace(m.String) == ";" || m.String == "":
			be.Send(&pgproto3.EmptyQueryResponse{})
		case strings.HasSuffix(m.String, "pg_prepared_statements WHERE from_sql"):
			// The pool's ping: how many statements SQL PREPARE made here.
			n := "0"
			if fc.f.hidden.Load() {
				n = "1"
			}
			be.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("count"), DataTypeOID: 20}}})
			be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte(n)}})
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		default:
			fc.run(m.String, false)
		}
		be.Send(&pgproto3.ReadyForQuery{TxStatus: fc.tx})
		return be.Flush() == nil
	case *pgproto3.Sync:
		fc.skipping = false
		if fc.tx == 'I' {
			delete(fc.portals, "")
		}
		be.Send(&pgproto3.ReadyForQuery{TxStatus: fc.tx})
		return be.Flush() == nil
	case *pgproto3.Flush:
		return be.Flush() == nil
	case *pgproto3.Terminate:
		return false
	}
	if fc.skipping {
		return true
	}
	if fc.tx == 'E' {
		switch m := msg.(type) {
		case *pgproto3.Parse, *pgproto3.Bind:
			// Only ROLLBACK and COMMIT get through in an aborted transaction.
			if p, ok := m.(*pgproto3.Parse); !ok || !isTxEnd(p.Query) {
				if b, ok := m.(*pgproto3.Bind); !ok || !isTxEnd(fc.stmts[b.PreparedStatement]) {
					fc.fail("25P02", "current transaction is aborted, commands ignored until end of transaction block", true)
					return true
				}
			}
		}
	}
	switch m := msg.(type) {
	case *pgproto3.Parse:
		if strings.HasPrefix(m.Query, "pgpilot refuses") {
			fc.fail("42601", `syntax error at or near "pgpilot"`, true)
			return true
		}
		if _, dup := fc.stmts[m.Name]; dup && m.Name != "" {
			fc.fail("42P05", fmt.Sprintf("prepared statement %q already exists", m.Name), true)
			return true
		}
		if bad := fc.f.failParse.Load().(string); bad != "" && strings.Contains(m.Query, bad) {
			if m.Name == "" {
				fc.f.mu.Lock()
				delete(fc.stmts, "")
				fc.f.mu.Unlock()
			}
			fc.fail("42P01", fmt.Sprintf("relation %q does not exist", bad), true)
			return true
		}
		fc.f.record("parse " + m.Query)
		fc.f.mu.Lock()
		fc.stmts[m.Name] = m.Query
		fc.params[m.Name] = len(m.ParameterOIDs)
		fc.types[m.Name] = fc.f.colType(m.Query)
		fc.f.mu.Unlock()
		be.Send(&pgproto3.ParseComplete{})
	case *pgproto3.Bind:
		sql, ok := fc.stmts[m.PreparedStatement]
		if !ok {
			fc.fail("26000", fmt.Sprintf("prepared statement %q does not exist", m.PreparedStatement), true)
			return true
		}
		if want := fc.params[m.PreparedStatement]; want > 0 && want != len(m.Parameters) {
			fc.fail("08P01", fmt.Sprintf("bind message supplies %d parameters, but prepared statement %q requires %d",
				len(m.Parameters), m.PreparedStatement, want), true)
			return true
		}
		if fc.stale(m.PreparedStatement) {
			fc.fail("0A000", "cached plan must not change result type", true)
			return true
		}
		fc.portals[m.DestinationPortal] = sql
		fc.ptypes[m.DestinationPortal] = fc.types[m.PreparedStatement]
		be.Send(&pgproto3.BindComplete{})
	case *pgproto3.Describe:
		typ := fc.ptypes[m.Name]
		if m.ObjectType == 'S' {
			if _, ok := fc.stmts[m.Name]; !ok {
				fc.fail("26000", "prepared statement does not exist", true)
				return true
			}
			be.Send(&pgproto3.ParameterDescription{})
			if fc.stale(m.Name) {
				fc.fail("0A000", "cached plan must not change result type", true)
				return true
			}
			typ = fc.types[m.Name]
		}
		be.Send(fakeRowDescriptionOf(typ))
	case *pgproto3.Execute:
		sql, ok := fc.portals[m.Portal]
		if !ok {
			fc.fail("34000", fmt.Sprintf("portal %q does not exist", m.Portal), true)
			return true
		}
		fc.f.mu.Lock()
		fc.current = sql
		fc.f.mu.Unlock()
		fc.run(sql, true)
	case *pgproto3.Close:
		if m.ObjectType == 'S' {
			fc.f.mu.Lock()
			delete(fc.stmts, m.Name)
			fc.f.mu.Unlock()
		} else {
			delete(fc.portals, m.Name)
		}
		be.Send(&pgproto3.CloseComplete{})
	default:
		fc.fail("08P01", fmt.Sprintf("fake server can't handle %T", msg), true)
	}
	return true
}

func isTxEnd(sql string) bool {
	u := strings.ToUpper(strings.TrimSpace(sql))
	return u == "ROLLBACK" || u == "COMMIT"
}

// raiseRE picks the code and message out of the DO block pgpilot sends to
// refuse a statement.
var sharedNameRE = regexp.MustCompile(`^pgpilot_[0-9]+$`)

var raiseRE = regexp.MustCompile(`ERRCODE = '([0-9A-Z]{5})', MESSAGE = '((?:[^']|'')*)'`)

func fakeRowDescription() *pgproto3.RowDescription { return fakeRowDescriptionOf(textOID) }

const textOID = 25

func fakeRowDescriptionOf(last uint32) *pgproto3.RowDescription {
	if last == 0 {
		last = textOID
	}
	return &pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
		{Name: []byte("server"), DataTypeOID: textOID, DataTypeSize: -1, TypeModifier: -1},
		{Name: []byte("sql"), DataTypeOID: textOID, DataTypeSize: -1, TypeModifier: -1},
		{Name: []byte("conn"), DataTypeOID: last, DataTypeSize: -1, TypeModifier: -1},
	}}
}

// colType is the type of the last result column of sql right now.
func (f *fakePG) colType(sql string) uint32 {
	if strings.Contains(sql, "wide") {
		return f.wide.Load()
	}
	return textOID
}

// stale reports whether statement name returns another type than it did
// when it was parsed.
func (fc *fakeConn) stale(name string) bool {
	return fc.types[name] != fc.f.colType(fc.stmts[name])
}

func (fc *fakeConn) fail(code, message string, extended bool) {
	fc.be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: code, Message: message})
	if fc.tx == 'T' {
		fc.tx = 'E'
	}
	if extended {
		fc.skipping = true
	}
}

// run executes one statement, sending its rows and command tag.
func (fc *fakeConn) run(sql string, extended bool) {
	f, be := fc.f, fc.be
	upper := strings.ToUpper(strings.TrimSpace(sql))
	reset := strings.HasPrefix(upper, "SELECT PG_CATALOG.COUNT(*) FROM PG_CATALOG.PG_PREPARED_STATEMENTS")
	if upper != "SELECT PG_CURRENT_WAL_LSN()" && upper != "DISCARD ALL" && upper != "ROLLBACK" && !reset {
		f.record(sql)
	}
	switch {
	case upper == "BEGIN":
		fc.tx = 'T'
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
	case upper == "COMMIT" || upper == "ROLLBACK":
		fc.tx = 'I'
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte(upper)})
	case upper == "DISCARD ALL", upper == "DEALLOCATE ALL":
		f.mu.Lock()
		fc.stmts = map[string]string{}
		f.mu.Unlock()
		fc.portals = map[string]string{}
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte(upper)})
	case reset:
		// One of pgpilot's statement resets. The fake has no SQL PREPARE, so
		// nothing is ever planted. The one between transactions keeps
		// pgpilot's shared prepared statements and deallocates the rest.
		be.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("count"), DataTypeOID: 20}}})
		be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("0")}})
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		f.mu.Lock()
		f.resets++
		f.mu.Unlock()
		if !strings.Contains(upper, "CLOSE ALL;") {
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte("DO")})
			return
		}
		fc.portals = map[string]string{}
		f.mu.Lock()
		for name := range fc.stmts {
			if name != "" && !sharedNameRE.MatchString(name) {
				delete(fc.stmts, name)
			}
		}
		f.mu.Unlock()
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("DISCARD SEQUENCES")})
	case strings.HasPrefix(upper, "DEALLOCATE "):
		name := strings.TrimSpace(sql[len("DEALLOCATE "):])
		f.mu.Lock()
		_, ok := fc.stmts[name]
		delete(fc.stmts, name)
		f.mu.Unlock()
		if !ok {
			fc.fail("26000", fmt.Sprintf("prepared statement %q does not exist", name), extended)
			return
		}
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("DEALLOCATE")})
	case strings.HasPrefix(upper, "DO $PGPILOT$"):
		if m := raiseRE.FindStringSubmatch(sql); m != nil {
			fc.fail(m[1], strings.ReplaceAll(m[2], "''", "'"), extended)
			return
		}
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("DO")})
	case upper == "SELECT PG_CURRENT_WAL_LSN()" && f.lsnFails.Load():
		fc.fail("XX000", "could not read the WAL position", extended)
	case strings.HasPrefix(upper, "SELECT PG_SLEEP("), strings.HasPrefix(upper, "SELECT SLOW_READ("):
		// slow_read is pg_sleep under a name routing takes for a read,
		// since pg_sleep is volatile and goes to the primary.
		if !fc.sleep(upper) {
			fc.fail("57014", "canceling statement due to user request", extended)
			return
		}
		if !extended {
			be.Send(fakeRowDescription())
		}
		be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte(f.name), []byte(sql), []byte(fc.id)}})
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
	case upper == "SELECT PG_CURRENT_WAL_LSN()":
		be.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("lsn"), DataTypeOID: 25}}})
		be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte(fmt.Sprintf("0/%X", f.lsn.Load()))}})
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
	case strings.HasPrefix(upper, "SELECT"), strings.HasPrefix(upper, "SHOW"):
		if !extended {
			be.Send(fakeRowDescription())
		}
		be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte(f.name), []byte(sql), []byte(fc.id)}})
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
	case strings.HasPrefix(upper, "SET"):
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SET")})
	case f.replica:
		fc.fail("25006", "cannot execute "+sql+" in a read-only transaction", extended)
	case strings.HasPrefix(upper, "COPY"):
		fc.copyIn()
	default:
		f.lsn.Add(1)
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 1")})
	}
}

// sleep plays pg_sleep(n) and reports whether it ran to the end, rather
// than being cancelled.
func (fc *fakeConn) sleep(upper string) bool {
	arg := upper[strings.IndexByte(upper, '(')+1:]
	secs, err := strconv.ParseFloat(strings.TrimSuffix(arg, ")"), 64)
	if err != nil {
		secs = 5
	}
	ch := make(chan struct{})
	fc.f.mu.Lock()
	fc.sleeping = ch
	fc.f.mu.Unlock()
	t := time.NewTimer(time.Duration(secs * float64(time.Second)))
	defer t.Stop()
	select {
	case <-ch:
		return false
	case <-t.C:
		fc.f.mu.Lock()
		if fc.sleeping == ch {
			fc.sleeping = nil
		}
		fc.f.mu.Unlock()
		return true
	}
}

// copyIn plays COPY FROM STDIN: it reads CopyData until CopyDone, ignoring
// Flush and Sync on the way, as the server does in copy-in mode.
func (fc *fakeConn) copyIn() {
	be := fc.be
	be.Send(&pgproto3.CopyInResponse{ColumnFormatCodes: []uint16{0}})
	if be.Flush() != nil {
		return
	}
	rows := 0
	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		switch msg.(type) {
		case *pgproto3.CopyData:
			rows++
		case *pgproto3.CopyDone:
			fc.f.lsn.Add(1)
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte(fmt.Sprintf("COPY %d", rows))})
			return
		case *pgproto3.CopyFail:
			fc.fail("57014", "COPY from stdin failed", true)
			return
		}
	}
}

// fakeRegistryConn answers the registry's health query for a fakePG.
type fakeRegistryConn struct{ f *fakePG }

func (c fakeRegistryConn) QueryRow(context.Context, string) ([]string, error) {
	recovery := "f"
	if c.f.replica {
		recovery = "t"
	}
	return []string{recovery, fmt.Sprintf("0/%X", c.f.lsn.Load()), "0"}, nil
}

func (fakeRegistryConn) Close() error { return nil }

// fakeCluster is a routing proxy in front of a fake primary and two fake
// replicas.
type fakeCluster struct {
	primary, r1, r2 *fakePG
	metrics         *metrics.Metrics
	registry        *registry.Registry
	addr            string
}

// withStatementLimit sets pool.max_prepared_statements.
func withStatementLimit(n int) func(*Config) {
	return func(c *Config) { c.Users.Pool.MaxPreparedStatements = &n }
}

// startFakeCluster runs a routing proxy over fake backends. The registry polls
// every pollEvery; a long interval freezes what it saw first, so a test can
// break a backend without the registry noticing. opts adjust the proxy config
// before the proxy starts.
func startFakeCluster(t *testing.T, mode string, pollEvery time.Duration, opts ...func(*Config)) *fakeCluster {
	t.Helper()
	fc := &fakeCluster{
		primary: startFakePG(t, "primary", false),
		r1:      startFakePG(t, "replica1", true),
		r2:      startFakePG(t, "replica2", true),
		metrics: metrics.New(),
	}
	byAddr := map[string]*fakePG{fc.primary.addr(): fc.primary, fc.r1.addr(): fc.r1, fc.r2.addr(): fc.r2}
	cfg := &config.Config{
		Primary:  fc.primary.addr(),
		Replicas: []string{fc.r1.addr(), fc.r2.addr()},
		Users:    []config.User{{Name: fakeUser, Password: fakePassword}},
		Fencing:  config.Fencing{Mode: mode, BoundedMs: 100},
	}
	mgr := backend.NewManager(cfg.Primary, map[string]string{fakeUser: fakePassword}, backend.NewDialer(backend.DialerConfig{}),
		backend.PoolConfig{MaxSize: 4, AcquireTimeout: 2 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)

	fc.registry = registry.New(registry.Config{
		Interval: pollEvery,
		Logger:   discardLogger(),
		Dialer: func(_ context.Context, addr string) (registry.Conn, error) {
			return fakeRegistryConn{byAddr[addr]}, nil
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	fc.registry.Start(ctx, []registry.Backend{
		{Name: "primary", Addr: fc.primary.addr()},
		{Name: "replica1", Addr: fc.r1.addr()},
		{Name: "replica2", Addr: fc.r2.addr()},
	})

	pcfg := Config{
		ListenAddr: "127.0.0.1:0", Users: cfg, Manager: mgr, Registry: fc.registry,
		Policy: router.NewRoundRobin(), Metrics: fc.metrics, Logger: discardLogger(),
	}
	for _, opt := range opts {
		opt(&pcfg)
	}
	srv, err := New(pcfg)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := srv.Listen()
	if err != nil {
		t.Fatal(err)
	}
	fc.addr = addr.String()
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		fc.registry.Wait()
		<-done
	})

	deadline := time.Now().Add(3 * time.Second)
	for {
		healthy := 0
		for _, s := range fc.registry.Snapshot() {
			if s.Healthy {
				healthy++
			}
		}
		if healthy == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fake backends never polled healthy")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return fc
}

// waitReplayed waits until the registry has seen both replicas at lsn.
func (fc *fakeCluster) waitReplayed(t *testing.T, lsn uint64) {
	t.Helper()
	fc.r1.lsn.Store(lsn)
	fc.r2.lsn.Store(lsn)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		caught := 0
		for _, s := range fc.registry.Snapshot() {
			if s.Role == registry.RoleReplica && s.LSN >= lsn {
				caught++
			}
		}
		if caught == 2 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("registry never saw the replicas catch up")
}

// fakeClient is a raw protocol client talking to the proxy.
type fakeClient struct {
	t    *testing.T
	conn net.Conn
	fe   *pgproto3.Frontend
	// pid and key are what the proxy sent in BackendKeyData.
	pid, key uint32
}

func (fc *fakeCluster) connect(t *testing.T) *fakeClient {
	t.Helper()
	conn, err := net.Dial("tcp", fc.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	startup, _ := (&pgproto3.StartupMessage{
		ProtocolVersion: protocolVersion3,
		Parameters:      map[string]string{"user": fakeUser, "database": fakeUser},
	}).Encode(nil)
	if _, err := conn.Write(startup); err != nil {
		t.Fatal(err)
	}
	fe := pgproto3.NewFrontend(conn, conn)
	if err := scramHandshakeOn(fe, fakePassword); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	c := &fakeClient{t: t, conn: conn, fe: fe}
	for _, m := range c.untilReady().msgs {
		if k, ok := m.(*pgproto3.BackendKeyData); ok {
			c.pid, c.key = k.ProcessID, k.SecretKey
		}
	}
	return c
}

// send writes messages in a single write, the way a pipelining client does.
func (c *fakeClient) send(msgs ...pgproto3.FrontendMessage) {
	c.t.Helper()
	if _, err := c.conn.Write(wire(c.t, msgs...)); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

func (c *fakeClient) recv() pgproto3.BackendMessage {
	c.t.Helper()
	msg, err := c.fe.Receive()
	if err != nil {
		c.t.Fatalf("receive: %v", err)
	}
	return msg
}

// reply is what the client got back up to one ReadyForQuery.
type reply struct {
	msgs   []pgproto3.BackendMessage
	rows   [][2]string // (server, sql) of each DataRow
	conns  []string    // the connection that produced each DataRow
	err    *pgproto3.ErrorResponse
	status byte
}

func (r reply) has(want pgproto3.BackendMessage) bool {
	for _, m := range r.msgs {
		if fmt.Sprintf("%T", m) == fmt.Sprintf("%T", want) {
			return true
		}
	}
	return false
}

// untilReady reads to the next ReadyForQuery.
func (c *fakeClient) untilReady() reply {
	c.t.Helper()
	var r reply
	for {
		switch m := c.recv().(type) {
		case *pgproto3.ReadyForQuery:
			r.status = m.TxStatus
			return r
		case *pgproto3.DataRow:
			var row [2]string
			for i := 0; i < len(m.Values) && i < 2; i++ {
				row[i] = string(m.Values[i])
			}
			r.rows = append(r.rows, row)
			if len(m.Values) > 2 {
				r.conns = append(r.conns, string(m.Values[2]))
			}
			r.msgs = append(r.msgs, m)
		case *pgproto3.ErrorResponse:
			e := *m
			r.err = &e
			r.msgs = append(r.msgs, m)
		default:
			r.msgs = append(r.msgs, m)
		}
	}
}

// exec sends one unnamed batch for sql and returns its reply.
func (c *fakeClient) exec(sql string) reply {
	c.t.Helper()
	c.send(append(unnamedExec(sql), &pgproto3.Sync{})...)
	return c.untilReady()
}

// servedBy returns the server that ran the batch's single row.
func (c *fakeClient) servedBy(sql string) string {
	c.t.Helper()
	server, _ := c.servedOn(sql)
	return server
}

// servedOn returns the server and the connection that ran the batch's single
// row.
func (c *fakeClient) servedOn(sql string) (server, conn string) {
	c.t.Helper()
	r := c.exec(sql)
	if r.err != nil {
		c.t.Fatalf("%q failed: %s %s", sql, r.err.Code, r.err.Message)
	}
	if len(r.rows) != 1 || len(r.conns) != 1 {
		c.t.Fatalf("%q returned %d rows, want 1", sql, len(r.rows))
	}
	return r.rows[0][0], r.conns[0]
}

func isReplica(server string) bool { return strings.HasPrefix(server, "replica") }

// routingCount reads one routing_decisions_total series from the metrics.
func routingCount(t *testing.T, m *metrics.Metrics, target, reason string) bool {
	t.Helper()
	return strings.Contains(scrapeMetrics(t, m),
		fmt.Sprintf(`pgpilot_routing_decisions_total{reason=%q,target=%q}`, reason, target))
}

// startFakeTxProxy runs a transaction-pooling proxy (no replicas) over one fake
// primary, with a pool of maxSize connections.
func startFakeTxProxy(t *testing.T, maxSize int, opts ...func(*Config)) (*fakeCluster, *fakePG) {
	t.Helper()
	primary := startFakePG(t, "primary", false)
	cfg := &config.Config{
		Primary: primary.addr(),
		Users:   []config.User{{Name: fakeUser, Password: fakePassword}},
		Pool:    config.Pool{Mode: config.ModeTransaction},
	}
	mgr := backend.NewManager(cfg.Primary, map[string]string{fakeUser: fakePassword}, backend.NewDialer(backend.DialerConfig{}),
		backend.PoolConfig{MaxSize: maxSize, AcquireTimeout: 2 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	pcfg := Config{ListenAddr: "127.0.0.1:0", Users: cfg, Manager: mgr, Logger: discardLogger()}
	for _, o := range opts {
		o(&pcfg)
	}
	srv, err := New(pcfg)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := srv.Listen()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return &fakeCluster{primary: primary, addr: addr.String()}, primary
}
