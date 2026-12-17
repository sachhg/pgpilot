package proxy

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
)

// prepare is what pgx sends to prepare a named statement.
func (c *fakeClient) prepare(name, sql string) reply {
	c.t.Helper()
	c.send(&pgproto3.Parse{Name: name, Query: sql}, &pgproto3.Describe{ObjectType: 'S', Name: name}, &pgproto3.Sync{})
	return c.untilReady()
}

// execNamed runs a named statement the way pgx does once it's prepared.
func (c *fakeClient) execNamed(name string) reply {
	c.t.Helper()
	c.send(&pgproto3.Bind{PreparedStatement: name}, &pgproto3.Describe{ObjectType: 'P'}, &pgproto3.Execute{}, &pgproto3.Sync{})
	return c.untilReady()
}

// mustRow checks a reply carries exactly one row for sql, and returns the
// server that ran it.
func mustRow(t *testing.T, r reply, sql string) string {
	t.Helper()
	if r.err != nil {
		t.Fatalf("%q failed: %s %s", sql, r.err.Code, r.err.Message)
	}
	if len(r.rows) != 1 || r.rows[0][1] != sql {
		t.Fatalf("rows = %q, want one row for %q", r.rows, sql)
	}
	if r.has(&pgproto3.ParseComplete{}) && !r.has(&pgproto3.BindComplete{}) {
		t.Fatalf("unexpected reply shape %T", r.msgs)
	}
	return r.rows[0][0]
}

// noParseComplete fails if a ParseComplete the client never asked for got
// through.
func noParseComplete(t *testing.T, r reply) {
	t.Helper()
	if r.has(&pgproto3.ParseComplete{}) {
		t.Error("a replayed Parse's ParseComplete reached the client")
	}
}

// allStatements lists every named statement on a fake server's connections.
func allStatements(f *fakePG) []string {
	var out []string
	for _, names := range f.statements() {
		out = append(out, names...)
	}
	return out
}

func TestNamed_RenamedOnTheServer(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	r := c.prepare("stmtcache_1", "SELECT 7")
	if r.err != nil || !r.has(&pgproto3.ParseComplete{}) || !r.has(&pgproto3.ParameterDescription{}) {
		t.Fatalf("prepare: err=%v msgs=%T", r.err, r.msgs)
	}
	for i := 0; i < 4; i++ {
		if server := mustRow(t, c.execNamed("stmtcache_1"), "SELECT 7"); !isReplica(server) {
			t.Fatalf("execution %d ran on %s, want a replica", i, server)
		}
	}
	for _, f := range []*fakePG{fc.primary, fc.r1, fc.r2} {
		for _, name := range allStatements(f) {
			if !strings.HasPrefix(name, "pgpilot_") {
				t.Errorf("%s has a statement named %q; the client's names shouldn't reach a pooled backend", f.name, name)
			}
		}
	}
	if !routingCount(t, fc.metrics, metrics.TargetReplica, metrics.ReasonRead) {
		t.Error("no replica/read routing decision recorded")
	}
}

func TestNamed_ReplayedOnAFreshBackend(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 42")

	// Round robin alternates the replicas, so the executions land on both:
	// each needs the statement replayed once, and only once.
	for i := 0; i < 6; i++ {
		r := c.execNamed("s1")
		mustRow(t, r, "SELECT 42")
		noParseComplete(t, r)
	}
	for _, f := range []*fakePG{fc.r1, fc.r2} {
		if n := f.parses("SELECT 42"); n != 1 {
			t.Errorf("%s parsed the statement %d times, want 1 (it should stay cached)", f.name, n)
		}
	}
}

func TestNamed_WriteGoesToPrimaryAndFences(t *testing.T) {
	fc := startFakeCluster(t, config.FenceStrict, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("w", "UPDATE t SET v = $1")
	c.prepare("r", "SELECT v FROM t")

	r := c.execNamed("w")
	if r.err != nil {
		t.Fatalf("named write failed (a replica would refuse it): %s", r.err.Message)
	}
	if got := fc.primary.ran(); got[len(got)-1] != "UPDATE t SET v = $1" {
		t.Fatalf("primary ran %q, want the UPDATE last", got)
	}
	// The replicas haven't replayed the write, so a strict read falls back.
	if server := mustRow(t, c.execNamed("r"), "SELECT v FROM t"); server != "primary" {
		t.Errorf("read after write served by %s, want the primary (fence)", server)
	}
	fc.waitReplayed(t, fc.primary.lsn.Load())
	if server := mustRow(t, c.execNamed("r"), "SELECT v FROM t"); !isReplica(server) {
		t.Errorf("read after the replicas caught up served by %s, want a replica", server)
	}
}

func TestNamed_SharedAcrossSessions(t *testing.T) {
	// One connection, two clients. Each client's Parse is a real one, but
	// after that every execution, by either client, uses the newest copy on
	// the connection: nothing is parsed per execution.
	fc, primary := startFakeTxProxy(t, 1)
	a := fc.connect(t)
	if r := a.prepare("a1", "SELECT 11"); r.err != nil {
		t.Fatal(r.err.Message)
	}
	b := fc.connect(t) // needs the connection a just released
	r := b.prepare("b1", "SELECT 11")
	if r.err != nil || !r.has(&pgproto3.ParseComplete{}) {
		t.Fatalf("b's prepare: err=%v msgs=%T, want a ParseComplete", r.err, r.msgs)
	}
	if r := b.prepare("b2", "SELECT 12"); r.err != nil {
		t.Fatal(r.err.Message)
	}
	for i := 0; i < 3; i++ {
		mustRow(t, a.execNamed("a1"), "SELECT 11")
		mustRow(t, b.execNamed("b1"), "SELECT 11")
		mustRow(t, b.execNamed("b2"), "SELECT 12")
	}
	if n := primary.parses("SELECT 11"); n != 2 {
		t.Errorf("SELECT 11 parsed %d times, want once per session", n)
	}
	if n := primary.parses("SELECT 12"); n != 1 {
		t.Errorf("SELECT 12 parsed %d times, want 1", n)
	}
	// A name a client picked means nothing to another client.
	a.send(&pgproto3.Bind{PreparedStatement: "b2"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := a.untilReady(); r.err == nil || r.err.Code != "26000" || !strings.Contains(r.err.Message, `"b2"`) {
		t.Errorf("a binding b's statement: err=%v, want 26000 for b2", r.err)
	}
}

func TestNamed_EvictsLeastRecentlyUsed(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1, withStatementLimit(2))
	c := fc.connect(t)
	sqls := []string{"SELECT 1", "SELECT 2", "SELECT 3", "SELECT 4"}
	for i, sql := range sqls {
		if r := c.prepare(fmt.Sprintf("s%d", i), sql); r.err != nil {
			t.Fatalf("prepare %d: %s", i, r.err.Message)
		}
		if n := len(allStatements(primary)); n > 2 {
			t.Fatalf("after preparing %d statements the connection holds %d, want at most 2", i+1, n)
		}
	}
	// Every statement still works: an evicted one is replayed.
	for round := 0; round < 2; round++ {
		for i, sql := range sqls {
			r := c.execNamed(fmt.Sprintf("s%d", i))
			mustRow(t, r, sql)
			noParseComplete(t, r)
			if n := len(allStatements(primary)); n > 2 {
				t.Fatalf("the connection holds %d statements, want at most 2", n)
			}
		}
	}
	// The most recently used statement stays: running it again doesn't parse.
	before := primary.parses("SELECT 4")
	mustRow(t, c.execNamed("s3"), "SELECT 4")
	if primary.parses("SELECT 4") != before {
		t.Error("the most recently used statement was evicted")
	}
}

func TestNamed_CloseForgetsTheNameButKeepsTheStatement(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 5")
	mustRow(t, c.execNamed("s1"), "SELECT 5")

	c.send(&pgproto3.Close{ObjectType: 'S', Name: "s1"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil || !r.has(&pgproto3.CloseComplete{}) {
		t.Fatalf("close: err=%v msgs=%T, want CloseComplete", r.err, r.msgs)
	}
	c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" || !strings.Contains(r.err.Message, `"s1"`) {
		t.Fatalf("bind after close: err=%v, want 26000 naming s1", r.err)
	}
	// Closing a name the session doesn't have is fine, as in Postgres.
	c.send(&pgproto3.Close{ObjectType: 'S', Name: "nope"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil || !r.has(&pgproto3.CloseComplete{}) {
		t.Fatalf("close of an unknown name: err=%v", r.err)
	}

	// Preparing it again is a real Parse, like any client Parse.
	before := fc.r1.parses("SELECT 5") + fc.r2.parses("SELECT 5")
	for i := 0; i < 2; i++ {
		if r := c.prepare("s1", "SELECT 5"); r.err != nil || !r.has(&pgproto3.ParseComplete{}) {
			t.Fatalf("re-prepare: err=%v", r.err)
		}
		mustRow(t, c.execNamed("s1"), "SELECT 5")
		c.send(&pgproto3.Close{ObjectType: 'S', Name: "s1"}, &pgproto3.Sync{})
		c.untilReady()
	}
	if after := fc.r1.parses("SELECT 5") + fc.r2.parses("SELECT 5"); after < before+2 {
		t.Errorf("replicas parsed SELECT 5 %d times after %d, want a Parse per prepare", after, before)
	}
}

func TestNamed_DescribeStatementReplays(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.send(&pgproto3.Parse{Name: "s1", Query: "SELECT 3"}, &pgproto3.Sync{})
	c.untilReady()
	for i := 0; i < 3; i++ {
		c.send(&pgproto3.Describe{ObjectType: 'S', Name: "s1"}, &pgproto3.Sync{})
		r := c.untilReady()
		if r.err != nil || !r.has(&pgproto3.ParameterDescription{}) || !r.has(&pgproto3.RowDescription{}) {
			t.Fatalf("describe %d: err=%v msgs=%T", i, r.err, r.msgs)
		}
		noParseComplete(t, r)
	}
}

func TestNamed_ReplayErrorReachesTheClient(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("s1", "SELECT * FROM gone")

	// The table is gone on every replica now, so wherever the next execution
	// lands that doesn't have the statement yet, replaying it fails. The
	// client sees that error, as Postgres would report when re-planning,
	// not a complaint about a statement it never named.
	fc.r1.failParse.Store("gone")
	fc.r2.failParse.Store("gone")
	sawReplayError := false
	for i := 0; i < 2; i++ {
		r := c.execNamed("s1")
		switch {
		case r.err != nil:
			if r.err.Code != "42P01" {
				t.Fatalf("execution %d: error %s %s, want the replay's 42P01", i, r.err.Code, r.err.Message)
			}
			sawReplayError = true
		default:
			mustRow(t, r, "SELECT * FROM gone") // the replica that already had it
		}
		if r.status != 'I' {
			t.Fatalf("status %q after execution %d", r.status, i)
		}
	}
	if !sawReplayError {
		t.Fatal("no execution needed a replay")
	}

	// The session carries on, and once the table is back the replay works.
	fc.r1.failParse.Store("")
	fc.r2.failParse.Store("")
	for i := 0; i < 2; i++ {
		r := c.execNamed("s1")
		mustRow(t, r, "SELECT * FROM gone")
		noParseComplete(t, r)
	}
}

func TestNamed_ErrorsUseTheClientsNames(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.send(&pgproto3.Parse{Name: "two", Query: "SELECT $1::int + $2::int", ParameterOIDs: []uint32{23, 23}}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil {
		t.Fatal(r.err.Message)
	}

	c.send(&pgproto3.Bind{PreparedStatement: "two", Parameters: [][]byte{[]byte("1")}}, &pgproto3.Execute{}, &pgproto3.Sync{})
	r := c.untilReady()
	if r.err == nil || !strings.Contains(r.err.Message, `prepared statement "two"`) {
		t.Errorf("parameter count error = %v, want it to name the client's statement", r.err)
	}

	// Reusing a name without closing it fails the way it does in Postgres.
	c.send(&pgproto3.Parse{Name: "two", Query: "SELECT 2"}, &pgproto3.Sync{})
	r = c.untilReady()
	if r.err == nil || r.err.Code != "42P05" || !strings.Contains(r.err.Message, `"two"`) {
		t.Errorf("duplicate Parse: err=%v, want 42P05 naming two", r.err)
	}
	// And the statement keeps its first meaning.
	c.send(&pgproto3.Bind{PreparedStatement: "two", Parameters: [][]byte{[]byte("1"), []byte("2")}}, &pgproto3.Execute{}, &pgproto3.Sync{})
	mustRow(t, c.untilReady(), "SELECT $1::int + $2::int")

	// A name that looks like one of pgpilot's own still means nothing.
	c.send(&pgproto3.Bind{PreparedStatement: "pgpilot_1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	r = c.untilReady()
	if r.err == nil || r.err.Code != "26000" || !strings.Contains(r.err.Message, `"pgpilot_1"`) {
		t.Errorf("bind of pgpilot_1: err=%v, want 26000 naming it", r.err)
	}
}

func TestNamed_PipelinedWithUnnamed(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	// Named and unnamed units in one write, with a write in the middle so they
	// all go to the primary, in order.
	var msgs []pgproto3.FrontendMessage
	msgs = append(msgs, &pgproto3.Parse{Name: "n1", Query: "SELECT 'n1'"}, &pgproto3.Bind{PreparedStatement: "n1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	msgs = append(append(msgs, unnamedExec("SELECT 'u'")...), &pgproto3.Sync{})
	msgs = append(msgs, &pgproto3.Bind{PreparedStatement: "n1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	msgs = append(msgs, &pgproto3.Parse{Name: "w", Query: "UPDATE t SET v = 3"}, &pgproto3.Bind{PreparedStatement: "w"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	msgs = append(msgs, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{}) // the unnamed statement from unit 2
	c.send(msgs...)

	for i, want := range []string{"SELECT 'n1'", "SELECT 'u'", "SELECT 'n1'", "", "SELECT 'u'"} {
		r := c.untilReady()
		if want == "" {
			if r.err != nil || len(r.rows) != 0 {
				t.Fatalf("unit %d: err=%v rows=%q, want the UPDATE's tag", i, r.err, r.rows)
			}
			continue
		}
		if server := mustRow(t, r, want); server != "primary" {
			t.Errorf("unit %d ran on %s, want the primary", i, server)
		}
	}

	// A pipeline of reads that all use a statement the replica doesn't have
	// yet replays it at the start of each unit: a unit can't count on a
	// replay in another one, which might have failed.
	c.send(&pgproto3.Parse{Name: "p", Query: "SELECT 'p'"}, &pgproto3.Sync{})
	c.untilReady()
	fc.waitReplayed(t, fc.primary.lsn.Load())
	msgs = nil
	for i := 0; i < 3; i++ {
		msgs = append(msgs, &pgproto3.Bind{PreparedStatement: "p"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	}
	c.send(msgs...)
	for i := 0; i < 3; i++ {
		r := c.untilReady()
		mustRow(t, r, "SELECT 'p'")
		noParseComplete(t, r)
	}
	for _, f := range []*fakePG{fc.r1, fc.r2} {
		if n := f.parses("SELECT 'p'"); n > 3 {
			t.Errorf("%s parsed the pipelined statement %d times, want at most once per unit", f.name, n)
		}
	}
}

func TestNamed_FailedReplayIsNotTrustedByTheNextUnit(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("g", "SELECT * FROM gone")
	fc.r1.failParse.Store("gone")
	fc.r2.failParse.Store("gone")
	// Both units need a replay on a replica that doesn't have the statement.
	// Each must report why the replay failed, not that the statement is
	// missing.
	var msgs []pgproto3.FrontendMessage
	for i := 0; i < 2; i++ {
		msgs = append(msgs, &pgproto3.Bind{PreparedStatement: "g"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	}
	for round := 0; round < 3; round++ {
		c.send(msgs...)
		for i := 0; i < 2; i++ {
			r := c.untilReady()
			if r.err != nil && r.err.Code != "42P01" {
				t.Fatalf("round %d unit %d: %s %s, want the replay's own error", round, i, r.err.Code, r.err.Message)
			}
		}
	}
}

func TestNamed_TransactionModeKeepsStatementsBetweenTransactions(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 21")
	for i := 0; i < 3; i++ {
		mustRow(t, c.execNamed("s1"), "SELECT 21")
		// Another client in between gets the connection, reset, but with the
		// statement still on it.
		fc.connect(t).servedBy("SELECT 0")
	}
	if n := primary.parses("SELECT 21"); n != 1 {
		t.Errorf("SELECT 21 parsed %d times, want once: the reset between transactions shouldn't drop it", n)
	}

}

func TestNamed_TransactionModeTransactionHoldsBackend(t *testing.T) {
	fc, _ := startFakeTxProxy(t, 2)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 22")
	if r := c.exec("BEGIN"); r.status != 'T' {
		t.Fatalf("BEGIN status %q", r.status)
	}
	var conn string
	for i := 0; i < 3; i++ {
		fc.connect(t).servedBy("SELECT 0")
		r := c.execNamed("s1")
		if r.status != 'T' || len(r.conns) != 1 {
			t.Fatalf("inside the transaction: status %q rows %q", r.status, r.rows)
		}
		if conn == "" {
			conn = r.conns[0]
		}
		if r.conns[0] != conn {
			t.Fatalf("execution %d ran on %s, earlier ones on %s", i, r.conns[0], conn)
		}
	}
	if r := c.exec("COMMIT"); r.status != 'I' {
		t.Errorf("COMMIT status %q", r.status)
	}
}

func TestNamed_ReadFailsOverWithReplay(t *testing.T) {
	// The registry never notices replica1 going away, so reads routed there
	// fail over, and the statement has to be replayed wherever they land.
	fc := startFakeCluster(t, config.FenceRelaxed, time.Hour)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 8")
	fc.r1.stop()
	for i := 0; i < 4; i++ {
		r := c.execNamed("s1")
		if server := mustRow(t, r, "SELECT 8"); server == "replica1" {
			t.Fatalf("execution %d served by the stopped replica", i)
		}
		noParseComplete(t, r)
	}
	if strings.Contains(scrapeMetrics(t, fc.metrics), "pgpilot_read_failovers_total 0") {
		t.Error("no read failover recorded")
	}
}

func TestNamed_DeallocateAndDiscard(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 31")
	c.prepare("s2", "SELECT 32")

	// DEALLOCATE by name works on a statement the server only knows under
	// another name, and leaves nothing behind under the client's name.
	c.send(&pgproto3.Query{String: "DEALLOCATE s1"})
	if r := c.untilReady(); r.err != nil {
		t.Fatalf("DEALLOCATE s1: %s", r.err.Message)
	}
	c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Errorf("bind after DEALLOCATE: err=%v, want 26000", r.err)
	}
	mustRow(t, c.execNamed("s2"), "SELECT 32")
	for _, name := range allStatements(primary) {
		if !strings.HasPrefix(name, "pgpilot_") {
			t.Errorf("statement %q left on the server", name)
		}
	}

	// DEALLOCATE ALL drops everything, on the server and for the session.
	c.send(&pgproto3.Query{String: "DEALLOCATE ALL"})
	if r := c.untilReady(); r.err != nil {
		t.Fatalf("DEALLOCATE ALL: %s", r.err.Message)
	}
	c.send(&pgproto3.Bind{PreparedStatement: "s2"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Errorf("bind after DEALLOCATE ALL: err=%v, want 26000", r.err)
	}
	// Preparing again works: the connection's cache was cleared with the server.
	if r := c.prepare("s2", "SELECT 32"); r.err != nil {
		t.Fatalf("prepare after DEALLOCATE ALL: %s", r.err.Message)
	}
	mustRow(t, c.execNamed("s2"), "SELECT 32")
}

func TestNamed_PinnedSessionKeepsRewriting(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 51")

	// A session GUC pins the session to the primary and hands it to the
	// continuous relay, which has to keep renaming and replaying.
	c.send(&pgproto3.Query{String: "SET application_name = 'x'"})
	if r := c.untilReady(); r.err != nil {
		t.Fatal(r.err.Message)
	}
	for i := 0; i < 2; i++ {
		r := c.execNamed("s1")
		if server := mustRow(t, r, "SELECT 51"); server != "primary" {
			t.Fatalf("pinned execution ran on %s", server)
		}
		noParseComplete(t, r)
	}
	if r := c.prepare("s2", "SELECT 52"); r.err != nil {
		t.Fatal(r.err.Message)
	}
	mustRow(t, c.execNamed("s2"), "SELECT 52")
	c.send(&pgproto3.Close{ObjectType: 'S', Name: "s2"}, &pgproto3.Sync{})
	if r := c.untilReady(); !r.has(&pgproto3.CloseComplete{}) {
		t.Errorf("close in the pinned relay: msgs=%T", r.msgs)
	}
	c.send(&pgproto3.Bind{PreparedStatement: "s2"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Errorf("bind after close in the pinned relay: err=%v", r.err)
	}
	for _, name := range allStatements(fc.primary) {
		if !strings.HasPrefix(name, "pgpilot_") {
			t.Errorf("client name %q reached the pinned backend", name)
		}
	}
}

func TestNamed_ExtendedCopyThenNamed(t *testing.T) {
	// The Sync sent with a COPY's Execute gets no reply of its own: the
	// server ignores it during COPY. The tracker has to know that, or every
	// reply after it is matched to the wrong message.
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 61")
	c.send(&pgproto3.Parse{Name: "cp", Query: "COPY t FROM STDIN"}, &pgproto3.Bind{PreparedStatement: "cp"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	for {
		msg := c.recv()
		if _, ok := msg.(*pgproto3.CopyInResponse); ok {
			break
		}
		if e, ok := msg.(*pgproto3.ErrorResponse); ok {
			t.Fatalf("COPY failed: %s", e.Message)
		}
	}
	c.send(&pgproto3.CopyData{Data: []byte("1\n")}, &pgproto3.CopyDone{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil {
		t.Fatalf("COPY: %s", r.err.Message)
	}
	for i := 0; i < 2; i++ {
		r := c.execNamed("s1")
		mustRow(t, r, "SELECT 61")
		noParseComplete(t, r)
	}
}

func TestNamed_SkippedParseDoesNotDefineTheName(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("bad", "UPDATE t SET v = 1")

	// The Execute of a portal that doesn't exist fails, so the server skips
	// the Parse after it, and s9 never exists.
	c.send(&pgproto3.Execute{Portal: "nope"}, &pgproto3.Parse{Name: "s9", Query: "SELECT 9"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.has(&pgproto3.ParseComplete{}) {
		t.Fatalf("err=%v msgs=%T, want an error and no ParseComplete", r.err, r.msgs)
	}
	c.send(&pgproto3.Bind{PreparedStatement: "s9"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Errorf("bind of the skipped statement: err=%v rows=%q, want 26000", r.err, r.rows)
	}
	// So the name is free: preparing it now isn't a duplicate.
	if r := c.prepare("s9", "SELECT 9"); r.err != nil {
		t.Fatalf("prepare after the skip: %s %s", r.err.Code, r.err.Message)
	}
	mustRow(t, c.execNamed("s9"), "SELECT 9")
}

func TestNamed_PinnedPipelineReplaysAfterASkippedUnit(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 71") // lands on a replica
	c.send(&pgproto3.Query{String: "SET application_name = 'x'"})
	c.untilReady() // pinned to the primary, which doesn't have s1

	// In the continuous relay a replay goes right before the message that
	// needs it. Here an error earlier in the first unit makes the server skip
	// that replay, so the second unit can't count on it.
	c.send(
		&pgproto3.Execute{Portal: "nope"}, &pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{},
		&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "34000" {
		t.Fatalf("first unit: err=%v, want the missing portal", r.err)
	}
	r := c.untilReady()
	mustRow(t, r, "SELECT 71")
	noParseComplete(t, r)
}

// privateNames lists the private statements on a fake server's connections.
func privateNames(f *fakePG) []string {
	var out []string
	for _, name := range allStatements(f) {
		if strings.HasPrefix(name, "pgpilot_p") {
			out = append(out, name)
		}
	}
	return out
}

func TestNamed_ParseInATransactionIsPrivate(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("idle", "SELECT 81") // shared: the session is idle

	if r := c.exec("BEGIN"); r.status != 'T' {
		t.Fatalf("BEGIN status %q", r.status)
	}
	// Same SQL, but inside a transaction: parsed for real, for this session
	// only, though the connection already has it.
	if r := c.prepare("intx", "SELECT 81"); r.err != nil || !r.has(&pgproto3.ParseComplete{}) {
		t.Fatalf("prepare in a transaction: err=%v", r.err)
	}
	if n := primary.parses("SELECT 81"); n != 2 {
		t.Errorf("SELECT 81 parsed %d times, want 2: once shared, once private", n)
	}
	if len(privateNames(primary)) != 1 {
		t.Errorf("statements on the server: %q, want one private", allStatements(primary))
	}
	mustRow(t, c.execNamed("intx"), "SELECT 81")
	mustRow(t, c.execNamed("idle"), "SELECT 81")
	if r := c.exec("COMMIT"); r.status != 'I' {
		t.Fatalf("COMMIT status %q", r.status)
	}
	// The reset between transactions drops the private statement. It runs
	// once COMMIT's reply is on its way, so give it a moment. The client's
	// name still works, now through the shared one.
	deadline := time.Now().Add(2 * time.Second)
	for len(privateNames(primary)) > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if p := privateNames(primary); len(p) != 0 {
		t.Errorf("private statements left after the transaction: %q", p)
	}
	mustRow(t, c.execNamed("intx"), "SELECT 81")
	if n := primary.parses("SELECT 81"); n != 2 {
		t.Errorf("SELECT 81 parsed %d times after the transaction, want still 2", n)
	}
}

func TestNamed_ParseAfterExecuteInTheSameRequestIsPrivate(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("a", "SELECT 84")
	// BEGIN runs first, so the Parse after it is in a transaction even
	// though the session was idle when the request started.
	c.send(&pgproto3.Parse{Query: "BEGIN"}, &pgproto3.Bind{}, &pgproto3.Execute{},
		&pgproto3.Parse{Name: "b", Query: "SELECT 84"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil || r.status != 'T' {
		t.Fatalf("err=%v status=%q", r.err, r.status)
	}
	if n := primary.parses("SELECT 84"); n != 2 {
		t.Errorf("SELECT 84 parsed %d times, want 2", n)
	}
	c.exec("COMMIT")
}

func TestNamed_ParseInAnAbortedTransactionFails(t *testing.T) {
	fc, _ := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("warm", "SELECT 82")
	c.exec("BEGIN")
	c.send(&pgproto3.Execute{Portal: "nope"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.status != 'E' {
		t.Fatalf("status %q, want an aborted transaction", r.status)
	}
	// Postgres refuses any Parse now, even of SQL the connection has.
	r := c.prepare("s", "SELECT 82")
	if r.err == nil || r.err.Code != "25P02" || r.has(&pgproto3.ParseComplete{}) {
		t.Fatalf("prepare in an aborted transaction: err=%v msgs=%T, want 25P02", r.err, r.msgs)
	}
	c.exec("ROLLBACK")
	// The failed Parse left no trace: the name is free.
	if r := c.prepare("s", "SELECT 82"); r.err != nil {
		t.Fatalf("prepare after ROLLBACK: %s %s", r.err.Code, r.err.Message)
	}
	mustRow(t, c.execNamed("s"), "SELECT 82")
}

func TestNamed_PinnedSessionParsesPrivately(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	c.exec("SET search_path = other")
	c.prepare("s", "SELECT 85")
	if len(privateNames(fc.primary)) != 1 {
		t.Errorf("statements on the pinned backend: %q, want one private", allStatements(fc.primary))
	}
	mustRow(t, c.execNamed("s"), "SELECT 85")
}

func TestNamed_CloseThenParseIsARealParse(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 83")
	// What a driver does after the server told it the statement is stale.
	c.send(&pgproto3.Close{ObjectType: 'S', Name: "s1"},
		&pgproto3.Parse{Name: "s1", Query: "SELECT 83"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil || !r.has(&pgproto3.ParseComplete{}) {
		t.Fatalf("close and re-prepare: err=%v", r.err)
	}
	if n := primary.parses("SELECT 83"); n != 2 {
		t.Errorf("SELECT 83 parsed %d times, want 2", n)
	}
	mustRow(t, c.execNamed("s1"), "SELECT 83")
	if n := primary.parses("SELECT 83"); n != 2 {
		t.Errorf("SELECT 83 parsed %d times, want still 2", n)
	}
}

func TestNamed_StaleStatementIsDroppedAndReplayed(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 86")
	mustRow(t, c.execNamed("s1"), "SELECT 86")
	// The statement disappears behind pgpilot's back.
	for _, name := range allStatements(primary) {
		primary.dropStatements(name)
	}
	r := c.execNamed("s1")
	if r.err == nil || r.err.Code != "26000" || !strings.Contains(r.err.Message, `"s1"`) {
		t.Fatalf("after the drop: err=%v, want 26000 naming s1", r.err)
	}
	// pgpilot dropped it from the cache, so the next use replays it.
	for i := 0; i < 2; i++ {
		r := c.execNamed("s1")
		mustRow(t, r, "SELECT 86")
		noParseComplete(t, r)
	}
}

func TestNamed_ReservedNamesAreRefused(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	victim := fc.connect(t)
	victim.prepare("v", "SELECT 87")
	server := allStatements(primary)[0]
	c := fc.connect(t)
	// PREPARE goes last: detection pins the session for it, and the pool has
	// one connection.
	for i, sql := range []string{"EXECUTE " + server, "DEALLOCATE " + server, "PREPARE pgpilot_77 AS SELECT 1"} {
		if i == 2 {
			mustRow(t, victim.execNamed("v"), "SELECT 87")
		}
		c.send(&pgproto3.Query{String: sql})
		r := c.untilReady()
		if r.err == nil {
			t.Errorf("%q went through", sql)
			continue
		}
		if !strings.HasPrefix(sql, "PREPARE") && (r.err.Code != "26000" || !strings.Contains(r.err.Message, `"`+server+`"`)) {
			t.Errorf("%q: %s %s, want 26000 naming %s", sql, r.err.Code, r.err.Message, server)
		}
		// Over the extended protocol too.
		c.send(&pgproto3.Parse{Query: sql}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
		if r := c.untilReady(); r.err == nil {
			t.Errorf("extended %q went through", sql)
		}
	}
	for _, ran := range primary.ran() {
		if strings.Contains(ran, server) && !strings.Contains(ran, "DO $pgpilot$") {
			t.Errorf("the server ran %q", ran)
		}
	}
}

func TestNamed_ExtendedDeallocate(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 88")
	c.prepare("s2", "SELECT 89")
	run := func(sql string) reply {
		c.send(&pgproto3.Parse{Query: sql}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
		return c.untilReady()
	}
	if r := run("DEALLOCATE s1"); r.err != nil {
		t.Fatalf("extended DEALLOCATE s1: %s %s", r.err.Code, r.err.Message)
	}
	c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Errorf("s1 after DEALLOCATE: err=%v", r.err)
	}
	mustRow(t, c.execNamed("s2"), "SELECT 89")
	for _, name := range allStatements(primary) {
		if !strings.HasPrefix(name, "pgpilot_") {
			t.Errorf("client name %q left on the server", name)
		}
	}

	if r := run("DEALLOCATE ALL"); r.err != nil {
		t.Fatalf("extended DEALLOCATE ALL: %s %s", r.err.Code, r.err.Message)
	}
	c.send(&pgproto3.Bind{PreparedStatement: "s2"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Errorf("s2 after DEALLOCATE ALL: err=%v", r.err)
	}
	// The connection's cache was cleared too, so another session's
	// statement is parsed again rather than bound to a name that's gone.
	other := fc.connect(t)
	other.prepare("o", "SELECT 89")
	mustRow(t, other.execNamed("o"), "SELECT 89")
}

func TestNamed_DriftNeverRebindsAnotherSessionsStatement(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	victim := fc.connect(t)
	victim.prepare("v", "SELECT 90")
	other := fc.connect(t)
	other.prepare("x", "SELECT 90") // the same statement on the server
	// The server loses it without pgpilot seeing.
	for _, name := range allStatements(primary) {
		primary.dropStatements(name)
	}
	// Reusing x for other SQL goes out under the server name x had, which is
	// free now, so it goes through. That server name must not stay in the
	// cache for SELECT 90.
	other.prepare("x", "SELECT 91")
	mustRow(t, other.execNamed("x"), "SELECT 91")
	mustRow(t, victim.execNamed("v"), "SELECT 90")
}

// runs counts how many times f ran sql (not parses of it).
func runs(f *fakePG, sql string) int {
	n := 0
	for _, s := range f.ran() {
		if s == sql {
			n++
		}
	}
	return n
}

// lastColumnType returns the type of the last column in r's RowDescription.
func lastColumnType(t *testing.T, r reply) uint32 {
	t.Helper()
	for _, m := range r.msgs {
		if rd, ok := m.(*pgproto3.RowDescription); ok {
			return rd.Fields[len(rd.Fields)-1].DataTypeOID
		}
	}
	t.Fatal("no RowDescription")
	return 0
}

func isStalePlan(r reply) bool {
	return r.err != nil && r.err.Code == "0A000" && r.err.Message == "cached plan must not change result type"
}

// A client that saw a statement described decodes its rows by that
// description. If the statement has to be replayed after its table changed,
// the replay can't hand back rows of another type: Postgres refuses its own
// statement with 0A000 there, and so does pgpilot, before running anything.
func TestNamed_ReplayRefusesAChangedResultType(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("s1", "SELECT * FROM wide1")
	mustRow(t, c.execNamed("s1"), "SELECT * FROM wide1")

	primary.wide.Store(20) // the column became an int8
	for _, name := range allStatements(primary) {
		primary.dropStatements(name) // and the statement has to be replayed
	}
	if r := c.execNamed("s1"); r.err == nil || r.err.Code != "26000" {
		t.Fatalf("after the drop: err=%v, want 26000 (see StaleStatementIsDroppedAndReplayed)", r.err)
	}
	before := runs(primary, "SELECT * FROM wide1")
	r := c.execNamed("s1")
	if !isStalePlan(r) {
		t.Fatalf("after the type change: err=%v rows=%q, want 0A000", r.err, r.rows)
	}
	if r.err.Routine != "RevalidateCachedQuery" {
		// pgjdbc re-prepares and retries quietly only when it sees this.
		t.Errorf("routine %q, want Postgres's RevalidateCachedQuery", r.err.Routine)
	}
	if runs(primary, "SELECT * FROM wide1") != before {
		t.Error("the statement ran anyway")
	}
	// Again: the client's statement stays refused, as on Postgres.
	if r := c.execNamed("s1"); !isStalePlan(r) {
		t.Errorf("second try: err=%v, want 0A000 again", r.err)
	}

	// The client prepares it again, the way drivers do on 0A000, and gets
	// the new type.
	c.send(&pgproto3.Close{ObjectType: 'S', Name: "s1"}, &pgproto3.Parse{Name: "s1", Query: "SELECT * FROM wide1"},
		&pgproto3.Describe{ObjectType: 'S', Name: "s1"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil {
		t.Fatalf("prepare again: %v", r.err)
	} else if typ := lastColumnType(t, r); typ != 20 {
		t.Errorf("described type %d, want 20", typ)
	}
	r = c.execNamed("s1")
	mustRow(t, r, "SELECT * FROM wide1")
	if typ := lastColumnType(t, r); typ != 20 {
		t.Errorf("portal type %d, want 20", typ)
	}
}

// A shape check only happens for a client that saw the statement described,
// and only when its statement is replayed: the usual path costs nothing.
func TestNamed_ShapeChecksOnlyWhenNeeded(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.send(&pgproto3.Parse{Name: "s1", Query: "SELECT * FROM wide2"}, &pgproto3.Sync{}) // never described
	if r := c.untilReady(); r.err != nil {
		t.Fatal(r.err)
	}
	bindExec := func() reply {
		c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
		return c.untilReady()
	}
	mustRow(t, bindExec(), "SELECT * FROM wide2")
	primary.wide.Store(20)
	for _, name := range allStatements(primary) {
		primary.dropStatements(name)
	}
	if r := bindExec(); r.err == nil || r.err.Code != "26000" {
		t.Fatalf("after the drop: err=%v, want 26000", r.err)
	}
	// Nothing to compare with, so the replay goes ahead, as a Parse of the
	// statement would.
	mustRow(t, bindExec(), "SELECT * FROM wide2")
	for _, m := range c.execNamed("s1").msgs {
		if _, ok := m.(*pgproto3.ParameterDescription); ok {
			t.Error("a check's ParameterDescription reached the client")
		}
	}
}

// The unnamed statement is replayed too (Phase 14), and gets the same check.
func TestNamed_UnnamedReplayRefusesAChangedResultType(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.send(&pgproto3.Parse{Query: "SELECT * FROM wide3"}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil {
		t.Fatal(r.err)
	}
	fc.connect(t).servedBy("SELECT 0") // the connection loses the unnamed statement
	primary.wide.Store(20)
	c.send(&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); !isStalePlan(r) {
		t.Fatalf("err=%v rows=%q, want 0A000", r.err, r.rows)
	}
}

// A client that saw a statement described before its table changed is
// refused, as Postgres refuses its own statement, even when the connection
// has a newer copy someone else parsed: that copy returns other columns.
func TestNamed_OldClientIsRefusedANewerCopy(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	old := fc.connect(t)
	old.prepare("s1", "SELECT * FROM wide4")
	primary.wide.Store(20)
	fresh := fc.connect(t)
	if r := fresh.prepare("q", "SELECT * FROM wide4"); r.err != nil {
		t.Fatalf("fresh client's prepare: %s %s", r.err.Code, r.err.Message)
	}
	before := runs(primary, "SELECT * FROM wide4")
	if r := old.execNamed("s1"); !isStalePlan(r) {
		t.Fatalf("old client: err=%v rows=%q, want 0A000", r.err, r.rows)
	}
	if runs(primary, "SELECT * FROM wide4") != before {
		t.Error("the old client's statement ran")
	}
	mustRow(t, fresh.execNamed("q"), "SELECT * FROM wide4")
}

// countResets returns the number of statement resets primary has run. In
// transaction mode every request that ends outside a transaction gets one
// as its connection goes back to the pool, just after the reply, so waiting
// for the count tells a test which connection the pool hands out next (the
// last one back).
func countResets(primary *fakePG) func() int {
	return func() int {
		primary.mu.Lock()
		defer primary.mu.Unlock()
		return primary.resets
	}
}

// Third review: a client that connects after the table changed gets what
// Postgres would give it on the first try, wherever its statement runs. Its
// Parse is a real one, and an older copy on another connection, described
// with the old columns, is replayed for it rather than used.
func TestNamed_FreshClientAfterAChange(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 2)
	resets := countResets(primary)
	a, b := fc.connect(t), fc.connect(t)
	a.prepare("s1", "SELECT * FROM wide5")
	// a holds one connection while b parses on the other, so both have a copy.
	if r := a.exec("BEGIN"); r.err != nil {
		t.Fatal(r.err)
	}
	b.prepare("s1", "SELECT * FROM wide5")
	if r := a.exec("COMMIT"); r.err != nil {
		t.Fatal(r.err)
	}
	primary.wide.Store(20)
	fresh := fc.connect(t)
	if r := fresh.prepare("q", "SELECT * FROM wide5"); r.err != nil {
		t.Fatalf("prepare: %s %s", r.err.Code, r.err.Message)
	}
	mustRow(t, fresh.execNamed("q"), "SELECT * FROM wide5")
	// a's prepare, b's, a's COMMIT, fresh's two requests
	waitUntil(t, func() bool { return resets() == 5 })
	// a takes the connection fresh just used, so fresh gets the other one.
	if r := a.exec("BEGIN"); r.err != nil {
		t.Fatal(r.err)
	}
	r := fresh.execNamed("q")
	mustRow(t, r, "SELECT * FROM wide5")
	if typ := lastColumnType(t, r); typ != 20 {
		t.Errorf("column type %d on the other connection, want 20", typ)
	}
	if r := a.exec("COMMIT"); r.err != nil {
		t.Fatal(r.err)
	}
}

// A client that never described its statement has no shape to check, so an
// old copy can still answer it with 0A000. Then every copy older than that
// answer is passed over, on every connection, so its next try works.
func TestNamed_StaleMarkCoversEveryConnection(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 2)
	resets := countResets(primary)
	// A client holds a connection from its startup to its first request, so
	// h connects only when it's needed.
	c, d := fc.connect(t), fc.connect(t)
	parse := func(cl *fakeClient) {
		cl.send(&pgproto3.Parse{Name: "s1", Query: "SELECT * FROM wide6"}, &pgproto3.Sync{})
		if r := cl.untilReady(); r.err != nil {
			t.Fatal(r.err)
		}
	}
	bindExec := func() reply {
		c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
		return c.untilReady()
	}
	parse(c)                                // on X
	if r := c.exec("BEGIN"); r.err != nil { // holds X
		t.Fatal(r.err)
	}
	parse(d) // on Y
	if r := c.exec("COMMIT"); r.err != nil {
		t.Fatal(r.err)
	}
	primary.wide.Store(20)
	waitUntil(t, func() bool { return resets() == 3 })
	if r := bindExec(); !isStalePlan(r) { // X's old copy, as on Postgres
		t.Fatalf("first run: err=%v, want 0A000", r.err)
	}
	waitUntil(t, func() bool { return resets() == 4 })
	h := fc.connect(t)
	if r := h.exec("BEGIN"); r.err != nil { // h holds X, so c gets Y
		t.Fatal(r.err)
	}
	mustRow(t, bindExec(), "SELECT * FROM wide6")
	if r := h.exec("COMMIT"); r.err != nil {
		t.Fatal(r.err)
	}
}

// Inside a transaction that changed how names resolve (SET LOCAL
// search_path, say), a shared statement parsed in another context could
// resolve to other tables: the session replays its own copy instead.
func TestNamed_ContextChangeInATransactionIsPrivate(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	c.prepare("s1", "SELECT 95")
	mustRow(t, c.execNamed("s1"), "SELECT 95")
	for _, sql := range []string{"BEGIN", "SET LOCAL search_path = tenant"} {
		if r := c.exec(sql); r.err != nil {
			t.Fatal(r.err)
		}
	}
	mustRow(t, c.execNamed("s1"), "SELECT 95")
	if n := primary.parses("SELECT 95"); n != 2 {
		t.Errorf("parsed %d times, want a private copy for the transaction", n)
	}
	if r := c.exec("COMMIT"); r.err != nil {
		t.Fatal(r.err)
	}
	// A new transaction without the SET uses the shared copy again.
	mustRow(t, c.execNamed("s1"), "SELECT 95")
	if n := primary.parses("SELECT 95"); n != 2 {
		t.Errorf("parsed %d times after the transaction, want still 2", n)
	}
}

// Code pgpilot can't see into (a trigger, a function, a DO block) can run SQL
// PREPARE under one of its names. The pool's ping counts such statements and
// throws the connection away rather than hand it to another session.
func TestNamed_PingDiscardsAConnectionWithHiddenStatements(t *testing.T) {
	fc, primary := startFakeTxProxy(t, 1)
	c := fc.connect(t)
	_, first := c.servedOn("SELECT 96")
	if _, again := c.servedOn("SELECT 96"); again != first {
		t.Fatalf("a clean connection was replaced: %s then %s", first, again)
	}
	primary.hidden.Store(true)
	_, next := c.servedOn("SELECT 96")
	primary.hidden.Store(false)
	if next == first {
		t.Errorf("the connection with a hidden statement was handed out again (%s)", first)
	}
}

// waitUntil polls cond for up to two seconds.
func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting")
		}
	}
}
