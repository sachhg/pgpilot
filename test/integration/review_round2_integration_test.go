//go:build integration

package integration

// Regression tests from the second review of named statement routing
// (Phase 15). Each one failed against the version before it. Run them with
//   go test -tags=integration -count=1 -run 'TestReview2' -v ./test/integration/

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/proxy"
	"github.com/sachhg/pgpilot/internal/registry"
)

// killPrimaryBackends terminates every pooled connection to the primary, so
// the next request lands on a freshly dialed connection that lacks the
// statement and pgpilot replays it.
func killPrimaryBackends(t *testing.T, compose string) {
	execOn(t, compose, "primary", "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "+
		"WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND usename = '"+pgUser+"'")
	time.Sleep(200 * time.Millisecond)
}

func isStalePlan(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "0A000"
}

// A replay after ADD COLUMN returns a row of another shape. Postgres refuses
// the client's own statement with 0A000 there; pgx re-prepares and goes on.
func TestReview2ReplayAfterAddColumn(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP TABLE IF EXISTS r2_add; CREATE TABLE r2_add (a int, v int); INSERT INTO r2_add VALUES (1, 7)")
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	c := connectPgx(t, port, cacheMode)
	const q = "SELECT * FROM r2_add WHERE a = $1"
	values := func() ([]any, error) {
		rows, err := c.Query(ctx, q, 1)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var vals []any
		for rows.Next() {
			if vals, err = rows.Values(); err != nil {
				return nil, err
			}
		}
		return vals, rows.Err()
	}
	if _, err := values(); err != nil {
		t.Fatal(err)
	}
	execOn(t, compose, "primary", "ALTER TABLE r2_add ADD COLUMN w int DEFAULT 99")
	killPrimaryBackends(t, compose)
	var vals []any
	var err error
	for i := 0; i < 3; i++ {
		vals, err = values()
		if err != nil && !isStalePlan(err) {
			t.Fatalf("attempt %d: %v, want 0A000 or the row", i, err)
		}
		if err == nil && len(vals) != 3 {
			t.Fatalf("attempt %d: %v, want the new shape", i, vals)
		}
	}
	if err != nil || vals[0] != int32(1) || vals[1] != int32(7) || vals[2] != int32(99) {
		t.Errorf("after recovering: %v %v, want [1 7 99]", vals, err)
	}
}

// int4 to int8 keeps the column count. A replay must still not hand back
// int8 bytes to a client that decodes int4.
func TestReview2ReplayAfterInt4ToInt8(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP TABLE IF EXISTS r2_wide; CREATE TABLE r2_wide (a int, v int4); INSERT INTO r2_wide VALUES (1, 7)")
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	c := connectPgx(t, port, cacheMode)
	const q = "SELECT a, v FROM r2_wide WHERE a = $1"
	var a int
	var v int64
	if err := c.QueryRow(ctx, q, 1).Scan(&a, &v); err != nil {
		t.Fatal(err)
	}
	execOn(t, compose, "primary", "ALTER TABLE r2_wide ALTER COLUMN v TYPE int8; UPDATE r2_wide SET v = 5000000007")
	killPrimaryBackends(t, compose)
	if err := c.QueryRow(ctx, q, 1).Scan(&a, &v); !isStalePlan(err) {
		t.Fatalf("after int4 -> int8 and a replay: v=%d err=%v, want 0A000 as from Postgres", v, err)
	}
	if err := c.QueryRow(ctx, q, 1).Scan(&a, &v); err != nil || v != 5000000007 {
		t.Errorf("after re-preparing: v=%d err=%v, want 5000000007", v, err)
	}
}

// A driver that caches the RowDescription and doesn't describe the portal
// on reuse: pgjdbc does that for server-prepared statements, with binary
// transfer for int4 and int8. This is it at the protocol level.

type rawResult struct {
	err      *pgproto3.ErrorResponse
	rowBytes [][]byte
}

func bindExecCachedDesc(t *testing.T, pc *pgconn.PgConn, stmt string) rawResult {
	t.Helper()
	fe := pc.Frontend()
	fe.Send(&pgproto3.Bind{PreparedStatement: stmt, ParameterFormatCodes: []int16{0}, Parameters: [][]byte{[]byte("1")}, ResultFormatCodes: []int16{1}})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}
	var r rawResult
	for {
		msg, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		switch m := msg.(type) {
		case *pgproto3.ErrorResponse:
			cp := *m
			r.err = &cp
		case *pgproto3.DataRow:
			r.rowBytes = append(r.rowBytes, append([]byte(nil), m.Values[0]...))
		case *pgproto3.ReadyForQuery:
			return r
		}
	}
}

func cachedDescScenario(t *testing.T, pc *pgconn.PgConn, compose string, kill bool) rawResult {
	ctx := context.Background()
	sd, err := pc.Prepare(ctx, "S_1", "SELECT v FROM r2_raw WHERE a = $1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if sd.Fields[0].DataTypeOID != 23 {
		t.Fatalf("described type %d, want int4", sd.Fields[0].DataTypeOID)
	}
	if r := bindExecCachedDesc(t, pc, "S_1"); r.err != nil || len(r.rowBytes) != 1 || len(r.rowBytes[0]) != 4 {
		t.Fatalf("first run: %+v", r)
	}
	execOn(t, compose, "primary", "ALTER TABLE r2_raw ALTER COLUMN v TYPE int8; UPDATE r2_raw SET v = 7")
	if kill {
		killPrimaryBackends(t, compose)
	}
	return bindExecCachedDesc(t, pc, "S_1")
}

func TestReview2CachedRowDescDirect(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP TABLE IF EXISTS r2_raw; CREATE TABLE r2_raw (a int, v int4); INSERT INTO r2_raw VALUES (1, 7)")
	r := cachedDescScenario(t, connectDirect(t).PgConn(), compose, false)
	if r.err == nil || r.err.Code != "0A000" {
		t.Fatalf("direct: %+v, want 0A000", r)
	}
}

func TestReview2CachedRowDescThroughProxy(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP TABLE IF EXISTS r2_raw; CREATE TABLE r2_raw (a int, v int4); INSERT INTO r2_raw VALUES (1, 7)")
	port := startProxy(t, config.ModeTransaction, 1)
	r := cachedDescScenario(t, connectPgx(t, port, cacheMode).PgConn(), compose, true)
	if r.err != nil {
		// pgjdbc goes by the routine: with it, it re-prepares and retries
		// the query, and the application never sees the error, as with
		// Postgres directly.
		if r.err.Code != "0A000" || r.err.Routine != "RevalidateCachedQuery" {
			t.Errorf("through pgpilot: %s %s (routine %q), want 0A000 from RevalidateCachedQuery", r.err.Code, r.err.Message, r.err.Routine)
		}
		return
	}
	b := r.rowBytes[0]
	t.Errorf("through pgpilot: no error; got a %d-byte value %x for a column the driver thinks is int4 (read as int4: %d, true value 7)",
		len(b), b, int32(binary.BigEndian.Uint32(b[:4])))
}

// Postgres re-resolves a prepared statement when search_path changes: parse
// under one schema, bind under another. Sharing depends on this.
func TestReview2SearchPathReResolveDirect(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP SCHEMA IF EXISTS r2_s1 CASCADE; DROP SCHEMA IF EXISTS r2_s2 CASCADE; "+
		"CREATE SCHEMA r2_s1; CREATE SCHEMA r2_s2; CREATE TABLE r2_s1.items (id int, owner text); CREATE TABLE r2_s2.items (id int, owner text); "+
		"INSERT INTO r2_s1.items VALUES (1,'s1'); INSERT INTO r2_s2.items VALUES (1,'s2')")
	ctx := context.Background()
	pc := connectDirect(t).PgConn()
	if _, err := pc.Exec(ctx, "SET search_path = r2_s1").ReadAll(); err != nil {
		t.Fatal(err)
	}
	if _, err := pc.Prepare(ctx, "q", "SELECT owner FROM items WHERE id = $1", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := pc.Exec(ctx, "BEGIN; SET LOCAL search_path = r2_s2").ReadAll(); err != nil {
		t.Fatal(err)
	}
	res := pc.ExecPrepared(ctx, "q", [][]byte{[]byte("1")}, nil, nil).Read()
	_, _ = pc.Exec(ctx, "COMMIT").ReadAll()
	if res.Err != nil || string(res.Rows[0][0]) != "s2" {
		t.Errorf("parsed under r2_s1, bound under r2_s2: %v %q, want s2", res.Err, res.Rows)
	}
}

// A shared statement parsed in an idle context (default search_path, where
// a differently shaped public table exists) must not serve a Bind inside a
// tenant's transaction that ran SET LOCAL search_path.
func TestReview2TenantBindsSharedStatementFromOtherContext(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP TABLE IF EXISTS public.r2_items; DROP SCHEMA IF EXISTS r2_t CASCADE; CREATE SCHEMA r2_t; "+
		"CREATE TABLE public.r2_items (id int, owner text, extra int); INSERT INTO public.r2_items VALUES (1,'public',0); "+
		"CREATE TABLE r2_t.r2_items (id int, owner text); INSERT INTO r2_t.r2_items VALUES (1,'tenant')")
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	const q = "SELECT * FROM r2_items WHERE id = $1"

	tenant := connectPgx(t, port, cacheMode)
	run := func() (string, error) {
		tx, err := tenant.Begin(ctx)
		if err != nil {
			return "", err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, "SET LOCAL search_path = r2_t, public"); err != nil {
			return "", err
		}
		var id int
		var owner string
		err = tx.QueryRow(ctx, q, 1).Scan(&id, &owner)
		return owner, err
	}
	if owner, err := run(); err != nil || owner != "tenant" {
		t.Fatalf("tenant tx 1: %q %v", owner, err)
	}
	// Someone else, idle, default search_path: shared statement for the
	// same SQL.
	other := connectPgx(t, port, cacheMode)
	rows, err := other.Query(ctx, q, 1)
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	for i := 0; i < 3; i++ {
		if owner, err := run(); err != nil || owner != "tenant" {
			t.Errorf("tenant tx %d: %q %v, want the tenant's row as on Postgres", i+2, owner, err)
		}
	}
}

func startRoutingProxySize(t *testing.T, size int) int {
	t.Helper()
	cfg := &config.Config{
		Primary:  primaryHostPort,
		Replicas: replicaHostPorts,
		Users:    []config.User{{Name: pgUser, Password: pgPass}},
		Fencing:  config.Fencing{Mode: config.FenceStrict},
	}
	dialer := backendDialer(t)
	mgr := backend.NewManager(cfg.Primary, map[string]string{pgUser: pgPass}, dialer,
		backend.PoolConfig{MaxSize: size, AcquireTimeout: 5 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := registry.New(registry.Config{Interval: 150 * time.Millisecond, Logger: log,
		Dialer: func(dctx context.Context, addr string) (registry.Conn, error) {
			c, err := dialer.Dial(dctx, addr, pgUser, pgPass, pgUser)
			if err != nil {
				return nil, err
			}
			return c, nil
		}})
	ctx, cancel := context.WithCancel(context.Background())
	reg.Start(ctx, []registry.Backend{{Name: "primary", Addr: cfg.Primary}, {Name: "replica1", Addr: replicaHostPorts[0]}, {Name: "replica2", Addr: replicaHostPorts[1]}})
	srv, err := proxy.New(proxy.Config{ListenAddr: "0.0.0.0:0", Users: cfg, Manager: mgr, Registry: reg, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := srv.Listen()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx); close(done) }()
	t.Cleanup(func() { cancel(); reg.Wait(); <-done })
	waitFor(t, func() bool {
		ss := reg.Snapshot()
		if len(ss) != 3 {
			return false
		}
		for _, s := range ss {
			if !s.Healthy {
				return false
			}
		}
		return true
	})
	return addr.(*net.TCPAddr).Port
}

// hijack plants other SQL under the victim's pgpilot_ name, from a DO block
// pgpilot can't see into.
func hijack(t *testing.T, c *pgx.Conn, like string) {
	t.Helper()
	if _, err := c.Exec(context.Background(), `DO $$DECLARE r record; BEGIN
	  FOR r IN SELECT name FROM pg_prepared_statements WHERE statement LIKE '`+like+`' LOOP
	    EXECUTE format('DEALLOCATE %I', r.name);
	    EXECUTE format('PREPARE %I(int) AS SELECT $1 - 1000000', r.name);
	  END LOOP; END $$`); err != nil {
		t.Fatalf("DO: %v", err)
	}
}

func TestReview2DoBlockHijackRoutingMode(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP SEQUENCE IF EXISTS r2_seq; CREATE SEQUENCE r2_seq")
	port := startRoutingProxySize(t, 1)
	ctx := context.Background()
	// nextval makes it a write, so it runs on the primary.
	const victimSQL = "SELECT $1::int + 1 WHERE nextval('r2_seq') > 0"
	victim := connectPgx(t, port, cacheMode)
	var n int
	if err := victim.QueryRow(ctx, victimSQL, 5).Scan(&n); err != nil || n != 6 {
		t.Fatalf("victim first: %d %v", n, err)
	}
	hijack(t, connectPgx(t, port, pgx.QueryExecModeSimpleProtocol), "%r2_seq''%")
	for i := 0; i < 2; i++ {
		if err := victim.QueryRow(ctx, victimSQL, 5).Scan(&n); err != nil || n != 6 {
			t.Errorf("victim attempt %d: %d %v, want 6: it ran SQL another session planted under a pgpilot_ name", i, n, err)
		}
	}
}

// Same thing in transaction mode, where the reset drops from_sql statements.
func TestReview2DoBlockHijackTxMode(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP SEQUENCE IF EXISTS r2_seq2; CREATE SEQUENCE r2_seq2")
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	const victimSQL = "SELECT $1::int + 1 WHERE nextval('r2_seq2') > 0"
	victim := connectPgx(t, port, cacheMode)
	var n int
	if err := victim.QueryRow(ctx, victimSQL, 5).Scan(&n); err != nil || n != 6 {
		t.Fatalf("victim first: %d %v", n, err)
	}
	hijack(t, connectPgx(t, port, pgx.QueryExecModeSimpleProtocol), "%r2_seq2%")
	for i := 0; i < 2; i++ {
		if err := victim.QueryRow(ctx, victimSQL, 5).Scan(&n); err != nil || n != 6 {
			t.Errorf("victim attempt %d: %d %v, want 6", i, n, err)
		}
	}
}

// A client that never saw the old shape, on a pool whose connections hold
// stale copies. The second review found its retry stuck on 42P05 behind a
// stand-in; since the third, its Parse is always real and the first try
// works, as it does against Postgres.
func TestReview2FreshClientMeetsStaleStandIn(t *testing.T) {
	for _, size := range []int{1, 2} {
		compose := requireCluster(t)
		execOn(t, compose, "primary", "DROP TABLE IF EXISTS r2_fresh; CREATE TABLE r2_fresh (a int); INSERT INTO r2_fresh VALUES (1)")
		port := startProxy(t, config.ModeTransaction, size)
		ctx := context.Background()
		const q = "SELECT * FROM r2_fresh WHERE a = $1"
		// The unit tests pin down a stale copy on each of two connections;
		// here the clients land where the pool puts them.
		olds := []*pgx.Conn{connectPgx(t, port, cacheMode)}
		if size > 1 {
			olds = append(olds, connectPgx(t, port, cacheMode))
		}
		for _, c := range olds {
			rows, err := c.Query(ctx, q, 1)
			if err != nil {
				t.Fatal(err)
			}
			rows.Close()
		}
		execOn(t, compose, "primary", "ALTER TABLE r2_fresh ADD COLUMN b int")
		fresh := connectPgx(t, port, cacheMode)
		for i := 0; i < 4; i++ {
			var a int
			var b *int
			err := fresh.QueryRow(ctx, q, 1).Scan(&a, &b)
			if err != nil {
				t.Errorf("pool %d: fresh client attempt %d: %v", size, i, err)
			}
		}
	}
}
