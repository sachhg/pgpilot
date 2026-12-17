//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/router"
)

// connectPgx opens a pgx connection to the proxy on port that uses the given
// query exec mode for every statement.
func connectPgx(t *testing.T, port int, mode pgx.QueryExecMode) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg, err := pgx.ParseConfig(fmt.Sprintf(
		"host=127.0.0.1 port=%d user=%s password=%s dbname=%s sslmode=disable", port, pgUser, pgPass, pgDB))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DefaultQueryExecMode = mode
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgx connect through the proxy: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// inRecovery reports whether the backend that served the query is a replica.
// The bool argument keeps pgx on the extended protocol.
func inRecovery(t *testing.T, conn *pgx.Conn) bool {
	t.Helper()
	var replica bool
	if err := conn.QueryRow(context.Background(), "SELECT pg_is_in_recovery() AND $1::bool", true).Scan(&replica); err != nil {
		t.Fatalf("read: %v", err)
	}
	return replica
}

func TestExtended_UnnamedReadsLandOnReplicas(t *testing.T) {
	requireCluster(t)
	port := startRoutingProxy(t, config.FenceStrict, nil, nil)

	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeExec, pgx.QueryExecModeDescribeExec} {
		t.Run(mode.String(), func(t *testing.T) {
			conn := connectPgx(t, port, mode)
			for i := 0; i < 5; i++ {
				if !inRecovery(t, conn) {
					t.Fatalf("read %d was served by the primary, want a replica", i)
				}
			}
		})
	}
}

func TestExtended_WritesLandOnPrimary(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS ext_write (id int PRIMARY KEY, v text)")
	port := startRoutingProxy(t, config.FenceStrict, nil, nil)
	conn := connectPgx(t, port, pgx.QueryExecModeExec)
	ctx := context.Background()

	// A replica would refuse this as read-only.
	tag, err := conn.Exec(ctx,
		"INSERT INTO ext_write (id, v) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", 1, "x")
	if err != nil {
		t.Fatalf("write through the proxy: %v", err)
	}
	if tag.RowsAffected() != 1 {
		t.Errorf("rows affected = %d, want 1", tag.RowsAffected())
	}
	if got := execOn(t, compose, "primary", "SELECT v FROM ext_write WHERE id = 1"); got != "x" {
		t.Errorf("primary has v = %q, want x", got)
	}

	// An explicit transaction runs on the primary from BEGIN to COMMIT.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var replica bool
	if err := tx.QueryRow(ctx, "SELECT pg_is_in_recovery() AND $1::bool", true).Scan(&replica); err != nil {
		t.Fatal(err)
	}
	if replica {
		t.Error("a read inside a transaction was served by a replica")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestExtended_StrictNeverStale is the fencing acceptance test with pgx's
// extended protocol in place of psql's simple queries: with replication
// paused, a write and then a read on the same session must never see the old
// value under strict fencing.
func TestExtended_StrictNeverStale(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)

	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS ext_fence (id int PRIMARY KEY, v text)")
	execOn(t, compose, "primary", "INSERT INTO ext_fence VALUES (1, 'old') ON CONFLICT (id) DO UPDATE SET v = 'old'")
	waitFor(t, func() bool {
		for _, r := range []string{"replica1", "replica2"} {
			if v, err := runPsqlOn(compose, r, "SELECT v FROM ext_fence WHERE id = 1"); err != nil || v != "old" {
				return false
			}
		}
		return true
	})
	pauseReplication(t, compose)
	defer resumeReplication(t, compose)

	ctx := context.Background()
	strict := connectPgx(t, startRoutingProxy(t, config.FenceStrict, nil, nil), pgx.QueryExecModeExec)
	for i := 0; i < 5; i++ {
		want := fmt.Sprintf("new-%d", i)
		if _, err := strict.Exec(ctx, "UPDATE ext_fence SET v = $1 WHERE id = $2", want, 1); err != nil {
			t.Fatalf("write: %v", err)
		}
		var got string
		if err := strict.QueryRow(ctx, "SELECT v FROM ext_fence WHERE id = $1", 1).Scan(&got); err != nil {
			t.Fatalf("read: %v", err)
		}
		if got != want {
			t.Fatalf("strict fencing served a STALE read: got %q, want %q", got, want)
		}
	}

	// Relaxed reads go to a frozen replica and see the seed value.
	relaxed := connectPgx(t, startRoutingProxy(t, config.FenceRelaxed, nil, nil), pgx.QueryExecModeExec)
	var got string
	if err := relaxed.QueryRow(ctx, "SELECT v FROM ext_fence WHERE id = $1", 1).Scan(&got); err != nil {
		t.Fatalf("relaxed read: %v", err)
	}
	t.Logf("relaxed read = %q from a frozen replica (strict fencing prevents this)", got)
}

func TestExtended_PipelinedBatchInOrder(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)
	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS ext_batch (id int PRIMARY KEY, v int)")
	execOn(t, compose, "primary", "TRUNCATE ext_batch")
	port := startRoutingProxy(t, config.FenceStrict, router.NewRoundRobin(), nil)
	conn := connectPgx(t, port, pgx.QueryExecModeExec)
	ctx := context.Background()

	// pgx.Batch: every query in one round trip, one Sync at the end.
	b := &pgx.Batch{}
	for i := 1; i <= 5; i++ {
		b.Queue("INSERT INTO ext_batch (id, v) VALUES ($1, $2)", i, i*10)
		b.Queue("SELECT v FROM ext_batch WHERE id = $1", i)
	}
	br := conn.SendBatch(ctx, b)
	for i := 1; i <= 5; i++ {
		if _, err := br.Exec(); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		var v int
		if err := br.QueryRow().Scan(&v); err != nil {
			t.Fatalf("select %d: %v", i, err)
		}
		if v != i*10 {
			t.Fatalf("select %d = %d, want %d (results out of order?)", i, v, i*10)
		}
	}
	if err := br.Close(); err != nil {
		t.Fatal(err)
	}

	// pgconn's pipeline: several Syncs sent before any reply is read. The
	// proxy can't split them across backends without breaking reply order.
	p := conn.PgConn().StartPipeline(ctx)
	for i := 1; i <= 5; i++ {
		p.SendQueryParams("SELECT v FROM ext_batch WHERE id = $1", [][]byte{[]byte(fmt.Sprint(i))}, nil, nil, nil)
		if err := p.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 5; i++ {
		res, err := p.GetResults()
		if err != nil {
			t.Fatalf("pipeline result %d: %v", i, err)
		}
		got := readPipelineValue(t, res)
		if want := fmt.Sprint(i * 10); got != want {
			t.Fatalf("pipeline result %d = %q, want %q", i, got, want)
		}
		if _, err := p.GetResults(); err != nil { // the Sync
			t.Fatalf("pipeline sync %d: %v", i, err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestExtended_NamedStatementsStillWork(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)
	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS ext_named (id int PRIMARY KEY, v text)")
	port := startRoutingProxy(t, config.FenceStrict, nil, nil)
	conn := connectPgx(t, port, pgx.QueryExecModeCacheStatement)
	ctx := context.Background()

	// pgx prepares a named statement for each new SQL string and reuses it.
	// pgpilot renames and replays them, so the writes reach the primary and
	// the reads, once the replicas have caught up, go to a replica.
	for i := 0; i < 3; i++ {
		if _, err := conn.Exec(ctx,
			"INSERT INTO ext_named (id, v) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", i, fmt.Sprint(i)); err != nil {
			t.Fatalf("named insert %d: %v", i, err)
		}
		var v string
		if err := conn.QueryRow(ctx, "SELECT v FROM ext_named WHERE id = $1", i).Scan(&v); err != nil {
			t.Fatalf("named select %d: %v", i, err)
		}
		if v != fmt.Sprint(i) {
			t.Errorf("select %d = %q", i, v)
		}
	}
	waitFor(t, func() bool { return inRecovery(t, conn) })
	for i := 0; i < 3; i++ {
		if !inRecovery(t, conn) {
			t.Errorf("named read %d was served by the primary, want a replica", i)
		}
	}
}

// readPipelineValue reads the single value a pipelined query returned.
func readPipelineValue(t *testing.T, res any) string {
	t.Helper()
	rr, ok := res.(*pgconn.ResultReader)
	if !ok {
		t.Fatalf("pipeline result is %T, want a query result", res)
	}
	r := rr.Read()
	if r.Err != nil {
		t.Fatalf("pipeline query: %v", r.Err)
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 1 {
		t.Fatalf("pipeline query returned %d rows", len(r.Rows))
	}
	return string(r.Rows[0][0])
}

func TestExtended_TransactionModeMultiplexes(t *testing.T) {
	requireCluster(t)
	// Two backend connections for four clients. If the extended protocol
	// still pinned sessions, the third client couldn't even finish startup.
	port := startProxy(t, config.ModeTransaction, 2)
	ctx := context.Background()

	var conns []*pgx.Conn
	for i := 0; i < 4; i++ {
		c := connectPgx(t, port, pgx.QueryExecModeExec)
		var n int
		if err := c.QueryRow(ctx, "SELECT $1::int", i).Scan(&n); err != nil || n != i {
			t.Fatalf("client %d: n=%d err=%v", i, n, err)
		}
		conns = append(conns, c)
	}
	for round := 0; round < 3; round++ {
		for i, c := range conns {
			var n int
			if err := c.QueryRow(ctx, "SELECT $1::int + $2::int", i, round).Scan(&n); err != nil || n != i+round {
				t.Fatalf("client %d round %d: n=%d err=%v", i, round, n, err)
			}
		}
	}
}

// TestExtended_LargeBatchDoesNotDeadlock sends batches big enough that the
// replies fill the socket buffers before the request has all gone out. A
// proxy that writes the whole request before reading replies deadlocks here;
// a direct connection handles the biggest one in well under a second.
func TestExtended_LargeBatchDoesNotDeadlock(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)
	for _, tc := range []struct{ n, pad, rep int }{{1000, 1024, 64}, {2000, 1024, 64}, {1000, 4096, 16}, {1000, 8 << 10, 8}} {
		t.Run(fmt.Sprintf("%dx%dBx%d", tc.n, tc.pad, tc.rep), func(t *testing.T) {
			port := startRoutingProxy(t, config.FenceRelaxed, nil, nil)
			conn := connectPgx(t, port, pgx.QueryExecModeExec)
			pad := strings.Repeat("x", tc.pad)
			b := &pgx.Batch{}
			for i := 0; i < tc.n; i++ {
				b.Queue("SELECT repeat($1::text, $2::int)", pad, tc.rep)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			start := time.Now()
			br := conn.SendBatch(ctx, b)
			for i := 0; i < tc.n; i++ {
				var s string
				if err := br.QueryRow().Scan(&s); err != nil {
					t.Fatalf("query %d after %v: %v", i, time.Since(start), err)
				}
				if len(s) != tc.pad*tc.rep {
					t.Fatalf("query %d returned %d bytes, want %d", i, len(s), tc.pad*tc.rep)
				}
			}
			if err := br.Close(); err != nil {
				t.Fatal(err)
			}
			t.Logf("batch done in %v", time.Since(start))
		})
	}
}

// TestExtended_SetConfigDoesNotLeakAcrossSessions: a session GUC set through a
// parameterized set_config is a read to the classifier. If it ran on a pooled
// replica connection, the setting would reach the next client on it, which
// for an app using row-level security is another tenant's data.
func TestExtended_SetConfigDoesNotLeakAcrossSessions(t *testing.T) {
	requireCluster(t)
	port := startRoutingProxy(t, config.FenceRelaxed, nil, nil)
	ctx := context.Background()
	a := connectPgx(t, port, pgx.QueryExecModeExec)
	b := connectPgx(t, port, pgx.QueryExecModeExec)
	for i := 0; i < 6; i++ {
		var set string
		if err := a.QueryRow(ctx, "SELECT set_config('app.tenant', $1, false)", "tenant-a").Scan(&set); err != nil {
			t.Fatal(err)
		}
		var seen string
		if err := b.QueryRow(ctx, "SELECT coalesce(current_setting('app.tenant', true), '') || $1::text", "").Scan(&seen); err != nil {
			t.Fatal(err)
		}
		if seen == "tenant-a" {
			t.Fatalf("round %d: session b sees session a's app.tenant", i)
		}
		// a keeps its own setting.
		var own string
		if err := a.QueryRow(ctx, "SELECT current_setting('app.tenant') || $1::text", "").Scan(&own); err != nil {
			t.Fatal(err)
		}
		if own != "tenant-a" {
			t.Fatalf("round %d: session a lost its setting (%q)", i, own)
		}
	}
}

// TestExtended_TransactionModeKeepsSessionState: in transaction mode a
// parameterized set_config or session advisory lock has to pin the session.
// Otherwise DISCARD ALL wipes the setting, or releases the lock, before the
// session's next batch.
func TestExtended_TransactionModeKeepsSessionState(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 2)
	ctx := context.Background()

	a := connectPgx(t, port, pgx.QueryExecModeExec)
	var set string
	if err := a.QueryRow(ctx, "SELECT set_config('app.tenant', $1, false)", "tenant-a").Scan(&set); err != nil {
		t.Fatal(err)
	}
	// Another client runs a batch in between and hands its backend back.
	other := connectPgx(t, port, pgx.QueryExecModeExec)
	var one int
	if err := other.QueryRow(ctx, "SELECT $1::int", 1).Scan(&one); err != nil {
		t.Fatal(err)
	}
	var seen string
	if err := a.QueryRow(ctx, "SELECT coalesce(current_setting('app.tenant', true), '') || $1::text", "").Scan(&seen); err != nil {
		t.Fatal(err)
	}
	if seen != "tenant-a" {
		t.Fatalf("session's own app.tenant = %q after the next batch, want tenant-a", seen)
	}

	l := connectPgx(t, port, pgx.QueryExecModeExec)
	var locked bool
	if err := l.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", int64(4242)).Scan(&locked); err != nil || !locked {
		t.Fatalf("lock: %v %v", locked, err)
	}
	var held int
	if err := l.QueryRow(ctx,
		"SELECT count(*)::int FROM pg_locks WHERE locktype = 'advisory' AND objid = $1 AND pid = pg_backend_pid()", 4242).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held != 1 {
		t.Errorf("the lock isn't on the session's backend any more (count %d)", held)
	}
	if _, err := l.Exec(ctx, "SELECT pg_advisory_unlock($1)", int64(4242)); err != nil {
		t.Fatal(err)
	}
}

// TestExtended_SessionUnwindsWhenClientLeavesMidFlood fills every buffer
// between client, proxy and backend: the backend streams a big result the
// client never reads, while the client sends a message too big for the
// buffers. When the client then disconnects, the proxy has to let go of the
// backend instead of staying blocked writing to it. With a pool of one, a new
// client only gets a backend once it did, and startProxy's cleanup fails the
// test if Serve can't shut down. That covers a Flush stream, one that uses a
// named statement, and a pinned session.
func TestExtended_SessionUnwindsWhenClientLeavesMidFlood(t *testing.T) {
	compose := requireCluster(t)
	for _, tc := range []struct {
		name  string
		named string
		pin   bool
	}{{"flush stream", "", false}, {"named stream", "flood", false}, {"pinned", "flood", true}} {
		t.Run(tc.name, func(t *testing.T) {
			tag := "/*flood_" + strings.ReplaceAll(tc.name, " ", "_") + "*/"
			// Docker Desktop's port forwarding can keep a backend blocked in
			// ClientWrite after the proxy closed its socket, so end it here
			// rather than leave it to the next test.
			t.Cleanup(func() {
				_, _ = runPsqlOn(compose, "primary", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE '%"+tag+"%' AND pid <> pg_backend_pid()")
			})
			port := startProxy(t, config.ModeTransaction, 1)
			ctx := context.Background()
			pc, err := pgconn.Connect(ctx, fmt.Sprintf("host=127.0.0.1 port=%d user=%s password=%s dbname=%s sslmode=disable", port, pgUser, pgPass, pgDB))
			if err != nil {
				t.Fatal(err)
			}
			if tc.pin {
				if _, err := pc.Exec(ctx, "SET application_name = 'flood'").ReadAll(); err != nil {
					t.Fatal(err)
				}
			}
			raw := pc.Conn()
			var buf []byte
			for _, m := range []pgproto3.FrontendMessage{
				&pgproto3.Parse{Name: tc.named, Query: "SELECT repeat('x', 1000) " + tag + " FROM generate_series(1, 2000000)"},
				&pgproto3.Bind{PreparedStatement: tc.named}, &pgproto3.Execute{}, &pgproto3.Flush{},
			} {
				buf, _ = m.Encode(buf)
			}
			if _, err := raw.Write(buf); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // the backend fills every buffer; the client reads nothing
			big, _ := (&pgproto3.Bind{Parameters: [][]byte{[]byte(strings.Repeat("y", 32<<20))}}).Encode(nil)
			_ = raw.SetWriteDeadline(time.Now().Add(3 * time.Second))
			_, _ = raw.Write(big) // stalls partway once the proxy stops reading
			_ = raw.Close()

			// Nothing reads the client any more, so the proxy learns it's gone
			// when a write to it fails, which can take the kernel a few seconds.
			// Before the fix the backend was never freed.
			connStr := fmt.Sprintf("host=127.0.0.1 port=%d user=%s password=%s dbname=%s sslmode=disable", port, pgUser, pgPass, pgDB)
			deadline := time.Now().Add(30 * time.Second)
			for {
				next, err := pgx.Connect(ctx, connStr)
				if err == nil {
					var one int
					err = next.QueryRow(ctx, "SELECT $1::int", 1).Scan(&one)
					_ = next.Close(ctx)
					if err == nil {
						return
					}
				}
				if time.Now().After(deadline) {
					t.Fatalf("the backend is still held 30s after its client left: %v", err)
				}
			}
		})
	}
}

// TestExtended_LargeBatchWritePathAndTxMode covers the two other ways a big
// batch reaches a backend: as a write, which goes out without the read path's
// synchronous head, and through transaction pooling.
func TestExtended_LargeBatchWritePathAndTxMode(t *testing.T) {
	requireCluster(t)
	run := func(t *testing.T, port int, sql string) {
		conn := connectPgx(t, port, pgx.QueryExecModeExec)
		pad := strings.Repeat("x", 1024)
		b := &pgx.Batch{}
		for i := 0; i < 4000; i++ {
			b.Queue(sql, pad, 64)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		br := conn.SendBatch(ctx, b)
		for i := 0; i < 4000; i++ {
			var s string
			if err := br.QueryRow().Scan(&s); err != nil {
				t.Fatalf("query %d: %v", i, err)
			}
		}
		if err := br.Close(); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("routing write", func(t *testing.T) {
		// random() is volatile, so the classifier treats the batch as a write.
		run(t, startRoutingProxy(t, config.FenceStrict, nil, nil), "SELECT repeat($1::text, $2::int) FROM (SELECT random()) r")
	})
	t.Run("transaction mode", func(t *testing.T) {
		run(t, startProxy(t, config.ModeTransaction, 2), "SELECT repeat($1::text, $2::int)")
	})
}
