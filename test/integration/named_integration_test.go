//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sachhg/pgpilot/internal/config"
)

// pgx's default mode prepares a named statement (stmtcache_...) for every
// query with arguments and reuses it, so these tests run in that mode.
const cacheMode = pgx.QueryExecModeCacheStatement

func TestNamed_CacheModeRoutesReadsAndWrites(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)
	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS named_route (id int PRIMARY KEY, v text)")
	port := startRoutingProxy(t, config.FenceStrict, nil, nil)
	conn := connectPgx(t, port, cacheMode)
	ctx := context.Background()

	// Reads run the same prepared statement again and again, on replicas.
	for i := 0; i < 6; i++ {
		if !inRecovery(t, conn) {
			t.Fatalf("read %d was served by the primary, want a replica", i)
		}
	}
	// A write through a named statement goes to the primary (a replica would
	// refuse it as read-only).
	for i := 0; i < 3; i++ {
		if _, err := conn.Exec(ctx,
			"INSERT INTO named_route (id, v) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", i, fmt.Sprint(i)); err != nil {
			t.Fatalf("named write %d: %v", i, err)
		}
	}
	if got := execOn(t, compose, "primary", "SELECT v FROM named_route WHERE id = 2"); got != "2" {
		t.Errorf("primary has v = %q, want 2", got)
	}
	// Once the replicas have the write, reads go back to them.
	waitFor(t, func() bool { return inRecovery(t, conn) })
	var v string
	if err := conn.QueryRow(ctx, "SELECT v FROM named_route WHERE id = $1", 1).Scan(&v); err != nil || v != "1" {
		t.Errorf("read back: v=%q err=%v", v, err)
	}
}

// TestNamed_StrictNeverStale is the fencing acceptance test in pgx's default
// mode: with replication paused, a write and then a read on the same session,
// both through named statements, must never see the old value.
func TestNamed_StrictNeverStale(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)
	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS named_fence (id int PRIMARY KEY, v text)")
	execOn(t, compose, "primary", "INSERT INTO named_fence VALUES (1, 'old') ON CONFLICT (id) DO UPDATE SET v = 'old'")
	waitFor(t, func() bool {
		for _, r := range []string{"replica1", "replica2"} {
			if v, err := runPsqlOn(compose, r, "SELECT v FROM named_fence WHERE id = 1"); err != nil || v != "old" {
				return false
			}
		}
		return true
	})
	pauseReplication(t, compose)
	defer resumeReplication(t, compose)

	ctx := context.Background()
	strict := connectPgx(t, startRoutingProxy(t, config.FenceStrict, nil, nil), cacheMode)
	for i := 0; i < 5; i++ {
		want := fmt.Sprintf("new-%d", i)
		if _, err := strict.Exec(ctx, "UPDATE named_fence SET v = $1 WHERE id = $2", want, 1); err != nil {
			t.Fatalf("write: %v", err)
		}
		var got string
		if err := strict.QueryRow(ctx, "SELECT v FROM named_fence WHERE id = $1", 1).Scan(&got); err != nil {
			t.Fatalf("read: %v", err)
		}
		if got != want {
			t.Fatalf("strict fencing served a STALE read: got %q, want %q", got, want)
		}
	}

	// Relaxed reads go to a frozen replica and see the seed value, which shows
	// the named reads really can reach a replica.
	relaxed := connectPgx(t, startRoutingProxy(t, config.FenceRelaxed, nil, nil), cacheMode)
	var got string
	if err := relaxed.QueryRow(ctx, "SELECT v FROM named_fence WHERE id = $1", 1).Scan(&got); err != nil {
		t.Fatalf("relaxed read: %v", err)
	}
	if got != "old" {
		t.Errorf("relaxed read = %q, want the frozen replica's old", got)
	}
}

func TestNamed_TransactionModeSharesTwoConnections(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 2)
	ctx := context.Background()

	// Eight clients on two backend connections, each with a statement they
	// all share and one of its own. If named statements still pinned, the
	// third client couldn't even finish connecting.
	const clients, rounds = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			conn := connectPgx(t, port, cacheMode)
			own := fmt.Sprintf("SELECT $1::int * %d", c+2)
			for i := 0; i < rounds; i++ {
				var shared, mine int
				if err := conn.QueryRow(ctx, "SELECT $1::int + 1", i).Scan(&shared); err != nil || shared != i+1 {
					errs <- fmt.Errorf("client %d round %d shared: %d %v", c, i, shared, err)
					return
				}
				if err := conn.QueryRow(ctx, own, i).Scan(&mine); err != nil || mine != i*(c+2) {
					errs <- fmt.Errorf("client %d round %d own: %d %v", c, i, mine, err)
					return
				}
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestNamed_BatchInCacheMode(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)
	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS named_batch (id int PRIMARY KEY, v int)")
	execOn(t, compose, "primary", "TRUNCATE named_batch")
	for _, tc := range []struct {
		name string
		port func(t *testing.T) int
	}{
		{"routing", func(t *testing.T) int { return startRoutingProxy(t, config.FenceStrict, nil, nil) }},
		{"transaction mode", func(t *testing.T) int { return startProxy(t, config.ModeTransaction, 2) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execOn(t, compose, "primary", "TRUNCATE named_batch")
			conn := connectPgx(t, tc.port(t), cacheMode)
			ctx := context.Background()
			// pgx prepares the batch's statements in one round trip, then runs
			// every query in the next, all by name.
			for round := 0; round < 2; round++ {
				b := &pgx.Batch{}
				for i := 1; i <= 5; i++ {
					b.Queue("INSERT INTO named_batch (id, v) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", i, i*10+round)
					b.Queue("SELECT v FROM named_batch WHERE id = $1", i)
				}
				br := conn.SendBatch(ctx, b)
				for i := 1; i <= 5; i++ {
					if _, err := br.Exec(); err != nil {
						t.Fatalf("round %d insert %d: %v", round, i, err)
					}
					var v int
					if err := br.QueryRow().Scan(&v); err != nil {
						t.Fatalf("round %d select %d: %v", round, i, err)
					}
					if v != i*10+round {
						t.Fatalf("round %d select %d = %d, want %d", round, i, v, i*10+round)
					}
				}
				if err := br.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestNamed_StatementOutlivesItsBackend kills every backend connection pgpilot
// holds. The client's statements were prepared on connections that are gone,
// so running them again needs a replay on fresh ones.
func TestNamed_StatementOutlivesItsBackend(t *testing.T) {
	compose := requireCluster(t)
	resumeReplication(t, compose)
	execOn(t, compose, "primary", "CREATE TABLE IF NOT EXISTS named_recycle (id int PRIMARY KEY, v int)")
	for _, tc := range []struct {
		name string
		port func(t *testing.T) int
	}{
		{"routing", func(t *testing.T) int { return startRoutingProxy(t, config.FenceRelaxed, nil, nil) }},
		{"transaction mode", func(t *testing.T) int { return startProxy(t, config.ModeTransaction, 2) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := connectPgx(t, tc.port(t), cacheMode)
			ctx := context.Background()
			run := func(i int) {
				t.Helper()
				if _, err := conn.Exec(ctx, "INSERT INTO named_recycle VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", 1, i); err != nil {
					t.Fatalf("write %d: %v", i, err)
				}
				var n int
				if err := conn.QueryRow(ctx, "SELECT $1::int + 1", i).Scan(&n); err != nil || n != i+1 {
					t.Fatalf("read %d: n=%d err=%v", i, n, err)
				}
			}
			run(1)
			for _, svc := range []string{"primary", "replica1", "replica2"} {
				execOn(t, compose, svc, "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "+
					"WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND usename = '"+pgUser+"'")
			}
			// The pool notices the dead connections when it pings them and dials
			// new ones. pgx still thinks its statements exist; pgpilot has to
			// make that true.
			waitFor(t, func() bool {
				var one int
				return conn.QueryRow(ctx, "SELECT $1::int", 1).Scan(&one) == nil
			})
			for i := 2; i < 5; i++ {
				run(i)
			}
		})
	}
}

func TestNamed_DeallocateThroughTheProxy(t *testing.T) {
	requireCluster(t)
	port := startRoutingProxy(t, config.FenceRelaxed, nil, nil)
	conn := connectPgx(t, port, pgx.QueryExecModeExec)
	ctx := context.Background()

	// pgx's Prepare uses the protocol, so this is a protocol-level statement
	// that DEALLOCATE (SQL) has to find by the client's name.
	if _, err := conn.Prepare(ctx, "mine", "SELECT $1::int * 3"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := conn.QueryRow(ctx, "mine", 4).Scan(&n); err != nil || n != 12 {
		t.Fatalf("mine: n=%d err=%v", n, err)
	}
	if _, err := conn.Exec(ctx, "DEALLOCATE mine"); err != nil {
		t.Fatalf("DEALLOCATE mine: %v", err)
	}
	_, err := conn.PgConn().ExecPrepared(ctx, "mine", [][]byte{[]byte("4")}, nil, nil).Close()
	if err == nil || !strings.Contains(err.Error(), `"mine"`) {
		t.Errorf("after DEALLOCATE: err=%v, want the statement gone", err)
	}
	if _, err := conn.Prepare(ctx, "again", "SELECT $1::int * 5"); err != nil {
		t.Fatal(err)
	}
	if err := conn.DeallocateAll(ctx); err != nil {
		t.Fatalf("DeallocateAll: %v", err)
	}
	_, err = conn.PgConn().ExecPrepared(ctx, "again", [][]byte{[]byte("4")}, nil, nil).Close()
	if err == nil {
		t.Error("a statement survived DEALLOCATE ALL")
	}
	// And the session can prepare again afterwards.
	if err := conn.QueryRow(ctx, "SELECT $1::int + 2", 1).Scan(&n); err != nil || n != 3 {
		t.Errorf("after DEALLOCATE ALL: n=%d err=%v", n, err)
	}
}

func TestNamed_PinnedSessionKeepsItsStatements(t *testing.T) {
	requireCluster(t)
	port := startRoutingProxy(t, config.FenceRelaxed, nil, nil)
	conn := connectPgx(t, port, cacheMode)
	ctx := context.Background()
	var n int
	if err := conn.QueryRow(ctx, "SELECT $1::int + 10", 1).Scan(&n); err != nil {
		t.Fatal(err)
	}
	// A session GUC pins the session to the primary. Statements prepared
	// before, on a replica, have to keep working there, and new ones too.
	if _, err := conn.Exec(ctx, "SET application_name = 'pinned_named'"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := conn.QueryRow(ctx, "SELECT $1::int + 10", i).Scan(&n); err != nil || n != i+10 {
			t.Fatalf("old statement after pinning: n=%d err=%v", n, err)
		}
		if err := conn.QueryRow(ctx, "SELECT $1::int + 20", i).Scan(&n); err != nil || n != i+20 {
			t.Fatalf("new statement after pinning: n=%d err=%v", n, err)
		}
	}
	if inRecovery(t, conn) {
		t.Error("a pinned session was served by a replica")
	}
	var app string
	if err := conn.QueryRow(ctx, "SELECT current_setting('application_name') || $1::text", "").Scan(&app); err != nil || app != "pinned_named" {
		t.Errorf("application_name = %q, err=%v; the pin didn't hold", app, err)
	}
}

func TestNamed_ManyStatementsStayUnderTheLimit(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 1)
	conn := connectPgx(t, port, cacheMode)
	ctx := context.Background()
	// More distinct statements than the default limit of 200, on one backend
	// connection: older ones are evicted and replayed when used again.
	for round := 0; round < 2; round++ {
		for i := 0; i < 260; i++ {
			var n int
			if err := conn.QueryRow(ctx, fmt.Sprintf("SELECT $1::int + %d", i), round).Scan(&n); err != nil || n != round+i {
				t.Fatalf("round %d statement %d: n=%d err=%v", round, i, n, err)
			}
		}
	}
	var prepared int
	if err := conn.QueryRow(ctx, "SELECT count(*)::int FROM pg_prepared_statements WHERE name LIKE $1", "pgpilot\\_%").Scan(&prepared); err != nil {
		t.Fatal(err)
	}
	if prepared > config.DefaultMaxPreparedStatements+2 || prepared < 2 {
		t.Errorf("the backend holds %d of pgpilot's statements, want at most about %d", prepared, config.DefaultMaxPreparedStatements)
	}
	t.Logf("backend holds %d prepared statements", prepared)
}
