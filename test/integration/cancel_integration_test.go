//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/proxy"
)

// replicaOnlySlowRead runs for ages on a replica and returns at once on the
// primary, so it can only time out where routing sent it. pg_is_in_recovery
// isn't on the classifier's volatile list, so this is a read.
const replicaOnlySlowRead = "SELECT count(*) FROM pg_class a, pg_class b, pg_class c, pg_class d WHERE pg_is_in_recovery()"

// connectCancelling opens a pgx connection to the proxy on port that sends
// a CancelRequest when a query's context ends, instead of dropping the
// connection (pgx's default).
func connectCancelling(t *testing.T, port int) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg, err := pgx.ParseConfig(fmt.Sprintf(
		"host=127.0.0.1 port=%d user=%s password=%s dbname=%s sslmode=disable", port, pgUser, pgPass, pgDB))
	if err != nil {
		t.Fatal(err)
	}
	cfg.BuildContextWatcherHandler = func(pc *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.CancelRequestContextWatcherHandler{Conn: pc, DeadlineDelay: 10 * time.Second}
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgx connect through the proxy: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// isQueryCanceled reports whether err is Postgres's 57014.
func isQueryCanceled(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "57014"
}

// timeOut runs sql with a context that ends after 300ms and checks the
// server cancelled it soon after.
func timeOut(t *testing.T, conn *pgx.Conn, sql string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := conn.Exec(ctx, sql)
	took := time.Since(start)
	if !isQueryCanceled(err) {
		t.Fatalf("%q returned %v after %v, want 57014", sql, err, took)
	}
	if took > 1500*time.Millisecond {
		t.Fatalf("%q took %v to cancel", sql, took)
	}
}

// checkClean runs a few queries and fails on any error.
func checkClean(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range 3 {
		var n int
		if err := conn.QueryRow(ctx, "SELECT $1::int", i).Scan(&n); err != nil || n != i {
			t.Fatalf("query %d after the cancel: %d, %v", i, n, err)
		}
	}
}

func TestCancel_PgxContextTimeout(t *testing.T) {
	requireCluster(t)
	t.Run("session", func(t *testing.T) {
		conn := connectCancelling(t, startProxy(t, config.ModeSession, 2))
		timeOut(t, conn, "SELECT pg_sleep(30)")
		checkClean(t, conn)
	})
	t.Run("transaction", func(t *testing.T) {
		conn := connectCancelling(t, startProxy(t, config.ModeTransaction, 2))
		timeOut(t, conn, "SELECT pg_sleep(30)")
		checkClean(t, conn)
	})
	t.Run("routing", func(t *testing.T) {
		m := metrics.New()
		conn := connectCancelling(t, startRoutingProxy(t, config.FenceRelaxed, nil, m))
		timeOut(t, conn, "SELECT pg_sleep(30)") // volatile, so it runs on the primary
		timeOut(t, conn, replicaOnlySlowRead)
		checkClean(t, conn)
		if !strings.Contains(scrapeText(t, m), `pgpilot_routing_decisions_total{reason="read",target="replica"}`) {
			t.Error("no read was routed to a replica")
		}
		if got := scrapeCounter(t, m, "pgpilot_cancel_requests_forwarded_total"); got != 2 {
			t.Errorf("cancel_requests_forwarded_total = %v, want 2", got)
		}
	})
}

// A cancelled statement aborts the transaction it ran in, as it does on
// Postgres, and ROLLBACK gets the session going again.
func TestCancel_InTransactionAborts(t *testing.T) {
	requireCluster(t)
	for _, mode := range []string{config.ModeSession, config.ModeTransaction} {
		t.Run(mode, func(t *testing.T) {
			conn := connectCancelling(t, startProxy(t, mode, 2))
			ctx := context.Background()
			if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
				t.Fatal(err)
			}
			timeOut(t, conn, "SELECT pg_sleep(30)")
			var pe *pgconn.PgError
			if _, err := conn.Exec(ctx, "SELECT 1"); !errors.As(err, &pe) || pe.Code != "25P02" {
				t.Fatalf("statement in the aborted transaction: %v, want 25P02", err)
			}
			if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
				t.Fatalf("ROLLBACK: %v", err)
			}
			checkClean(t, conn)
		})
	}
}

// With one pooled connection, the next client to get it after a cancel
// sees clean results: the cancel doesn't linger and hit its queries.
func TestCancel_NextClientOnTheBackendIsClean(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 1)
	a := connectCancelling(t, port)
	checkClean(t, a) // each holds its startup backend until its first request
	b := connectCancelling(t, port)
	checkClean(t, b)
	for range 5 {
		timeOut(t, a, "SELECT pg_sleep(30)")
		checkClean(t, b)
	}

	// Now race them: a fires cancels at its own quick queries while b runs
	// short sleeps on the same backend. None of a's cancels may hit b.
	aPg := a.PgConn()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	loop := func(f func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					f()
				}
			}
		}()
	}
	loop(func() { _, _ = a.Exec(context.Background(), "SELECT 1") })
	loop(func() { _ = aPg.CancelRequest(context.Background()) })
	deadline := time.Now().Add(3 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		if _, err := b.Exec(context.Background(), "SELECT pg_sleep(0.01)"); err != nil {
			t.Errorf("b's query %d: %v", i, err)
			break
		}
	}
	close(stop)
	wg.Wait()
}

// psql's own cancel (what Ctrl-C does) goes through too. psql runs in the
// primary's container and gets SIGINT two seconds into the query.
func TestCancel_Psql(t *testing.T) {
	compose := requireCluster(t)
	port := startProxy(t, config.ModeSession, 2)
	cmd := exec.Command("docker", "compose", "-f", compose, "exec", "-T", "-e", "PGPASSWORD="+pgPass, "primary",
		"timeout", "-s", "INT", "2", "psql", "-h", "host.docker.internal", "-p", strconv.Itoa(port),
		"-U", pgUser, "-d", pgDB, "-c", "SELECT pg_sleep(30)")
	start := time.Now()
	out, _ := cmd.CombinedOutput()
	if !strings.Contains(string(out), "canceling statement due to user request") {
		t.Fatalf("psql output after SIGINT:\n%s", out)
	}
	if took := time.Since(start); took > 15*time.Second {
		t.Fatalf("psql took %v", took)
	}
}

// scrapeText returns the metrics in Prometheus text form.
func scrapeText(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}

// A client flooding cancels for its own session gets at most about one
// forward per query it runs, and none while it's idle, so it can't make
// Postgres fork a cancel process for each one.
func TestCancel_FloodIsBounded(t *testing.T) {
	requireCluster(t)
	m := metrics.New()
	port := startProxyWithMetrics(t, config.ModeSession, m)
	a := connectCancelling(t, port)
	checkClean(t, a)
	aPg := a.PgConn()
	forwards := func() float64 { return scrapeCounter(t, m, "pgpilot_cancel_requests_forwarded_total") }

	flood := func(d time.Duration, during func()) int64 {
		stop := make(chan struct{})
		var wg sync.WaitGroup
		var sent atomic.Int64
		for range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					_ = aPg.CancelRequest(context.Background())
					sent.Add(1)
				}
			}()
		}
		end := time.Now().Add(d)
		for time.Now().Before(end) {
			during()
		}
		close(stop)
		wg.Wait()
		return sent.Load()
	}

	// Idle: nothing to cancel, so nothing goes to the backend.
	sent := flood(2*time.Second, func() { time.Sleep(10 * time.Millisecond) })
	if got := forwards(); got != 0 {
		t.Fatalf("%d cancels for an idle session forwarded %v times", sent, got)
	}
	if got := scrapeCounter(t, m, `pgpilot_cancel_requests_dropped_total{reason="idle"}`); got == 0 {
		t.Fatal("no idle drops counted")
	}

	// Busy: each query can be cancelled, but only a few times at most.
	queries := 0
	sent = flood(2*time.Second, func() {
		queries++
		_, _ = a.Exec(context.Background(), "SELECT pg_sleep(0.05)")
	})
	got := forwards()
	t.Logf("%d cancels during %d queries: %v forwarded", sent, queries, got)
	if got == 0 || got > float64(3*queries+3) {
		t.Fatalf("%d cancels during %d queries forwarded %v times, want between 1 and %d", sent, queries, got, 3*queries+3)
	}
}

// startProxyWithMetrics is startProxy with the proxy's metrics in m.
func startProxyWithMetrics(t *testing.T, mode string, m *metrics.Metrics) int {
	t.Helper()
	cfg := &config.Config{Listen: "0.0.0.0:0", Primary: primaryHostPort,
		Users: []config.User{{Name: pgUser, Password: pgPass}}, Pool: config.Pool{Mode: mode}}
	mgr := backend.NewManager(cfg.Primary, map[string]string{pgUser: pgPass}, backendDialer(t),
		backend.PoolConfig{MaxSize: 2, AcquireTimeout: 5 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	srv, err := proxy.New(proxy.Config{ListenAddr: cfg.Listen, Users: cfg, Manager: mgr, Metrics: m,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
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
	return addr.(*net.TCPAddr).Port
}
