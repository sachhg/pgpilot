//go:build integration

package integration

// Regression tests from the review of named statement routing (Phase 15).
// Each one failed against the first version and compares pgpilot with what
// Postgres does on its own. Run them with
//   go test -tags=integration -count=1 -run 'TestReview' -v ./test/integration/

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sachhg/pgpilot/internal/config"
)

func connectDirect(t *testing.T) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(fmt.Sprintf("host=127.0.0.1 port=55432 user=%s password=%s dbname=%s sslmode=disable", pgUser, pgPass, pgDB))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DefaultQueryExecMode = cacheMode
	c, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// ddlScenario runs pgx (cache mode) through conn: a SELECT * statement, then
// ALTER TABLE ADD COLUMN, then the same query several times. pgx gets one
// 0A000 "cached plan must not change result type", invalidates its statement
// and re-prepares, so every later attempt should succeed.
func ddlScenario(t *testing.T, conn *pgx.Conn, table string) []error {
	ctx := context.Background()
	q := fmt.Sprintf("SELECT * FROM %s WHERE a = $1", table)
	rows, err := conn.Query(ctx, q, 1)
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN c%d int", table, len(table))); err != nil {
		t.Fatal(err)
	}
	var errs []error
	for i := 0; i < 4; i++ {
		rows, err := conn.Query(ctx, q, 1)
		if err == nil {
			for rows.Next() {
			}
			rows.Close()
			err = rows.Err()
		}
		errs = append(errs, err)
	}
	return errs
}

// Control: straight to Postgres, only the first attempt after the ALTER fails.
func TestReviewDDLDirectControl(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP TABLE IF EXISTS rv_ddl_direct; CREATE TABLE rv_ddl_direct (a int); INSERT INTO rv_ddl_direct VALUES (1)")
	errs := ddlScenario(t, connectDirect(t), "rv_ddl_direct")
	for i, err := range errs {
		t.Logf("direct attempt %d: %v", i, err)
	}
	for _, err := range errs[1:] {
		if err != nil {
			t.Errorf("direct: later attempt failed: %v", err)
		}
	}
}

// Through pgpilot it has to recover the same way: the 0A000 drops the stale
// statement from the connection's cache, so pgx's re-prepare is a real Parse.
// A brand-new client on the same backend connection has to work too.
func TestReviewDDLThroughProxyNeverRecovers(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP TABLE IF EXISTS rv_ddl_proxy; CREATE TABLE rv_ddl_proxy (a int); INSERT INTO rv_ddl_proxy VALUES (1)")
	port := startProxy(t, config.ModeTransaction, 1)
	errs := ddlScenario(t, connectPgx(t, port, cacheMode), "rv_ddl_proxy")
	for i, err := range errs {
		t.Logf("proxy attempt %d: %v", i, err)
	}
	for _, err := range errs[1:] {
		if err != nil {
			t.Errorf("proxy: later attempt failed (direct succeeds): %v", err)
		}
	}
	// A fresh client, never saw the old shape.
	fresh := connectPgx(t, port, cacheMode)
	rows, err := fresh.Query(context.Background(), "SELECT * FROM rv_ddl_proxy WHERE a = $1", 1)
	if err == nil {
		for rows.Next() {
		}
		rows.Close()
		err = rows.Err()
	}
	if err != nil {
		t.Errorf("proxy: brand-new client fails: %v", err)
	}
}

// Extended-protocol DEALLOCATE ALL (what pgjdbc sends for
// stmt.execute("DEALLOCATE ALL")) drops pgpilot's statements on the server,
// so the connection's cache has to forget them too, or the next client on
// that connection gets errors.
func TestReviewExtendedDeallocateAllDrift(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	a := connectPgx(t, port, cacheMode)
	var n int
	if err := a.QueryRow(ctx, "SELECT $1::int + 100", 1).Scan(&n); err != nil {
		t.Fatal(err)
	}
	// Unnamed Parse/Bind/Execute/Sync of DEALLOCATE ALL.
	if _, err := a.PgConn().ExecParams(ctx, "DEALLOCATE ALL", nil, nil, nil, nil).Close(); err != nil {
		t.Fatalf("extended DEALLOCATE ALL: %v", err)
	}
	b := connectPgx(t, port, cacheMode)
	if err := b.QueryRow(ctx, "SELECT $1::int + 100", 2).Scan(&n); err != nil {
		t.Errorf("other client after extended DEALLOCATE ALL: %v", err)
	}
}

// A client must not be able to DEALLOCATE one of pgpilot's own statements.
// When it could, the cache drifted, and reusing a client name rebound that
// server name to different SQL: another session's statement then ran the
// wrong SQL.
func TestReviewDeallocatePgpilotNameHijack(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()

	victim := connectPgx(t, port, cacheMode)
	var n int
	if err := victim.QueryRow(ctx, "SELECT $1::int + 1", 5).Scan(&n); err != nil || n != 6 {
		t.Fatalf("victim first: %d %v", n, err)
	}

	other := connectPgx(t, port, cacheMode)
	pc := other.PgConn()
	// Find pgpilot's name for the victim's statement (any session can see it).
	var name string
	if err := other.QueryRow(ctx, "SELECT name FROM pg_prepared_statements WHERE statement = $1", "SELECT $1::int + 1").Scan(&name); err != nil {
		t.Fatalf("find name: %v", err)
	}
	t.Logf("victim's statement is %s on the backend", name)
	if _, err := pc.Exec(ctx, "DEALLOCATE "+name).ReadAll(); err == nil {
		t.Errorf("DEALLOCATE %s of pgpilot's statement went through", name)
	}
	// Running it directly, or making one with a name like it, is refused too.
	var stolen int
	if err := other.QueryRow(ctx, "EXECUTE "+name+"(5)", pgx.QueryExecModeSimpleProtocol).Scan(&stolen); err == nil {
		t.Errorf("EXECUTE %s ran another session's statement: %d", name, stolen)
	}
	if err := other.QueryRow(ctx, "EXECUTE "+name+"(5)", pgx.QueryExecModeExec).Scan(&stolen); err == nil {
		t.Errorf("extended EXECUTE %s ran another session's statement: %d", name, stolen)
	}

	// Prepare x as the same SQL. The first version answered it with a
	// stand-in, so x pointed at the dropped name.
	_, err := pc.Prepare(ctx, "x", "SELECT $1::int + 1", nil)
	t.Logf("prepare x (same SQL): %v", err)
	// Reuse x with different SQL: goes out as Parse <name> and now succeeds.
	_, err = pc.Prepare(ctx, "x", "SELECT $1::int - 1000000", nil)
	t.Logf("prepare x (new SQL): %v", err)

	if err := victim.QueryRow(ctx, "SELECT $1::int + 1", 5).Scan(&n); err != nil {
		t.Fatalf("victim second: %v", err)
	}
	if n != 6 {
		t.Errorf("victim's \"SELECT $1::int + 1\" with 5 returned %d: it ran another session's SQL", n)
	}
	// Last, since a PREPARE pins the session (to the only backend there is).
	if _, err := pc.Exec(ctx, "PREPARE pgpilot_999999 AS SELECT 1").ReadAll(); err == nil {
		t.Error("PREPARE under a pgpilot_ name went through")
	}
}

// Parse in an aborted transaction: Postgres refuses it (25P02). pgpilot used to
// answer with a stand-in ParseComplete when the connection already had the
// statement, so the name stuck in the session map though the client saw
// Prepare fail, and after ROLLBACK pgx got 42P05 for good. Now a Parse in a
// transaction is always a real one.
func TestReviewAbortedTxStandInPoisonsName(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()

	warm := connectPgx(t, port, cacheMode)
	var n int
	if err := warm.QueryRow(ctx, "SELECT $1::int + 7", 1).Scan(&n); err != nil {
		t.Fatal(err)
	}
	_ = warm.Close(ctx) // free the single backend for the next client

	c := connectPgx(t, port, cacheMode)
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = tx.Exec(ctx, "SELECT 1/0")
	err = tx.QueryRow(ctx, "SELECT $1::int + 7", 1).Scan(&n)
	t.Logf("in aborted tx: %v", err)
	_ = tx.Rollback(ctx)
	for i := 0; i < 3; i++ {
		err := c.QueryRow(ctx, "SELECT $1::int + 7", 1).Scan(&n)
		if err != nil {
			t.Errorf("after rollback, attempt %d: %v", i, err)
		}
	}
}

// Same pgx sequence straight to Postgres, as a control.
func TestReviewAbortedTxDirectControl(t *testing.T) {
	requireCluster(t)
	ctx := context.Background()
	c := connectDirect(t)
	tx, _ := c.Begin(ctx)
	_, _ = tx.Exec(ctx, "SELECT 1/0")
	var n int
	err := tx.QueryRow(ctx, "SELECT $1::int + 7", 1).Scan(&n)
	t.Logf("in aborted tx: %v", err)
	_ = tx.Rollback(ctx)
	if err := c.QueryRow(ctx, "SELECT $1::int + 7", 1).Scan(&n); err != nil || !strings.Contains(fmt.Sprint(n), "8") {
		t.Errorf("direct after rollback: %d %v", n, err)
	}
}

// Per-tenant SET LOCAL search_path in transaction mode (doesn't pin). Two
// tenants whose "items" tables differ in shape: Postgres gives each a fresh
// Parse, and so must pgpilot, rather than tenant A's statement (the first
// version answered it with a stand-in for that).
func TestReviewSetLocalSearchPathStandIn(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP SCHEMA IF EXISTS rv_a CASCADE; DROP SCHEMA IF EXISTS rv_b CASCADE; "+
		"CREATE SCHEMA rv_a; CREATE SCHEMA rv_b; CREATE TABLE rv_a.items (id int, name text); "+
		"CREATE TABLE rv_b.items (id int, name text, price int); INSERT INTO rv_a.items VALUES (1,'a'); INSERT INTO rv_b.items VALUES (1,'b',9)")
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	run := func(c *pgx.Conn, schema string) error {
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, "SET LOCAL search_path = "+schema); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT * FROM items WHERE id = $1", 1)
		if err != nil {
			return err
		}
		for rows.Next() {
		}
		rows.Close()
		return rows.Err()
	}
	a := connectPgx(t, port, cacheMode)
	if err := run(a, "rv_a"); err != nil {
		t.Fatalf("tenant a: %v", err)
	}
	b := connectPgx(t, port, cacheMode)
	if err := run(b, "rv_b"); err != nil {
		t.Errorf("tenant b through pgpilot: %v", err)
	}
}

// psycopg 3 in pipeline mode (and with libpq < 17 always) deallocates with SQL
// DEALLOCATE; in pipeline mode that goes over the extended protocol, and the
// client's name has to be found there too.
func TestReviewExtendedDeallocateName(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	pc := connectPgx(t, port, cacheMode).PgConn()
	if _, err := pc.Prepare(ctx, "_pg3_0", "SELECT $1::int", nil); err != nil {
		t.Fatal(err)
	}
	res := pc.ExecParams(ctx, "EXECUTE _pg3_0(41)", nil, nil, nil, nil).Read()
	if res.Err != nil || len(res.Rows) != 1 || string(res.Rows[0][0]) != "41" {
		t.Errorf("extended EXECUTE of the client's own statement: %v %q", res.Err, res.Rows)
	}
	if _, err := pc.ExecParams(ctx, "DEALLOCATE _pg3_0", nil, nil, nil, nil).Close(); err != nil {
		t.Errorf("extended DEALLOCATE of the client's own statement: %v", err)
	}
	if _, err := pc.ExecPrepared(ctx, "_pg3_0", [][]byte{[]byte("1")}, nil, nil).Close(); err == nil {
		t.Error("the statement survived its DEALLOCATE")
	}
	// Nothing is left on the server under the client's name.
	var left int
	conn := connectPgx(t, port, pgx.QueryExecModeSimpleProtocol)
	if err := conn.QueryRow(ctx, "SELECT count(*)::int FROM pg_prepared_statements WHERE name NOT LIKE 'pgpilot\\_%'").Scan(&left); err != nil || left != 0 {
		t.Errorf("statements under client names on the backend: %d %v", left, err)
	}
}

// Transaction mode used to reset with DISCARD ALL; the reset that keeps
// pgpilot's statements has to drop everything else, including a SQL-level
// PREPARE that detection can't see (inside a DO block).
func TestReviewTxModeResetKeepsHiddenPrepare(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeTransaction, 1)
	ctx := context.Background()
	a := connectPgx(t, port, cacheMode)
	if _, err := a.Exec(ctx, "DO $$ BEGIN EXECUTE 'PREPARE rv_hidden AS SELECT 4242'; END $$"); err != nil {
		t.Fatalf("DO PREPARE: %v", err)
	}
	_ = a.Close(ctx)
	b := connectPgx(t, port, cacheMode)
	var n int
	err := b.QueryRow(ctx, "EXECUTE rv_hidden", pgx.QueryExecModeSimpleProtocol).Scan(&n)
	if err == nil {
		t.Errorf("client b ran client a's leftover statement rv_hidden: %d", n)
	}
}

// Two tenants with identically shaped tables and different rows, each
// switching to its schema with SET LOCAL search_path in its transaction, on a
// small transaction-mode pool. Each must read its own rows. A statement
// shared across the two would only stay correct because Postgres re-parses a
// statement when search_path changes; pgpilot doesn't lean on that, and
// parses anything prepared inside a transaction for that session alone.
func TestReviewTenantsWithSameShapeReadOwnRows(t *testing.T) {
	compose := requireCluster(t)
	execOn(t, compose, "primary", "DROP SCHEMA IF EXISTS rv_t1 CASCADE; DROP SCHEMA IF EXISTS rv_t2 CASCADE; "+
		"CREATE SCHEMA rv_t1; CREATE SCHEMA rv_t2; CREATE TABLE rv_t1.items (id int, owner text); "+
		"CREATE TABLE rv_t2.items (id int, owner text); INSERT INTO rv_t1.items VALUES (1,'t1'); INSERT INTO rv_t2.items VALUES (1,'t2')")
	for _, size := range []int{1, 2} {
		t.Run(fmt.Sprintf("pool of %d", size), func(t *testing.T) {
			port := startProxy(t, config.ModeTransaction, size)
			ctx := context.Background()
			read := func(c *pgx.Conn, schema string) (string, error) {
				tx, err := c.Begin(ctx)
				if err != nil {
					return "", err
				}
				defer func() { _ = tx.Rollback(ctx) }()
				if _, err := tx.Exec(ctx, "SET LOCAL search_path = "+schema); err != nil {
					return "", err
				}
				var owner string
				err = tx.QueryRow(ctx, "SELECT owner FROM items WHERE id = $1", 1).Scan(&owner)
				return owner, err
			}
			// Connected one at a time: a client that hasn't sent anything yet
			// still holds the connection it logged in on.
			clients := map[string]*pgx.Conn{}
			for round := 0; round < 4; round++ {
				for _, schema := range []string{"rv_t1", "rv_t2"} {
					if clients[schema] == nil {
						clients[schema] = connectPgx(t, port, cacheMode)
					}
					owner, err := read(clients[schema], schema)
					if err != nil {
						t.Fatalf("round %d %s: %v", round, schema, err)
					}
					if want := strings.TrimPrefix(schema, "rv_"); owner != want {
						t.Fatalf("round %d: %s read %s's row", round, schema, owner)
					}
				}
			}
		})
	}
}
