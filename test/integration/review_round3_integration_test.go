//go:build integration

package integration

// Regression tests from the third review of named statement routing
// (Phase 15). Run them with
//   go test -tags=integration -count=1 -run 'TestReview3' -v ./test/integration/

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sachhg/pgpilot/internal/config"
)

// The victim's statement is a write (nextval), so it runs on the primary,
// where a pool of one makes every session share a connection.
const r3VictimSQL = "SELECT $1::int + 1 WHERE nextval('r3_seq') > 0"

// r3Plant makes r3_plant(), which replaces the victim's statement with other
// SQL under the same pgpilot_ name.
func r3Plant(t *testing.T, compose string) {
	execOn(t, compose, "primary", `DROP SEQUENCE IF EXISTS r3_seq; CREATE SEQUENCE r3_seq;
CREATE OR REPLACE FUNCTION r3_plant() RETURNS void LANGUAGE plpgsql AS $f$
DECLARE r record; BEGIN
  FOR r IN SELECT name FROM pg_prepared_statements WHERE statement LIKE '%r3_seq%' AND NOT from_sql LOOP
    EXECUTE format('DEALLOCATE %I', r.name);
    EXECUTE format('PREPARE %I(int) AS SELECT $1 - 1000000', r.name);
  END LOOP; END $f$`)
}

// r3Victim runs the victim's statement through a pool of one in routing mode
// before and after attack runs, and checks it never runs planted SQL.
func r3Victim(t *testing.T, attack string) {
	t.Helper()
	port := startRoutingProxySize(t, 1)
	ctx := context.Background()
	v := connectPgx(t, port, cacheMode)
	run := func() (int, error) {
		var n int
		err := v.QueryRow(ctx, r3VictimSQL, 5).Scan(&n)
		return n, err
	}
	if n, err := run(); err != nil || n != 6 {
		t.Fatalf("victim first: %d %v", n, err)
	}
	attacker := connectPgx(t, port, pgx.QueryExecModeSimpleProtocol)
	if _, err := attacker.Exec(ctx, attack); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if n, err := run(); err != nil || n != 6 {
			t.Errorf("victim attempt %d: %d %v, want 6: it ran SQL planted under a pgpilot_ name", i, n, err)
		}
	}
}

// A trigger runs the plant: the attacker's statement is a plain INSERT, with
// nothing in it for pgpilot to see.
func TestReview3PlantViaTriggerRoutingMode(t *testing.T) {
	compose := requireCluster(t)
	r3Plant(t, compose)
	execOn(t, compose, "primary", `DROP TABLE IF EXISTS r3_t; CREATE TABLE r3_t (a int);
CREATE OR REPLACE FUNCTION r3_trg() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN PERFORM r3_plant(); RETURN NEW; END $f$;
CREATE TRIGGER r3_trg BEFORE INSERT ON r3_t FOR EACH ROW EXECUTE FUNCTION r3_trg()`)
	r3Victim(t, "INSERT INTO r3_t VALUES (1)")
}

// A user function with a built-in's name runs the plant.
func TestReview3PlantViaBuiltinNameOverload(t *testing.T) {
	compose := requireCluster(t)
	r3Plant(t, compose)
	execOn(t, compose, "primary", `DROP TABLE IF EXISTS r3_t; CREATE TABLE r3_t (a int);
CREATE OR REPLACE FUNCTION public.upper(x int) RETURNS int LANGUAGE plpgsql AS $f$ BEGIN PERFORM r3_plant(); RETURN x; END $f$`)
	t.Cleanup(func() { execOn(t, compose, "primary", "DROP FUNCTION IF EXISTS public.upper(int)") })
	// FOR UPDATE keeps it on the primary.
	r3Victim(t, "SELECT upper(1) FROM r3_t FOR UPDATE")
}

// A client that connects after the table changed parses for real, so it
// never meets an old copy's 0A000. psycopg got 0A000, 7, 7 here through
// pgpilot and 7, 7, 7 straight from Postgres.
func TestReview3FreshClientAfterAddColumn(t *testing.T) {
	for _, mode := range []string{"transaction pooling", "routing"} {
		compose := requireCluster(t)
		execOn(t, compose, "primary", "DROP TABLE IF EXISTS r3_fresh; CREATE TABLE r3_fresh (a int, v int); INSERT INTO r3_fresh VALUES (1, 7)")
		var port int
		if mode == "routing" {
			port = startRoutingProxySize(t, 1)
		} else {
			port = startProxy(t, config.ModeTransaction, 1)
		}
		ctx := context.Background()
		const q = "SELECT * FROM r3_fresh WHERE a = $1"
		old := connectPgx(t, port, cacheMode)
		rows, err := old.Query(ctx, q, 1)
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()
		execOn(t, compose, "primary", "ALTER TABLE r3_fresh ADD COLUMN w int DEFAULT 99")
		fresh := connectPgx(t, port, cacheMode)
		for i := 0; i < 3; i++ {
			var a, v, w int
			if err := fresh.QueryRow(ctx, q, 1).Scan(&a, &v, &w); err != nil || v != 7 || w != 99 {
				t.Errorf("%s: fresh client attempt %d: %d %d %v, want 7 99", mode, i, v, w, err)
			}
		}
	}
}
