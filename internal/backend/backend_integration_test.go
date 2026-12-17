//go:build integration

package backend

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

const primaryAddr = "127.0.0.1:55432"

// TestDial_AuthenticatesAgainstPrimary proves the SCRAM-SHA-256 client is
// correct against PostgreSQL's reference implementation: a successful Dial means
// the real server accepted our proof. Requires `make up`.
func TestDial_AuthenticatesAgainstPrimary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c, err := Dial(ctx, primaryAddr, "pgpilot", "pgpilot", "pgpilot")
	if err != nil {
		t.Fatalf("Dial: %v (is `make up` running?)", err)
	}
	defer func() { _ = c.Close() }()

	if c.Params()["server_version"] == "" {
		t.Error("no server_version ParameterStatus captured during startup")
	}
	if err := c.Ping(ctx); err != nil {
		t.Errorf("Ping: %v", err)
	}
}

func TestDial_WrongPasswordRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := Dial(ctx, primaryAddr, "pgpilot", "not-the-password", "pgpilot"); err == nil {
		t.Fatal("Dial succeeded with a wrong password")
	}
}

// TestDiscardKeepingStatements_KeepsOnlyPreparedStatements checks the reset
// transaction pooling uses between transactions against a real server: session
// state goes, and so do private statements and ones made with SQL PREPARE
// (even hidden in a DO block), while pgpilot's shared statements stay.
func TestDiscardKeepingStatements_KeepsOnlyPreparedStatements(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, primaryAddr, "pgpilot", "pgpilot", "pgpilot")
	if err != nil {
		t.Fatalf("Dial: %v (is `make up` running?)", err)
	}
	defer func() { _ = c.Close() }()

	fe, restore := c.frontend(ctx)
	defer restore()
	fe.Send(&pgproto3.Parse{Name: "pgpilot_1", Query: "SELECT 1"})
	fe.Send(&pgproto3.Parse{Name: "pgpilot_p2", Query: "SELECT 2"})
	fe.Send(&pgproto3.Parse{Name: "client_name", Query: "SELECT 3"})
	fe.Send(&pgproto3.Sync{})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := readToReady(fe); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := runSimple(fe, "SET work_mem = '7MB'; CREATE TEMP TABLE kept_tmp (a int); LISTEN kept_ch; "+
		"PREPARE plain AS SELECT 4; DO $$ BEGIN EXECUTE 'PREPARE hidden AS SELECT 5'; END $$"); err != nil {
		t.Fatal(err)
	}
	c.stmts.Add(KeyFor("SELECT 1", nil), "pgpilot_1")

	if err := c.DiscardKeepingStatements(ctx); err != nil {
		t.Fatalf("DiscardKeepingStatements: %v", err)
	}
	// The order the pool runs them in: reset on release, ping on reuse.
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	row, err := c.QueryRow(ctx, "SELECT current_setting('work_mem'), to_regclass('pg_temp.kept_tmp') IS NULL, (SELECT count(*) FROM pg_listening_channels())")
	if err != nil {
		t.Fatal(err)
	}
	if row[0] == "7MB" || row[1] != "t" || row[2] != "0" {
		t.Errorf("session state survived the reset: %q", row)
	}
	row, err = c.QueryRow(ctx, "SELECT string_agg(name, ',' ORDER BY name) FROM pg_prepared_statements")
	if err != nil {
		t.Fatal(err)
	}
	if row[0] != "pgpilot_1" {
		t.Errorf("statements left after the reset: %q, want only pgpilot_1", row[0])
	}
	fe.Send(&pgproto3.Describe{ObjectType: 'S', Name: "pgpilot_1"})
	fe.Send(&pgproto3.Sync{})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := readToReady(fe); err != nil {
		t.Errorf("the prepared statement didn't survive the ping and reset: %v", err)
	}
	if c.Statements().Len() != 1 {
		t.Errorf("the cache lost the statement")
	}
}

// A statement planted under one of pgpilot's names, through a DO block, is
// dropped by the reset between transactions, and the cache, which can't be
// trusted any more, is cleared.
func TestStatementResets_ClearTheCacheWhenSomethingWasPlanted(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reset func(*Conn, context.Context) error
	}{
		{"between transactions", (*Conn).DiscardKeepingStatements},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c, err := Dial(ctx, primaryAddr, "pgpilot", "pgpilot", "pgpilot")
			if err != nil {
				t.Fatalf("Dial: %v (is `make up` running?)", err)
			}
			defer func() { _ = c.Close() }()
			fe, restore := c.frontend(ctx)
			defer restore()
			fe.Send(&pgproto3.Parse{Name: "pgpilot_1", Query: "SELECT 1"})
			fe.Send(&pgproto3.Sync{})
			if err := fe.Flush(); err != nil {
				t.Fatal(err)
			}
			if err := readToReady(fe); err != nil {
				t.Fatal(err)
			}
			c.stmts.Add(KeyFor("SELECT 1", nil), "pgpilot_1")

			// Clean: nothing to clear.
			if err := tc.reset(c, ctx); err != nil {
				t.Fatal(err)
			}
			if c.Statements().Len() != 1 {
				t.Fatal("a clean reset cleared the cache")
			}
			if err := runSimple(fe, "DO $$ BEGIN EXECUTE 'DEALLOCATE pgpilot_1'; EXECUTE 'PREPARE pgpilot_1 AS SELECT 666'; END $$"); err != nil {
				t.Fatal(err)
			}
			if err := tc.reset(c, ctx); err != nil {
				t.Fatal(err)
			}
			if c.Statements().Len() != 0 {
				t.Error("the cache survived a planted statement")
			}
			row, err := c.QueryRow(ctx, "SELECT count(*) FROM pg_prepared_statements")
			if err != nil {
				t.Fatal(err)
			}
			if row[0] != "0" {
				t.Errorf("%s statements left, want the planted one gone", row[0])
			}
		})
	}
}

// Without PL/pgSQL the statement resets can't run. The first one notices and
// falls back to DISCARD ALL, and so does every later one, rather than
// failing and costing the pool a connection each time.
func TestStatementResets_FallBackWithoutPlpgsql(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	admin, err := Dial(ctx, primaryAddr, "pgpilot", "pgpilot", "pgpilot")
	if err != nil {
		t.Fatalf("Dial: %v (is `make up` running?)", err)
	}
	defer func() { _ = admin.Close() }()
	fe, restore := admin.frontend(ctx)
	defer restore()
	_ = runSimple(fe, "DROP DATABASE IF EXISTS pgpilot_noplpgsql")
	if err := runSimple(fe, "CREATE DATABASE pgpilot_noplpgsql"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runSimple(fe, "DROP DATABASE IF EXISTS pgpilot_noplpgsql") })

	c, err := Dial(ctx, primaryAddr, "pgpilot", "pgpilot", "pgpilot_noplpgsql")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	cfe, crestore := c.frontend(ctx)
	if err := runSimple(cfe, "DROP EXTENSION plpgsql"); err != nil {
		t.Fatal(err)
	}
	crestore()
	for i := 0; i < 2; i++ {
		c.stmts.Add(KeyFor("SELECT 1", nil), "pgpilot_1")
		if err := c.DiscardKeepingStatements(ctx); err != nil {
			t.Fatalf("reset %d: %v", i, err)
		}
		if c.Statements().Len() != 0 {
			t.Errorf("reset %d kept the cache, but DISCARD ALL dropped the statements", i)
		}
	}
	if !c.noDO {
		t.Error("the connection didn't remember it has no PL/pgSQL")
	}
}

// The pool's ping fails a connection that holds a statement made with SQL
// PREPARE, which only something hidden from pgpilot leaves behind, and passes
// a clean one, on the primary and on a hot standby alike.
func TestPing_FailsOnHiddenStatements(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, addr := range []string{primaryAddr, "127.0.0.1:55433", "127.0.0.1:55434"} {
		c, err := Dial(ctx, addr, "pgpilot", "pgpilot", "pgpilot")
		if err != nil {
			t.Fatalf("Dial %s: %v (is `make up` running?)", addr, err)
		}
		if err := c.Ping(ctx); err != nil {
			t.Errorf("%s: clean ping: %v", addr, err)
		}
		fe, restore := c.frontend(ctx)
		// A protocol-level statement is fine: that's what pgpilot makes.
		fe.Send(&pgproto3.Parse{Name: "pgpilot_1", Query: "SELECT 1"})
		fe.Send(&pgproto3.Sync{})
		if err := fe.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := readToReady(fe); err != nil {
			t.Fatal(err)
		}
		if err := c.Ping(ctx); err != nil {
			t.Errorf("%s: ping with a protocol-level statement: %v", addr, err)
		}
		if err := runSimple(fe, "DO $$ BEGIN EXECUTE 'PREPARE pgpilot_2 AS SELECT 666'; END $$"); err != nil {
			t.Fatal(err)
		}
		restore()
		if err := c.Ping(ctx); !errors.Is(err, ErrHiddenStatements) {
			t.Errorf("%s: ping with a hidden PREPARE: %v, want ErrHiddenStatements", addr, err)
		}
		_ = c.Close()
	}
}

// readToReady reads to ReadyForQuery and returns the first error the server
// sent on the way.
func readToReady(fe *pgproto3.Frontend) error {
	var first error
	for {
		msg, err := fe.Receive()
		if err != nil {
			return err
		}
		switch m := msg.(type) {
		case *pgproto3.ErrorResponse:
			if first == nil {
				first = fmt.Errorf("%s %s", m.Code, m.Message)
			}
		case *pgproto3.ReadyForQuery:
			return first
		}
	}
}
