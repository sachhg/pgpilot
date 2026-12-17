//go:build integration

package backend

import (
	"context"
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
		"PREPARE plain AS SELECT 4; DO $$ BEGIN EXECUTE 'PREPARE hidden AS SELECT 5'; EXECUTE 'PREPARE pgpilot_9 AS SELECT 6'; END $$"); err != nil {
		t.Fatal(err)
	}
	c.stmts.Add(KeyFor("SELECT 1", nil), "pgpilot_1")

	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.DiscardKeepingStatements(ctx); err != nil {
		t.Fatalf("DiscardKeepingStatements: %v", err)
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
