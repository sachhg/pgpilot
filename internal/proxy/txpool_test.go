package proxy

import (
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
)

func TestTransactionMode_MultiplexesUnnamedBatches(t *testing.T) {
	// One backend connection for two clients: each batch has to hand it back.
	fc, _ := startFakeTxProxy(t, 1)
	a := fc.connect(t)
	if got := a.servedBy("SELECT 1"); got != "primary" {
		t.Fatalf("a: served by %s", got)
	}
	b := fc.connect(t) // needs the connection a just released
	for i := 0; i < 3; i++ {
		if got := b.servedBy("SELECT 2"); got != "primary" {
			t.Fatalf("b: served by %s", got)
		}
		if got := a.servedBy("SELECT 3"); got != "primary" {
			t.Fatalf("a: served by %s", got)
		}
	}
}

func TestTransactionMode_ReplaysUnnamedStatementAfterRelease(t *testing.T) {
	fc, _ := startFakeTxProxy(t, 1)
	a := fc.connect(t)
	a.send(&pgproto3.Parse{Query: "SELECT 4"}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Sync{})
	a.untilReady()

	// b takes the connection in between and runs its own Parse on it.
	b := fc.connect(t)
	b.servedBy("SELECT 5")

	a.send(&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	r := a.untilReady()
	if r.err != nil || len(r.rows) != 1 || r.rows[0][1] != "SELECT 4" {
		t.Errorf("a's Bind after the connection moved: err=%v rows=%q", r.err, r.rows)
	}
	if r.has(&pgproto3.ParseComplete{}) {
		t.Error("replayed ParseComplete reached the client")
	}
}

func TestTransactionMode_NamedStatementSurvivesOtherClients(t *testing.T) {
	fc, _ := startFakeTxProxy(t, 2)
	a := fc.connect(t)
	a.send(&pgproto3.Parse{Name: "s1", Query: "SELECT 6"}, &pgproto3.Sync{})
	a.untilReady()
	for i := 0; i < 3; i++ {
		// Another client between a's batches can take a's connection. s1 has
		// to be there for a anyway, under whatever name the connection has.
		fc.connect(t).servedBy("SELECT 0")
		a.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
		if r := a.untilReady(); r.err != nil || len(r.rows) != 1 {
			t.Fatalf("execute s1: err=%v rows=%q", r.err, r.rows)
		}
	}
}

func TestTransactionMode_ExtendedTransactionHoldsBackend(t *testing.T) {
	fc, _ := startFakeTxProxy(t, 2)
	a := fc.connect(t)
	if r := a.exec("BEGIN"); r.status != 'T' {
		t.Fatalf("BEGIN status %q", r.status)
	}
	fc.connect(t).servedBy("SELECT 0")
	if r := a.exec("SELECT 1"); r.status != 'T' {
		t.Errorf("status %q inside the transaction, want T (same backend)", r.status)
	}
	if r := a.exec("COMMIT"); r.status != 'I' {
		t.Errorf("COMMIT status %q", r.status)
	}
}

func TestTransactionMode_SessionStatePins(t *testing.T) {
	for _, sql := range []string{"SELECT set_config('app.tenant', $1, false)", "SELECT pg_advisory_lock($1)"} {
		t.Run(sql, func(t *testing.T) {
			fc, _ := startFakeTxProxy(t, 2)
			a := fc.connect(t)
			r := a.exec(sql)
			if r.err != nil || len(r.conns) != 1 {
				t.Fatalf("err=%v rows=%q", r.err, r.rows)
			}
			for i := 0; i < 3; i++ {
				// If a weren't pinned, b would get a's connection after a
				// DISCARD ALL and a would lose its setting or lock.
				fc.connect(t).servedBy("SELECT 0")
				if _, conn := a.servedOn("SELECT 1"); conn != r.conns[0] {
					t.Fatalf("a moved from %s to %s", r.conns[0], conn)
				}
			}
		})
	}
}
