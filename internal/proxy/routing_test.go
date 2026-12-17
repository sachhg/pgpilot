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

func TestRouting_ExtendedReadGoesToReplica(t *testing.T) {
	fc := startFakeCluster(t, config.FenceStrict, 10*time.Millisecond)
	c := fc.connect(t)
	for i := 0; i < 4; i++ {
		if got := c.servedBy("SELECT $1::int"); !isReplica(got) {
			t.Fatalf("read %d served by %s, want a replica", i, got)
		}
	}
	if !routingCount(t, fc.metrics, metrics.TargetReplica, metrics.ReasonRead) {
		t.Error("no replica/read routing decision recorded")
	}
}

func TestRouting_ExtendedWriteGoesToPrimaryAndFences(t *testing.T) {
	fc := startFakeCluster(t, config.FenceStrict, 10*time.Millisecond)
	c := fc.connect(t)

	r := c.exec("UPDATE t SET v = $1")
	if r.err != nil {
		t.Fatalf("write failed (a replica would refuse it): %s", r.err.Message)
	}
	if got := fc.primary.ran(); len(got) == 0 || got[len(got)-1] != "UPDATE t SET v = $1" {
		t.Fatalf("primary ran %q, want the UPDATE last", got)
	}

	// The replicas haven't replayed the write, so a strict read falls back.
	if got := c.servedBy("SELECT v FROM t"); got != "primary" {
		t.Errorf("read after write served by %s, want the primary (fence)", got)
	}
	if !routingCount(t, fc.metrics, metrics.TargetPrimary, metrics.ReasonFenceFallback) {
		t.Error("no fence fallback recorded")
	}

	// Once they have, reads go back to the replicas.
	fc.waitReplayed(t, fc.primary.lsn.Load())
	if got := c.servedBy("SELECT v FROM t"); !isReplica(got) {
		t.Errorf("read after the replicas caught up served by %s, want a replica", got)
	}
}

func TestRouting_ExtendedTransactionStaysOnOneBackend(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	if r := c.exec("BEGIN"); r.status != 'T' {
		t.Fatalf("BEGIN status %q, want T", r.status)
	}
	// Every statement has to run on the one connection that ran BEGIN. A
	// second primary connection would report I and a different id.
	var conn string
	for i := 0; i < 3; i++ {
		r := c.exec("SELECT 1")
		if r.status != 'T' || len(r.conns) != 1 {
			t.Fatalf("read %d inside the transaction: status %q rows %q", i, r.status, r.rows)
		}
		if conn == "" {
			conn = r.conns[0]
		}
		if r.conns[0] != conn {
			t.Fatalf("read %d ran on %s, earlier ones on %s", i, r.conns[0], conn)
		}
		// Another session in between must not take the transaction's backend.
		fc.connect(t).servedBy("SELECT 0")
	}
	if !strings.HasPrefix(conn, "primary#") {
		t.Errorf("transaction ran on %s, want a primary connection", conn)
	}
	if r := c.exec("COMMIT"); r.status != 'I' {
		t.Fatalf("COMMIT status %q, want I", r.status)
	}
	if got := c.servedBy("SELECT 1"); !isReplica(got) {
		t.Errorf("read after COMMIT served by %s, want a replica", got)
	}
}

func TestRouting_SessionStateFromAReadPinsToPrimary(t *testing.T) {
	for _, sql := range []string{
		"SELECT set_config('app.tenant', $1, false)",
		"SELECT pg_advisory_lock($1)",
		"SELECT pg_try_advisory_lock_shared($1)",
	} {
		for _, extended := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/extended=%v", sql, extended), func(t *testing.T) {
				fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
				c := fc.connect(t)
				var r reply
				if extended {
					r = c.exec(sql)
				} else {
					c.send(&pgproto3.Query{String: sql})
					r = c.untilReady()
				}
				if r.err != nil || len(r.conns) != 1 {
					t.Fatalf("err=%v rows=%q", r.err, r.rows)
				}
				pinned := r.conns[0]
				if !strings.HasPrefix(pinned, "primary#") {
					t.Fatalf("ran on %s, want the primary: a replica connection would go back to the pool with the state on it", pinned)
				}
				for i := 0; i < 3; i++ {
					if _, conn := c.servedOn("SELECT 1"); conn != pinned {
						t.Fatalf("read %d ran on %s, want the pinned %s", i, conn, pinned)
					}
				}
			})
		}
	}
}

func TestRouting_BindWithoutParseReplaysTheStatement(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	// pgx's describe-then-execute: Parse and Describe in one batch, Bind and
	// Execute in the next. The two batches can land on different backends.
	c.send(&pgproto3.Parse{Query: "SELECT 42"}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil || !r.has(&pgproto3.ParseComplete{}) {
		t.Fatalf("describe batch: err=%v msgs=%T", r.err, r.msgs)
	}

	c.send(&pgproto3.Bind{}, &pgproto3.Describe{ObjectType: 'P'}, &pgproto3.Execute{}, &pgproto3.Sync{})
	r := c.untilReady()
	if r.err != nil {
		t.Fatalf("execute batch failed: %s %s", r.err.Code, r.err.Message)
	}
	if r.has(&pgproto3.ParseComplete{}) {
		t.Error("the replayed Parse's ParseComplete reached the client")
	}
	if len(r.rows) != 1 || r.rows[0][1] != "SELECT 42" || !isReplica(r.rows[0][0]) {
		t.Errorf("rows = %q, want SELECT 42 from a replica", r.rows)
	}

	// A written statement replays on the primary.
	c.send(&pgproto3.Parse{Query: "UPDATE t SET v = 1"}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Sync{})
	c.untilReady()
	c.send(&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil {
		t.Fatalf("replayed write failed (did it land on a replica?): %s", r.err.Message)
	}
}

func TestRouting_SimpleQueryDropsTheUnnamedStatement(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	c.send(&pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Sync{})
	c.untilReady()
	c.send(&pgproto3.Query{String: "SELECT 2"})
	c.untilReady()

	// Postgres would have dropped the unnamed statement at the simple query, so
	// binding it now must fail, not quietly replay the old Parse.
	c.send(&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Errorf("Bind after a simple query: err=%v, want 26000", r.err)
	}
}

func TestRouting_PipelinedBatchesComeBackInOrder(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	// Three units in one write, a write in the middle. They have to share a
	// backend, and the write means that's the primary.
	var msgs []pgproto3.FrontendMessage
	for _, sql := range []string{"SELECT 'a'", "UPDATE t SET v = 2", "SELECT 'b'"} {
		msgs = append(append(msgs, unnamedExec(sql)...), &pgproto3.Sync{})
	}
	c.send(msgs...)

	first, second, third := c.untilReady(), c.untilReady(), c.untilReady()
	if len(first.rows) != 1 || first.rows[0] != [2]string{"primary", "SELECT 'a'"} {
		t.Errorf("first reply rows = %q", first.rows)
	}
	if second.err != nil || len(second.rows) != 0 {
		t.Errorf("second reply: err=%v rows=%q, want the UPDATE's tag only", second.err, second.rows)
	}
	if len(third.rows) != 1 || third.rows[0] != [2]string{"primary", "SELECT 'b'"} {
		t.Errorf("third reply rows = %q", third.rows)
	}

	// Pipelined reads only stay together on a replica.
	msgs = nil
	for _, sql := range []string{"SELECT 1", "SELECT 2", "SELECT 3"} {
		msgs = append(append(msgs, unnamedExec(sql)...), &pgproto3.Sync{})
	}
	fc.waitReplayed(t, fc.primary.lsn.Load())
	c.send(msgs...)
	var servers []string
	for i := 1; i <= 3; i++ {
		r := c.untilReady()
		if len(r.rows) != 1 || r.rows[0][1] != "SELECT "+string(rune('0'+i)) {
			t.Fatalf("reply %d rows = %q, out of order", i, r.rows)
		}
		servers = append(servers, r.rows[0][0])
	}
	if !isReplica(servers[0]) || servers[0] != servers[1] || servers[1] != servers[2] {
		t.Errorf("pipelined reads served by %v, want one replica for all", servers)
	}
}

func TestRouting_NamedStatementPinsWhenOff(t *testing.T) {
	// max_prepared_statements 0 turns named-statement routing off: the old
	// fallback pins the session to the primary.
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond, withStatementLimit(0))
	c := fc.connect(t)

	c.send(&pgproto3.Parse{Name: "s1", Query: "SELECT 7"}, &pgproto3.Describe{ObjectType: 'S', Name: "s1"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil {
		t.Fatalf("named prepare failed: %s", r.err.Message)
	}
	for i := 0; i < 2; i++ {
		c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
		r := c.untilReady()
		if r.err != nil || len(r.rows) != 1 || r.rows[0] != [2]string{"primary", "SELECT 7"} {
			t.Fatalf("execute of s1: err=%v rows=%q", r.err, r.rows)
		}
	}
	// The session is pinned from here on, unnamed batches included.
	if got := c.servedBy("SELECT 1"); got != "primary" {
		t.Errorf("unnamed read after pinning served by %s, want the primary", got)
	}
	if !routingCount(t, fc.metrics, metrics.TargetPrimary, metrics.ReasonExtended) {
		t.Error("no primary/extended routing decision recorded")
	}
	// Names go to the server as the client sent them.
	for _, names := range fc.primary.statements() {
		for _, n := range names {
			if n != "s1" {
				t.Errorf("primary has statement %q, want only the client's s1", n)
			}
		}
	}
}

func TestRouting_SessionGUCPins(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	if r := c.exec("SET application_name = 'x'"); r.err != nil {
		t.Fatal(r.err.Message)
	}
	if got := c.servedBy("SELECT 1"); got != "primary" {
		t.Errorf("read after a session SET served by %s, want the pinned primary", got)
	}
}

func TestRouting_ExtendedReadFailsOver(t *testing.T) {
	// The registry polls once and never again, so it keeps calling replica1
	// healthy after it's gone. Reads routed there have to fail over.
	fc := startFakeCluster(t, config.FenceRelaxed, time.Hour)
	fc.r1.stop()
	c := fc.connect(t)
	for i := 0; i < 4; i++ {
		if got := c.servedBy("SELECT 1"); got == "replica1" {
			t.Fatalf("read %d served by the stopped replica", i)
		}
	}
	if strings.Contains(scrapeMetrics(t, fc.metrics), "pgpilot_read_failovers_total 0") {
		t.Error("no read failover recorded")
	}
}

func TestRouting_FlushStreamsWithoutWaitingForSync(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	// The client asks for the statement description now and sends nothing more
	// until it has it. Waiting for Sync here would deadlock.
	c.send(&pgproto3.Parse{Query: "SELECT 5"}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Flush{})
	for _, want := range []pgproto3.BackendMessage{&pgproto3.ParseComplete{}, &pgproto3.ParameterDescription{}, &pgproto3.RowDescription{}} {
		if got := c.recv(); fmt.Sprintf("%T", got) != fmt.Sprintf("%T", want) {
			t.Fatalf("got %T before Sync, want %T", got, want)
		}
	}

	// Then it finishes the batch. It ran on the primary: the rest of the batch
	// couldn't be seen when the backend was picked.
	c.send(&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	r := c.untilReady()
	if r.err != nil || len(r.rows) != 1 || r.rows[0] != [2]string{"primary", "SELECT 5"} {
		t.Fatalf("rest of the batch: err=%v rows=%q", r.err, r.rows)
	}
	if !routingCount(t, fc.metrics, metrics.TargetPrimary, metrics.ReasonFlush) {
		t.Error("no primary/flush routing decision recorded")
	}

	// The session isn't pinned: the next batch routes on its own, and binding
	// the statement parsed in the Flush batch replays it.
	if got := c.servedBy("SELECT 6"); !isReplica(got) {
		t.Errorf("next read served by %s, want a replica", got)
	}
	c.send(&pgproto3.Parse{Query: "SELECT 8"}, &pgproto3.Flush{})
	if got := c.recv(); fmt.Sprintf("%T", got) != "*pgproto3.ParseComplete" {
		t.Fatalf("got %T, want ParseComplete", got)
	}
	c.send(&pgproto3.Sync{})
	c.untilReady()
	c.send(&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil || len(r.rows) != 1 || r.rows[0][1] != "SELECT 8" {
		t.Errorf("bind after a Flush batch: err=%v rows=%q", r.err, r.rows)
	}
}

func TestRouting_FlushWithNamedStatement(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	c.send(&pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Flush{})
	c.recv()
	// A named statement shows up after the Flush, on the primary the stream
	// went to. It's renamed on the way like anywhere else.
	c.send(&pgproto3.Parse{Name: "s1", Query: "SELECT 9"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err != nil || !r.has(&pgproto3.ParseComplete{}) {
		t.Fatalf("named Parse in a stream: err=%v msgs=%T", r.err, r.msgs)
	}
	// The session isn't pinned, so the next read goes to a replica, which
	// gets the statement replayed.
	c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	r := c.untilReady()
	if r.err != nil || len(r.rows) != 1 || r.rows[0][1] != "SELECT 9" || !isReplica(r.rows[0][0]) {
		t.Errorf("named statement after Flush: err=%v rows=%q, want SELECT 9 from a replica", r.err, r.rows)
	}
	if r.has(&pgproto3.ParseComplete{}) {
		t.Error("the replayed Parse's ParseComplete reached the client")
	}
}

func TestRouting_CopyFromStdinPins(t *testing.T) {
	for _, extended := range []bool{false, true} {
		t.Run(fmt.Sprintf("extended=%v", extended), func(t *testing.T) {
			fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
			c := fc.connect(t)
			if extended {
				c.send(append(unnamedExec("COPY t FROM STDIN"), &pgproto3.Sync{})...)
			} else {
				c.send(&pgproto3.Query{String: "COPY t FROM STDIN"})
			}
			for {
				msg := c.recv()
				if _, ok := msg.(*pgproto3.CopyInResponse); ok {
					break
				}
				if e, ok := msg.(*pgproto3.ErrorResponse); ok {
					t.Fatalf("COPY failed: %s", e.Message)
				}
			}
			// Without a hand-off to the continuous relay nobody reads this data.
			c.send(&pgproto3.CopyData{Data: []byte("1\n")}, &pgproto3.CopyData{Data: []byte("2\n")}, &pgproto3.CopyDone{})
			if extended {
				c.send(&pgproto3.Sync{})
			}
			r := c.untilReady()
			if r.err != nil {
				t.Fatalf("COPY: %s", r.err.Message)
			}
			if got := c.servedBy("SELECT 1"); got != "primary" {
				t.Errorf("read after COPY served by %s, want the pinned primary", got)
			}
		})
	}
}
