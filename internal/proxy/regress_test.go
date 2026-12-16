package proxy

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
)

// TestExchange_DoesNotDeadlockOnABigRequest plays a backend that sends its
// whole reply before it reads any of the request, over an unbuffered pipe. A
// proxy that writes the request before it reads replies blocks forever here,
// the way a big pgx.Batch did against a real server.
func TestExchange_DoesNotDeadlockOnABigRequest(t *testing.T) {
	proxyEnd, backendEnd := net.Pipe()
	clientEnd, clientPeer := net.Pipe()
	defer func() { _ = proxyEnd.Close(); _ = backendEnd.Close(); _ = clientEnd.Close(); _ = clientPeer.Close() }()
	go func() { _, _ = io.Copy(io.Discard, clientPeer) }()

	request := bytes.Repeat([]byte("x"), 1<<20)
	reply := backendWire(t,
		&pgproto3.DataRow{Values: [][]byte{bytes.Repeat([]byte("y"), 1<<20)}},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
	go func() {
		_, _ = backendEnd.Write(reply)
		_, _ = io.CopyN(io.Discard, backendEnd, int64(len(request)))
	}()

	s := &session{client: clientEnd}
	done := make(chan error, 1)
	go func() {
		_, err := s.exchange(context.Background(), proxyEnd, request, 1, false)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("exchange: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("exchange deadlocked writing a request while the backend was sending")
	}
}

func TestExchange_CancelUnblocksAStuckWrite(t *testing.T) {
	proxyEnd, backendEnd := net.Pipe() // nothing ever reads backendEnd
	clientEnd, _ := net.Pipe()
	defer func() { _ = proxyEnd.Close(); _ = backendEnd.Close(); _ = clientEnd.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	s := &session{client: clientEnd}
	done := make(chan error, 1)
	go func() {
		_, err := s.exchange(ctx, proxyEnd, []byte("never read"), 1, false)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Error("exchange succeeded after cancel, want an error so the backend is discarded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not unblock exchange")
	}
}

func TestRouting_FlushThenSimpleQueries(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	// A lone Flush has nothing to flush and must not take a backend.
	c.send(&pgproto3.Flush{})
	c.send(&pgproto3.Query{String: "SELECT 1"})
	if r := c.untilReady(); len(r.rows) != 1 {
		t.Fatalf("first query rows = %q", r.rows)
	}
	c.send(&pgproto3.Query{String: "SELECT 2"})
	if r := c.untilReady(); len(r.rows) != 1 {
		t.Fatalf("second query rows = %q", r.rows)
	}
	if routingCount(t, fc.metrics, metrics.TargetPrimary, metrics.ReasonFlush) {
		t.Error("a lone Flush was routed to the primary")
	}
}

func TestRouting_FlushBatchThenSimpleQueries(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	// Cursor-style: run a batch up to a Flush, read the output, then switch to
	// simple queries without ever sending Sync.
	c.send(append(unnamedExec("SELECT 5"), &pgproto3.Flush{})...)
	for {
		if _, ok := c.recv().(*pgproto3.CommandComplete); ok {
			break
		}
	}
	c.send(&pgproto3.Query{String: "SELECT 1"})
	if r := c.untilReady(); len(r.rows) != 1 || r.rows[0][1] != "SELECT 1" {
		t.Fatalf("first simple query: rows=%q", r.rows)
	}
	c.send(&pgproto3.Query{String: "SELECT 2"})
	r := c.untilReady()
	if len(r.rows) != 1 || r.rows[0] != [2]string{"primary", "SELECT 2"} {
		t.Fatalf("second simple query: rows=%q, want it on the pinned primary", r.rows)
	}
}

func TestRouting_SkippedParseIsNotReplayed(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)

	c.send(&pgproto3.Parse{Query: "UPDATE t SET v = 1"}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Sync{})
	c.untilReady()
	// The Execute fails, so the server skips the Parse after it.
	c.send(&pgproto3.Execute{}, &pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Sync{})
	if r := c.untilReady(); r.err == nil {
		t.Fatal("expected the Execute to fail")
	}
	c.send(&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	r := c.untilReady()
	if len(r.rows) == 1 && r.rows[0][1] == "SELECT 1" {
		t.Errorf("the skipped Parse was replayed and ran on %s", r.rows[0][0])
	}
}

func TestRouting_UnreadableFenceSendsReadsToPrimary(t *testing.T) {
	fc := startFakeCluster(t, config.FenceStrict, 10*time.Millisecond)
	c := fc.connect(t)

	fc.primary.lsnFails.Store(true)
	before := fc.primary.lsn.Load()
	if r := c.exec("UPDATE t SET v = $1"); r.err != nil {
		t.Fatalf("write: %s", r.err.Message)
	}
	// The replicas are at the old fence but not at the write. With the new
	// position unknown, a read must not trust the old fence.
	fc.waitReplayed(t, before)
	for i := 0; i < 3; i++ {
		if got := c.servedBy("SELECT v FROM t"); got != "primary" {
			t.Fatalf("read %d with an unreadable fence served by %s, want the primary", i, got)
		}
	}

	// Once the position can be read again the fence is real and reads move
	// back to the replicas when they catch up.
	fc.primary.lsnFails.Store(false)
	if got := c.servedBy("SELECT v FROM t"); got != "primary" {
		t.Fatalf("read served by %s, want the primary while the fence is refreshed", got)
	}
	fc.waitReplayed(t, fc.primary.lsn.Load())
	if got := c.servedBy("SELECT v FROM t"); !isReplica(got) {
		t.Errorf("read after the fence recovered served by %s, want a replica", got)
	}
}

func TestRouting_OversizedFirstMessagePins(t *testing.T) {
	defer func(old int) { maxBufferedMessage = old }(maxBufferedMessage)
	maxBufferedMessage = 1 << 10

	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	big := &pgproto3.Bind{Parameters: [][]byte{[]byte(strings.Repeat("x", 4<<10))}}
	c.send(big, &pgproto3.Execute{}, &pgproto3.Sync{})
	// The fake has no unnamed statement for it, so it fails. What matters is
	// that the client gets an answer instead of being dropped.
	if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
		t.Fatalf("err = %v, want the backend's 26000", r.err)
	}
	if got := c.servedBy("SELECT 1"); got != "primary" {
		t.Errorf("served by %s, want the pinned primary", got)
	}
}

func TestTransactionMode_TerminateMidBatchReusesBackend(t *testing.T) {
	for _, flush := range []bool{false, true} {
		name := "sync"
		if flush {
			name = "flush"
		}
		t.Run(name, func(t *testing.T) {
			fc, _ := startFakeTxProxy(t, 1)
			a := fc.connect(t)
			_, first := a.servedOn("SELECT 1")
			if flush {
				a.send(&pgproto3.Parse{Query: "SELECT 2"}, &pgproto3.Flush{})
				a.recv()
			} else {
				a.send(&pgproto3.Parse{Query: "SELECT 2"}, &pgproto3.Bind{})
			}
			a.send(&pgproto3.Terminate{})

			// A clean exit resets the backend and returns it, so the next client
			// gets the same connection rather than a new one.
			b := fc.connect(t)
			if _, conn := b.servedOn("SELECT 3"); conn != first {
				t.Errorf("next client got %s, want the reused %s", conn, first)
			}
		})
	}
}
