package proxy

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/pgtest"
)

// startFakeModeProxy runs a proxy in the given pool mode, with no replicas,
// over one fake primary and a pool of maxSize connections.
func startFakeModeProxy(t *testing.T, mode string, maxSize int, opts ...func(*Config)) *fakeCluster {
	t.Helper()
	primary := startFakePG(t, "primary", false)
	cfg := &config.Config{
		Primary: primary.addr(),
		Users:   []config.User{{Name: fakeUser, Password: fakePassword}},
		Pool:    config.Pool{Mode: mode},
	}
	mgr := backend.NewManager(cfg.Primary, map[string]string{fakeUser: fakePassword}, backend.NewDialer(backend.DialerConfig{}),
		backend.PoolConfig{MaxSize: maxSize, AcquireTimeout: 5 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	m := metrics.New()
	pcfg := Config{ListenAddr: "127.0.0.1:0", Users: cfg, Manager: mgr, Metrics: m, Logger: discardLogger()}
	for _, o := range opts {
		o(&pcfg)
	}
	srv, err := New(pcfg)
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
	return &fakeCluster{primary: primary, metrics: m, addr: addr.String()}
}

// cancelRequest is the wire form of a CancelRequest.
func cancelRequest(pid, key uint32) []byte {
	b, _ := (&pgproto3.CancelRequest{ProcessID: pid, SecretKey: key}).Encode(nil)
	return b
}

// tryCancel sends a CancelRequest on conn and waits for the proxy to hang
// up. It fails if the proxy answers anything or keeps the connection open.
func tryCancel(conn net.Conn, pid, key uint32) error {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write(cancelRequest(pid, key)); err != nil {
		return err
	}
	n, err := io.Copy(io.Discard, conn)
	if n != 0 {
		return fmt.Errorf("the proxy answered a cancel request with %d bytes", n)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return errors.New("the proxy kept the cancel connection open")
	}
	return nil
}

// sendCancel sends a cleartext CancelRequest to addr the way pgx does.
func sendCancel(t *testing.T, addr string, pid, key uint32) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if err := tryCancel(conn, pid, key); err != nil {
		t.Fatal(err)
	}
}

// metricValue reads one series from the metrics, 0 if it isn't there.
func metricValue(t *testing.T, m *metrics.Metrics, series string) float64 {
	t.Helper()
	sc := bufio.NewScanner(strings.NewReader(scrapeMetrics(t, m)))
	for sc.Scan() {
		if rest, ok := strings.CutPrefix(sc.Text(), series+" "); ok {
			v, err := strconv.ParseFloat(rest, 64)
			if err != nil {
				t.Fatalf("%s: %v", series, err)
			}
			return v
		}
	}
	return 0
}

func dropped(t *testing.T, m *metrics.Metrics, reason string) float64 {
	t.Helper()
	return metricValue(t, m, fmt.Sprintf(`pgpilot_cancel_requests_dropped_total{reason=%q}`, reason))
}

func forwarded(t *testing.T, m *metrics.Metrics) float64 {
	t.Helper()
	return metricValue(t, m, "pgpilot_cancel_requests_forwarded_total")
}

// sleeping waits until one of fakes runs a pg_sleep and returns it and the
// connection running it.
func sleeping(t *testing.T, fakes ...*fakePG) (*fakePG, string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, f := range fakes {
			f.mu.Lock()
			for id, fc := range f.state {
				if fc.sleeping != nil {
					f.mu.Unlock()
					return f, id
				}
			}
			f.mu.Unlock()
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("no backend ever started the pg_sleep")
	return nil, ""
}

// cancelSleep runs sql, a sleep, on c with a simple query, cancels it
// through the proxy, and checks the client gets 57014 and that the cancel
// reached the connection running the sleep and nothing else. It returns the
// backend that ran it.
func cancelSleep(t *testing.T, fc *fakeCluster, c *fakeClient, sql string, fakes ...*fakePG) *fakePG {
	t.Helper()
	c.send(&pgproto3.Query{String: sql})
	f, conn := sleeping(t, fakes...)
	before := len(f.cancelsSeen())
	sendCancel(t, fc.addr, c.pid, c.key)
	r := c.untilReady()
	if r.err == nil || r.err.Code != "57014" {
		t.Fatalf("pg_sleep after a cancel returned %+v, want 57014", r.err)
	}
	got := f.cancelsSeen()[before:]
	if len(got) != 1 || got[0].conn != conn || !got[0].hit {
		t.Fatalf("%s got cancels %+v, want one that stopped the sleep on %s", f.name, got, conn)
	}
	for _, other := range fakes {
		if other != f && len(other.cancelsSeen()) != 0 {
			t.Fatalf("%s got cancels %+v, want none", other.name, other.cancelsSeen())
		}
	}
	return f
}

func TestCancelKeys_UniquePositiveAndRemoved(t *testing.T) {
	var k cancelKeys
	const n = 2000
	pids := map[uint32]uint32{}
	secrets := map[uint32]bool{}
	for range n {
		pid, secret, err := k.add(newCancelSlot())
		if err != nil {
			t.Fatal(err)
		}
		if pid == 0 || pid > math.MaxInt32 {
			t.Fatalf("pid %d isn't a positive int32", pid)
		}
		if _, dup := pids[pid]; dup {
			t.Fatalf("pid %d handed out twice", pid)
		}
		pids[pid] = secret
		secrets[secret] = true
	}
	if len(secrets) < n-5 {
		t.Fatalf("%d sessions share %d secrets; they should be random", n, len(secrets))
	}
	for pid, secret := range pids {
		if k.find(pid, secret) == nil {
			t.Fatalf("pid %d not found with its secret", pid)
		}
		k.remove(pid)
		if k.find(pid, secret) != nil {
			t.Fatalf("pid %d still found after remove", pid)
		}
	}
	if len(k.byPID) != 0 {
		t.Fatalf("%d entries left after removing them all", len(k.byPID))
	}
}

func TestCancelKeys_WrongSecretOrPID(t *testing.T) {
	var k cancelKeys
	slot := newCancelSlot()
	pid, secret, err := k.add(slot)
	if err != nil {
		t.Fatal(err)
	}
	if k.find(pid, secret) != slot {
		t.Fatal("right key didn't find the session")
	}
	// Any single bit off, in any byte, misses.
	for bit := range 32 {
		if k.find(pid, secret^(1<<bit)) != nil {
			t.Fatalf("secret with bit %d flipped matched", bit)
		}
	}
	if k.find(pid^1, secret) != nil || k.find(0, 0) != nil {
		t.Fatal("unknown pid matched")
	}
}

func TestCancelSlot_LetGoWaitsForForwards(t *testing.T) {
	slot := newCancelSlot()
	if _, _, why := slot.begin(); why != metrics.DropNotHeld {
		t.Fatalf("begin before any hold: %q, want not_held", why)
	}
	slot.hold("a", &backend.Conn{})
	slot.busy()
	target, gen, why := slot.begin()
	if why != "" || target.addr != "a" {
		t.Fatalf("begin = %+v, %q; want the held backend", target, why)
	}
	released := make(chan bool, 1)
	go func() { released <- slot.letGo() }()
	select {
	case <-released:
		t.Fatal("letGo returned while a forward was under way")
	case <-time.After(50 * time.Millisecond):
	}
	if _, _, why := slot.begin(); why == "" {
		t.Fatal("begin found a backend while letGo was waiting")
	}
	slot.end(gen, false)
	if reusable := <-released; !reusable {
		t.Fatal("a confirmed forward left the connection unusable")
	}
}

func TestCancelSlot_UnconfirmedForwardTaintsTheConnection(t *testing.T) {
	slot := newCancelSlot()
	slot.hold("a", &backend.Conn{})
	slot.busy()
	_, gen, _ := slot.begin()
	slot.end(gen, true)
	if slot.letGo() {
		t.Fatal("letGo reused a connection a cancel might still reach")
	}
	if slot.letGo() {
		t.Fatal("asked again, letGo forgot the cancel that might still land")
	}
	slot.hold("b", &backend.Conn{})
	if !slot.letGo() {
		t.Fatal("a fresh hold kept the last connection's taint")
	}

	// A forward to a connection that was closed (forget) and replaced
	// doesn't taint the new one when it ends late.
	slot.hold("c", &backend.Conn{})
	slot.busy()
	_, old, _ := slot.begin()
	slot.forget()
	slot.hold("d", &backend.Conn{})
	slot.end(old, true)
	if !slot.letGo() {
		t.Fatal("a late forward to a closed connection tainted the next one")
	}
}

// One forward per session at a time, and none to a backend with nothing
// to cancel.
func TestCancelSlot_OneForwardAndNoneWhenIdle(t *testing.T) {
	slot := newCancelSlot()
	slot.hold("a", &backend.Conn{})
	if _, _, why := slot.begin(); why != metrics.DropIdle {
		t.Fatalf("begin on a fresh connection: %q, want idle", why)
	}
	slot.busy()
	_, gen, why := slot.begin()
	if why != "" {
		t.Fatalf("begin on a busy connection: %q", why)
	}
	if _, _, why := slot.begin(); why != metrics.DropInFlight {
		t.Fatalf("second begin: %q, want already_in_flight", why)
	}
	slot.end(gen, false)
	if _, gen, why := slot.begin(); why != "" {
		t.Fatalf("begin after the first ended: %q", why)
	} else {
		slot.end(gen, false)
	}
	slot.idle()
	if _, _, why := slot.begin(); why != metrics.DropIdle {
		t.Fatalf("begin after idle: %q, want idle", why)
	}
}

// The counting a pass-through relay does: Query, Sync and FunctionCall each
// get a ReadyForQuery, and anything after the last of them leaves the
// backend busy.
func TestCancelSlot_CountsMessagesAndReadyForQuery(t *testing.T) {
	slot := newCancelSlot()
	slot.hold("a", &backend.Conn{})
	isIdle := func() bool {
		_, gen, why := slot.begin()
		if why == "" {
			slot.end(gen, false)
		}
		return why == metrics.DropIdle
	}
	steps := []struct {
		do   func()
		idle bool
	}{
		{func() { slot.sent('Q'); slot.sent('Q') }, false}, // two pipelined queries
		{slot.ready, false},
		{slot.ready, true},
		{func() { slot.sent('P'); slot.sent('B'); slot.sent('E'); slot.sent('H') }, false}, // Flush, no Sync
		{func() { slot.sent('S') }, false},
		{slot.ready, true},
		{func() { slot.sent('S'); slot.sent('P') }, false}, // a Parse after the Sync
		{slot.ready, false},
		{slot.ready, false}, // a stray ReadyForQuery can't make it idle
		{func() { slot.sent('F') }, false},
		{slot.ready, true},
	}
	for i, st := range steps {
		st.do()
		if got := isIdle(); got != st.idle {
			t.Fatalf("step %d: idle = %v, want %v", i, got, st.idle)
		}
	}
}

func TestCancel_UnknownKeyGetsNothing(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeSession, 2)
	c := fc.connect(t)
	if c.pid == 0 || c.pid > math.MaxInt32 {
		t.Fatalf("BackendKeyData pid %d isn't a positive int32", c.pid)
	}
	sendCancel(t, fc.addr, c.pid, c.key^1)
	sendCancel(t, fc.addr, c.pid^1, c.key)
	// A protocol 3.2 cancel with a longer key never matches.
	conn, err := net.Dial("tcp", fc.addr)
	if err != nil {
		t.Fatal(err)
	}
	long := append(cancelRequest(c.pid, c.key), 0, 0, 0, 0)
	long[3] = byte(len(long))
	_, _ = conn.Write(long)
	if n, _ := io.Copy(io.Discard, conn); n != 0 {
		t.Fatalf("the proxy answered a long cancel with %d bytes", n)
	}
	_ = conn.Close()

	if got := dropped(t, fc.metrics, metrics.DropUnknownKey); got != 3 {
		t.Fatalf("unknown_key drops = %v, want 3", got)
	}
	if got := fc.primary.cancelsSeen(); len(got) != 0 {
		t.Fatalf("backend got %+v, want nothing", got)
	}
	if r := c.exec("SELECT 1"); r.err != nil {
		t.Fatalf("session broke after bad cancels: %s", r.err.Message)
	}
}

// Session pooling: the session's own backend is always the one to cancel.
func TestCancel_SessionMode(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeSession, 2)
	c := fc.connect(t)
	cancelSleep(t, fc, c, "SELECT pg_sleep(10)", fc.primary)
	if r := c.exec("SELECT 1"); r.err != nil {
		t.Fatalf("query after the cancel: %s", r.err.Message)
	}
	if got := metricValue(t, fc.metrics, "pgpilot_cancel_requests_total"); got != 1 {
		t.Errorf("cancel_requests_total = %v, want 1", got)
	}
	if got := forwarded(t, fc.metrics); got != 1 {
		t.Errorf("forwarded = %v, want 1", got)
	}
}

// Transaction pooling: a cancel goes to the backend held for the current
// transaction or request, and is a no-op between them.
func TestCancel_TransactionMode(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeTransaction, 2)
	c := fc.connect(t)
	if r := c.exec("SELECT 1"); r.err != nil {
		t.Fatal(r.err.Message)
	}

	// Between transactions nothing is held, so nothing is sent.
	sendCancel(t, fc.addr, c.pid, c.key)
	if got := fc.primary.cancelsSeen(); len(got) != 0 {
		t.Fatalf("cancel between transactions reached the backend: %+v", got)
	}
	if got := dropped(t, fc.metrics, metrics.DropNotHeld); got != 1 {
		t.Fatalf("not_held drops = %v, want 1", got)
	}

	// A request on its own.
	cancelSleep(t, fc, c, "SELECT pg_sleep(10)", fc.primary)

	// Inside a transaction: the cancel aborts it, and ROLLBACK recovers.
	c.send(&pgproto3.Query{String: "BEGIN"})
	if r := c.untilReady(); r.status != 'T' {
		t.Fatalf("BEGIN left status %q", r.status)
	}
	before := len(fc.primary.cancelsSeen())
	cancelSleep(t, fc, c, "SELECT pg_sleep(10)", fc.primary)
	if r := c.exec("SELECT 1"); r.err == nil || r.err.Code != "25P02" {
		t.Fatalf("query in the aborted transaction returned %+v, want 25P02", r.err)
	}
	c.send(&pgproto3.Query{String: "ROLLBACK"})
	if r := c.untilReady(); r.err != nil || r.status != 'I' {
		t.Fatalf("ROLLBACK: %+v status %q", r.err, r.status)
	}
	if r := c.exec("SELECT 1"); r.err != nil {
		t.Fatalf("query after ROLLBACK: %s", r.err.Message)
	}
	if got := len(fc.primary.cancelsSeen()) - before; got != 1 {
		t.Fatalf("backend got %d cancels for the transaction, want 1", got)
	}
}

// Routing: the cancel goes to whichever backend runs the request, here a
// replica for a read.
func TestCancel_RoutingReplicaRead(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	c := fc.connect(t)
	if f := cancelSleep(t, fc, c, "SELECT slow_read(10)", fc.primary, fc.r1, fc.r2); !f.replica {
		t.Fatalf("the read ran on %s, want a replica", f.name)
	}
	if r := c.exec("SELECT 1"); r.err != nil {
		t.Fatalf("query after the cancel: %s", r.err.Message)
	}
}

// In a transaction the cancel goes to the primary the transaction runs on,
// and once the session pins, to the pinned backend.
func TestCancel_RoutingTransactionAndPin(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	all := []*fakePG{fc.primary, fc.r1, fc.r2}
	c := fc.connect(t)

	c.send(&pgproto3.Query{String: "BEGIN"})
	c.untilReady()
	if f := cancelSleep(t, fc, c, "SELECT pg_sleep(10)", all...); f != fc.primary {
		t.Fatalf("sleep in a transaction ran on %s, want the primary", f.name)
	}
	c.send(&pgproto3.Query{String: "ROLLBACK"})
	c.untilReady()

	// A session GUC pins the session to its backend for good.
	if r := c.exec("SET application_name = 'x'"); r.err != nil {
		t.Fatal(r.err.Message)
	}
	before := len(fc.primary.cancelsSeen())
	c.send(&pgproto3.Query{String: "SELECT pg_sleep(10)"})
	f, conn := sleeping(t, all...)
	sendCancel(t, fc.addr, c.pid, c.key)
	if r := c.untilReady(); r.err == nil || r.err.Code != "57014" {
		t.Fatalf("pinned sleep returned %+v, want 57014", r.err)
	}
	got := f.cancelsSeen()
	if f == fc.primary {
		got = got[before:]
	}
	if len(got) != 1 || got[0].conn != conn || !got[0].hit {
		t.Fatalf("pinned backend %s got %+v, want the cancel for %s", f.name, got, conn)
	}
	if r := c.exec("SELECT 1"); r.err != nil {
		t.Fatalf("query after the cancel: %s", r.err.Message)
	}
}

// A batch that streams on Flush holds its backend until its ReadyForQuery,
// and a cancel in between goes there.
func TestCancel_FlushStream(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond)
	all := []*fakePG{fc.primary, fc.r1, fc.r2}
	c := fc.connect(t)
	c.send(&pgproto3.Parse{Query: "SELECT pg_sleep(10)"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Flush{})
	f, conn := sleeping(t, all...)
	sendCancel(t, fc.addr, c.pid, c.key)
	for _, want := range []string{"*pgproto3.ParseComplete", "*pgproto3.BindComplete", "*pgproto3.ErrorResponse"} {
		got := c.recv()
		if fmt.Sprintf("%T", got) != want {
			t.Fatalf("got %T before Sync, want %s", got, want)
		}
		if e, ok := got.(*pgproto3.ErrorResponse); ok && e.Code != "57014" {
			t.Fatalf("got error %s %s, want 57014", e.Code, e.Message)
		}
	}
	c.send(&pgproto3.Sync{})
	if r := c.untilReady(); r.status != 'I' {
		t.Fatalf("status after Sync = %q", r.status)
	}
	if got := f.cancelsSeen(); len(got) != 1 || got[0].conn != conn {
		t.Fatalf("%s got %+v, want the cancel for %s", f.name, got, conn)
	}
	if r := c.exec("SELECT 1"); r.err != nil {
		t.Fatalf("query after the cancel: %s", r.err.Message)
	}
}

// A read that fails over to another backend takes its cancel with it.
func TestCancel_FollowsReadFailover(t *testing.T) {
	fc := startFakeCluster(t, config.FenceRelaxed, time.Hour)
	fc.r1.stop()
	c := fc.connect(t)
	for range 4 {
		before := metricValue(t, fc.metrics, "pgpilot_read_failovers_total")
		f := cancelSleep(t, fc, c, "SELECT slow_read(10)", fc.primary, fc.r1, fc.r2)
		if f == fc.r1 {
			t.Fatal("the read ran on the stopped replica")
		}
		if metricValue(t, fc.metrics, "pgpilot_read_failovers_total") > before {
			return // this read failed over, and the cancel followed it
		}
	}
	t.Fatal("no read failed over")
}

// Once the request is over and the backend is back in the pool, a late
// cancel isn't sent anywhere.
func TestCancel_AfterReleaseIsDropped(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeTransaction, 1)
	a := fc.connect(t)
	if r := a.exec("SELECT 1"); r.err != nil {
		t.Fatal(r.err.Message)
	}
	b := fc.connect(t) // gets the one connection a just gave back
	b.send(&pgproto3.Query{String: "BEGIN"})
	b.untilReady()
	sendCancel(t, fc.addr, a.pid, a.key)
	if got := fc.primary.cancelsSeen(); len(got) != 0 {
		t.Fatalf("a's late cancel reached the backend b holds: %+v", got)
	}
	if got := dropped(t, fc.metrics, metrics.DropNotHeld); got != 1 {
		t.Fatalf("not_held drops = %v, want 1", got)
	}
}

// One client hammers cancels at its own quick queries while another runs
// sleeps on the same, single pooled connection. The cancels race the
// release every time, and none may ever stop the other client's sleep.
func TestCancel_RaceWithRelease(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeTransaction, 1)
	a := fc.connect(t)
	if r := a.exec("SELECT 1"); r.err != nil {
		t.Fatal(r.err.Message)
	}
	b := fc.connect(t)
	if r := b.exec("SELECT 1"); r.err != nil {
		t.Fatal(r.err.Message)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	wg.Add(2)
	query := wire(t, &pgproto3.Query{String: "SELECT 1"})
	go func() { // a's queries
		defer wg.Done()
		fe := a.fe
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := a.conn.Write(query); err != nil {
				errs <- err
				return
			}
			for {
				msg, err := fe.Receive()
				if err != nil {
					errs <- err
					return
				}
				if _, ok := msg.(*pgproto3.ReadyForQuery); ok {
					break
				}
			}
		}
	}()
	go func() { // a's cancels
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			conn, err := net.Dial("tcp", fc.addr)
			if err != nil {
				errs <- err
				return
			}
			if err := tryCancel(conn, a.pid, a.key); err != nil {
				errs <- err
				return
			}
		}
	}()

	deadline := time.Now().Add(1500 * time.Millisecond)
	for i := 0; time.Now().Before(deadline); i++ {
		b.send(&pgproto3.Query{String: "SELECT pg_sleep(0.002)"})
		if r := b.untilReady(); r.err != nil {
			t.Errorf("b's sleep %d failed: %s %s", i, r.err.Code, r.err.Message)
			break
		}
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	for _, c := range fc.primary.cancelsSeen() {
		if c.hit {
			t.Fatalf("a cancel stopped b's query: %+v", c)
		}
	}
	if forwarded(t, fc.metrics) == 0 {
		t.Fatal("no cancel was ever forwarded, so nothing raced")
	}
}

// A backend that never closes the cancel connection doesn't hold the
// client's cancel connection open, and the backend it was aimed at is closed
// rather than handed to someone else, since the cancel could still land.
func TestCancel_ForwardTimesOut(t *testing.T) {
	defer func(d time.Duration) { cancelForwardTimeout = d }(cancelForwardTimeout)
	cancelForwardTimeout = 200 * time.Millisecond

	fc := startFakeModeProxy(t, config.ModeTransaction, 1)
	c := fc.connect(t)
	c.send(&pgproto3.Query{String: "BEGIN"})
	c.untilReady()
	_, before := c.servedOn("SELECT 1")

	fc.primary.hangCancels.Store(true)
	c.send(&pgproto3.Query{String: "SELECT pg_sleep(1)"})
	sleeping(t, fc.primary)
	start := time.Now()
	sendCancel(t, fc.addr, c.pid, c.key)
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("the cancel connection stayed open %v", took)
	}
	if got := metricValue(t, fc.metrics, "pgpilot_cancel_forward_errors_total"); got != 1 {
		t.Fatalf("forward errors = %v, want 1", got)
	}
	if r := c.untilReady(); r.err != nil {
		t.Fatalf("the sleep the cancel never reached failed: %s", r.err.Message)
	}
	fc.primary.hangCancels.Store(false)

	c.send(&pgproto3.Query{String: "COMMIT"})
	c.untilReady()
	if _, after := c.servedOn("SELECT 1"); after == before {
		t.Fatalf("the connection a cancel might still reach (%s) went back into the pool", before)
	}
}

// sleepingConns counts the pg_sleeps running on f.
func sleepingConns(f *fakePG) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, fc := range f.state {
		if fc.sleeping != nil {
			n++
		}
	}
	return n
}

// startSleeps has each client start a pg_sleep of secs and waits until all
// of them run.
func startSleeps(t *testing.T, f *fakePG, secs string, clients ...*fakeClient) {
	t.Helper()
	for _, c := range clients {
		c.send(&pgproto3.Query{String: "SELECT pg_sleep(" + secs + ")"})
	}
	deadline := time.Now().Add(5 * time.Second)
	for sleepingConns(f) < len(clients) {
		if time.Now().After(deadline) {
			t.Fatal("the sleeps never all started")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitOpen waits until n connections are open to f.
func waitOpen(t *testing.T, f *fakePG, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for openConns(f) < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d connections open to %s, want %d", openConns(f), f.name, n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// Past maxCancelForwards at once, cancels are dropped rather than queued.
func TestCancel_BoundedForwards(t *testing.T) {
	defer func(n int, d time.Duration) { maxCancelForwards, cancelForwardTimeout = n, d }(maxCancelForwards, cancelForwardTimeout)
	maxCancelForwards, cancelForwardTimeout = 1, time.Second

	fc := startFakeModeProxy(t, config.ModeSession, 2)
	a, b := fc.connect(t), fc.connect(t)
	startSleeps(t, fc.primary, "2", a, b)
	fc.primary.hangCancels.Store(true)
	first := make(chan error, 1)
	go func() {
		conn, err := net.Dial("tcp", fc.addr)
		if err != nil {
			first <- err
			return
		}
		first <- tryCancel(conn, a.pid, a.key)
	}()
	waitOpen(t, fc.primary, 3) // two sessions and a's hung cancel
	sendCancel(t, fc.addr, b.pid, b.key)
	if got := dropped(t, fc.metrics, metrics.DropOverloaded); got != 1 {
		t.Fatalf("overloaded drops = %v, want 1", got)
	}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	a.untilReady()
	b.untilReady()
}

// A client hammering cancels at an idle session sends nothing to the
// backend: Postgres would throw every one of them away, and each would cost
// it a process.
func TestCancel_IdleSessionForwardsNothing(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeSession, 1)
	a := fc.connect(t)
	for range 200 {
		sendCancel(t, fc.addr, a.pid, a.key)
	}
	if n := len(fc.primary.cancelsSeen()); n != 0 {
		t.Fatalf("200 cancels for an idle session reached the backend %d times", n)
	}
	if got := dropped(t, fc.metrics, metrics.DropIdle); got != 200 {
		t.Fatalf("idle drops = %v, want 200", got)
	}
	// And a query between cancels makes the next one count again.
	cancelSleep(t, fc, a, "SELECT pg_sleep(10)", fc.primary)
}

// One session's cancels take at most one forward at a time, so a slow
// backend can't let one client use up every forward and starve the others.
func TestCancel_OneSessionCantStarveOthers(t *testing.T) {
	defer func(d time.Duration) { cancelForwardTimeout = d }(cancelForwardTimeout)
	cancelForwardTimeout = time.Second

	fc := startFakeModeProxy(t, config.ModeSession, 2)
	a, b := fc.connect(t), fc.connect(t)
	startSleeps(t, fc.primary, "3", a, b)
	fc.primary.hangCancels.Store(true)

	var wg sync.WaitGroup
	for range maxCancelForwards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if conn, err := net.Dial("tcp", fc.addr); err == nil {
				_ = tryCancel(conn, a.pid, a.key)
			}
		}()
	}
	waitOpen(t, fc.primary, 3) // two sessions and a's one forward
	time.Sleep(50 * time.Millisecond)
	if n := openConns(fc.primary); n != 3 {
		t.Fatalf("%d connections open to the backend, want the two sessions and one forward", n)
	}
	sendCancel(t, fc.addr, b.pid, b.key)
	wg.Wait()
	if got := dropped(t, fc.metrics, metrics.DropOverloaded); got != 0 {
		t.Fatalf("b's cancel was dropped as overloaded")
	}
	if got := dropped(t, fc.metrics, metrics.DropInFlight); got != float64(maxCancelForwards-1) {
		t.Fatalf("already_in_flight drops = %v, want %d", got, maxCancelForwards-1)
	}
	if got := metricValue(t, fc.metrics, "pgpilot_cancel_forward_errors_total"); got != 2 {
		t.Fatalf("forward errors = %v, want a's one and b's one", got)
	}
	a.untilReady()
	b.untilReady()
}

// openConns counts the connections open to f.
func openConns(f *fakePG) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.conns)
}

// A cancelled statement in the middle of a pipelined batch: the server
// skips the rest to Sync, so a named statement the batch would have parsed
// after it doesn't exist, and one parsed before it does. pgpilot's view of
// the session's statements has to match.
func TestCancel_MidBatchKeepsStatementsConsistent(t *testing.T) {
	cases := map[string]func(t *testing.T) (*fakeCluster, []*fakePG){
		"routing": func(t *testing.T) (*fakeCluster, []*fakePG) {
			fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond, withStatementLimit(8))
			return fc, []*fakePG{fc.primary, fc.r1, fc.r2}
		},
		"transaction": func(t *testing.T) (*fakeCluster, []*fakePG) {
			fc := startFakeModeProxy(t, config.ModeTransaction, 2, withStatementLimit(8))
			return fc, []*fakePG{fc.primary}
		},
	}
	for name, start := range cases {
		t.Run(name, func(t *testing.T) {
			fc, fakes := start(t)
			c := fc.connect(t)
			c.send(
				&pgproto3.Parse{Name: "s1", Query: "SELECT 1"}, &pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{},
				&pgproto3.Parse{Query: "SELECT slow_read(10)"}, &pgproto3.Bind{}, &pgproto3.Execute{},
				&pgproto3.Parse{Name: "s2", Query: "SELECT 2"}, &pgproto3.Bind{PreparedStatement: "s2"}, &pgproto3.Execute{},
				&pgproto3.Sync{},
			)
			sleeping(t, fakes...)
			sendCancel(t, fc.addr, c.pid, c.key)
			r := c.untilReady()
			if r.err == nil || r.err.Code != "57014" || len(r.rows) != 1 || r.rows[0][1] != "SELECT 1" {
				t.Fatalf("batch reply: rows %v, error %+v; want s1's row then 57014", r.rows, r.err)
			}
			var types []string
			for _, m := range r.msgs {
				types = append(types, fmt.Sprintf("%T", m))
			}
			want := "*pgproto3.ParseComplete *pgproto3.BindComplete *pgproto3.DataRow *pgproto3.CommandComplete " +
				"*pgproto3.ParseComplete *pgproto3.BindComplete *pgproto3.ErrorResponse"
			if got := strings.Join(types, " "); got != want {
				t.Fatalf("batch reply:\n got %s\nwant %s", got, want)
			}

			// s1 was parsed before the cancel, so it works.
			c.send(&pgproto3.Bind{PreparedStatement: "s1"}, &pgproto3.Execute{}, &pgproto3.Sync{})
			if r := c.untilReady(); r.err != nil || len(r.rows) != 1 || r.rows[0][1] != "SELECT 1" {
				t.Fatalf("s1 after the cancel: rows %v, error %+v", r.rows, r.err)
			}
			// s2's Parse was skipped, so it doesn't exist, as with Postgres.
			c.send(&pgproto3.Bind{PreparedStatement: "s2"}, &pgproto3.Execute{}, &pgproto3.Sync{})
			if r := c.untilReady(); r.err == nil || r.err.Code != "26000" {
				t.Fatalf("s2 after the cancel: error %+v, want 26000", r.err)
			}
			// And it can be parsed now without a clash.
			c.send(&pgproto3.Parse{Name: "s2", Query: "SELECT 2"}, &pgproto3.Bind{PreparedStatement: "s2"}, &pgproto3.Execute{}, &pgproto3.Sync{})
			if r := c.untilReady(); r.err != nil || len(r.rows) != 1 || r.rows[0][1] != "SELECT 2" {
				t.Fatalf("parsing s2 again: rows %v, error %+v", r.rows, r.err)
			}
			if r := c.exec("SELECT 3"); r.err != nil {
				t.Fatalf("unnamed batch after the cancel: %s", r.err.Message)
			}
		})
	}
}

// A backend that takes only TLS gets the cancel over TLS, with the same
// backend_tls settings the session used.
func TestCancel_ReachesATLSBackendOverTLS(t *testing.T) {
	addr, be := startBackendTLSProxy(t, config.ModeSession)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pid, key := startupKeyed(t, conn)
	// The fake answers pg_sleep after a pause, so there's a query to cancel.
	if _, err := conn.Write(wire(t, &pgproto3.Query{String: "SELECT pg_sleep(1)"})); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for len(be.Queries()) == 0 || be.Queries()[len(be.Queries())-1] != "SELECT pg_sleep(1)" {
		if time.Now().After(deadline) {
			t.Fatal("the backend never got the query")
		}
		time.Sleep(2 * time.Millisecond)
	}
	sendCancel(t, addr, pid, key)
	got := be.Cancels()
	if len(got) != 1 || got[0] != (pgtest.Cancel{TLS: true, PID: pgtest.PID, Key: pgtest.SecretKey}) {
		t.Fatalf("backend got %+v, want one cancel over TLS with its own key", got)
	}
}

// startupKeyed runs startup and auth on conn and returns the BackendKeyData.
func startupKeyed(t *testing.T, conn net.Conn) (pid, key uint32) {
	t.Helper()
	startup, _ := (&pgproto3.StartupMessage{
		ProtocolVersion: protocolVersion3,
		Parameters:      map[string]string{"user": fakeUser, "database": fakeUser},
	}).Encode(nil)
	if _, err := conn.Write(startup); err != nil {
		t.Fatal(err)
	}
	fe := pgproto3.NewFrontend(conn, conn)
	if err := scramHandshakeOn(fe, fakePassword); err != nil {
		t.Fatal(err)
	}
	for {
		msg, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		switch m := msg.(type) {
		case *pgproto3.BackendKeyData:
			pid, key = m.ProcessID, m.SecretKey
		case *pgproto3.ReadyForQuery:
			return pid, key
		}
	}
}

// Under tls.mode require a session must run TLS, but its cancel may come in
// cleartext (pgx, libpq before 17) or over TLS, and both work.
func TestCancel_ClientTLSAndCleartextUnderRequire(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeSession)
	for _, overTLS := range []bool{false, true} {
		t.Run(fmt.Sprintf("tls=%v", overTLS), func(t *testing.T) {
			tc, err := sslHandshake(t, p.addr, f.clientConfig())
			if err != nil {
				t.Fatal(err)
			}
			pid, key := startupKeyed(t, tc)
			if _, err := tc.Write(wire(t, &pgproto3.Query{String: "SELECT pg_sleep(10)"})); err != nil {
				t.Fatal(err)
			}
			_, conn := sleeping(t, p.primary)
			before := len(p.primary.cancelsSeen())

			var cc net.Conn
			if overTLS {
				cc, err = sslHandshake(t, p.addr, f.clientConfig())
			} else {
				cc, err = net.Dial("tcp", p.addr)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := tryCancel(cc, pid, key); err != nil {
				t.Fatal(err)
			}
			got := p.primary.cancelsSeen()[before:]
			if len(got) != 1 || got[0].conn != conn || !got[0].hit {
				t.Fatalf("backend got %+v, want the cancel for %s", got, conn)
			}
			fe := pgproto3.NewFrontend(tc, tc)
			for {
				msg, err := fe.Receive()
				if err != nil {
					t.Fatal(err)
				}
				if e, ok := msg.(*pgproto3.ErrorResponse); ok && e.Code != "57014" {
					t.Fatalf("got %s %s, want 57014", e.Code, e.Message)
				}
				if _, ok := msg.(*pgproto3.ReadyForQuery); ok {
					break
				}
			}
			_ = tc.Close()
		})
	}
	if !strings.Contains(p.logs.String(), `msg="cancel request forwarded"`) {
		t.Errorf("no forward logged:\n%s", p.logs.String())
	}
}

// A cancel connection isn't a session: it doesn't log one or count in the
// session metrics. The cancel metrics count it.
func TestCancel_ConnectionsAreNotSessions(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	conn := dialProxy(t, p.addr)
	pid, key := startupKeyed(t, conn)
	for range 3 {
		sendCancel(t, p.addr, pid, key)
	}
	if got := metricValue(t, p.metrics, "pgpilot_sessions_opened_total"); got != 1 {
		t.Errorf("sessions_opened_total = %v, want 1", got)
	}
	if got := metricValue(t, p.metrics, "pgpilot_sessions_active"); got != 1 {
		t.Errorf("sessions_active = %v, want 1", got)
	}
	if got := metricValue(t, p.metrics, "pgpilot_cancel_requests_total"); got != 3 {
		t.Errorf("cancel_requests_total = %v, want 3", got)
	}
	logs := p.logs.String()
	if n := strings.Count(logs, `msg="session opened"`); n != 1 {
		t.Errorf("%d sessions logged as opened, want 1:\n%s", n, logs)
	}
	if strings.Contains(logs, `msg="session closed"`) || strings.Contains(logs, "connection closed") {
		t.Errorf("a cancel connection was logged as closing:\n%s", logs)
	}
}
