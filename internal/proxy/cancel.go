package proxy

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/metrics"
)

// cancelForwardTimeout bounds one forwarded CancelRequest, from the dial to
// the backend closing the connection. It's a variable so tests can shrink it.
var cancelForwardTimeout = 5 * time.Second

// maxCancelForwards bounds how many cancels pgpilot forwards at once, so a
// flood of them can't use up file descriptors. Cancels past it are dropped.
// It's a variable so tests can shrink it; New reads it.
var maxCancelForwards = 64

// cancelRequestLength is the length of a protocol 3.0 CancelRequest: length,
// code, pid and a 4-byte secret. pgpilot only speaks 3.0, so it only ever
// hands out 4-byte secrets, and a longer request can't match one.
const cancelRequestLength = 16

// cancelTarget is where a CancelRequest for a session's query has to go: the
// backend's address and the pid and secret key it gave pgpilot.
type cancelTarget struct {
	addr     string
	pid, key uint32
}

// cancelSlot records the backend a session holds, so a CancelRequest can
// find it. The session calls hold when it takes a backend and letGo before
// it gives one back to the pool. The cancel path calls begin and end around
// each forward. One mutex covers both sides, and letGo waits for forwards
// that are under way, so a cancel can't reach a connection once another
// session has it.
type cancelSlot struct {
	mu   sync.Mutex
	idle sync.Cond // signalled when inflight drops to zero

	held   bool
	target cancelTarget
	// gen counts holds, so a forward that finishes late only marks the
	// connection it was aimed at.
	gen uint64
	// inflight counts forwards that have begun and not ended.
	inflight int
	// pending is set when a forward to the current connection went out and
	// the backend never confirmed it, so it might still land.
	pending bool
}

func newCancelSlot() *cancelSlot {
	c := &cancelSlot{}
	c.idle.L = &c.mu
	return c
}

// hold records conn, at addr, as the backend the session's queries run on.
func (c *cancelSlot) hold(addr string, conn *backend.Conn) {
	if c == nil {
		return
	}
	pid, key := conn.CancelKey()
	c.mu.Lock()
	c.held, c.target, c.pending = true, cancelTarget{addr: addr, pid: pid, key: key}, false
	c.gen++
	c.mu.Unlock()
}

// letGo forgets the held backend before it goes back to the pool, and waits
// for forwards still under way to finish. Each one is bounded by
// cancelForwardTimeout, and in the usual case there are none. It reports
// whether the connection is safe to hand to another session: false when a
// forward to it timed out, since that cancel could still land on someone
// else's query. Called again before the next hold, it gives the same answer.
func (c *cancelSlot) letGo() (reusable bool) {
	if c == nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = false
	for c.inflight > 0 {
		c.idle.Wait()
	}
	return !c.pending
}

// forget forgets the held backend without waiting, for a connection that's
// being closed: a cancel that reaches a closed backend does nothing.
func (c *cancelSlot) forget() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.held = false
	c.mu.Unlock()
}

// begin starts a forward: it returns the held backend and the hold it
// belongs to, or false when nothing is held.
func (c *cancelSlot) begin() (cancelTarget, uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.held {
		return cancelTarget{}, 0, false
	}
	c.inflight++
	return c.target, c.gen, true
}

// end finishes a forward begun for hold gen. pending says the backend never
// confirmed it.
func (c *cancelSlot) end(gen uint64, pending bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inflight--
	if pending && gen == c.gen {
		c.pending = true
	}
	if c.inflight == 0 {
		c.idle.Broadcast()
	}
}

// cancelKeys maps the pid pgpilot gives each client in BackendKeyData to
// that session's secret and cancel slot. The pids are made up, and unique
// among live sessions; they have nothing to do with backend pids.
type cancelKeys struct {
	mu    sync.Mutex
	byPID map[uint32]cancelEntry
}

type cancelEntry struct {
	secret uint32
	slot   *cancelSlot
}

// errNoFreePID means random pids kept colliding, which with 2^31 of them
// means something is badly wrong.
var errNoFreePID = errors.New("proxy: couldn't find a free cancel pid")

// add registers slot under a new random pid and secret and returns them.
// The pid is positive and fits in an int32, like a real one, since some
// clients keep it signed.
func (k *cancelKeys) add(slot *cancelSlot) (pid, secret uint32, err error) {
	var b [8]byte
	for range 100 {
		if _, err := rand.Read(b[:]); err != nil {
			return 0, 0, err
		}
		pid = binary.BigEndian.Uint32(b[0:4]) & 0x7fffffff
		secret = binary.BigEndian.Uint32(b[4:8])
		if pid == 0 {
			continue
		}
		k.mu.Lock()
		if k.byPID == nil {
			k.byPID = map[uint32]cancelEntry{}
		}
		if _, taken := k.byPID[pid]; !taken {
			k.byPID[pid] = cancelEntry{secret: secret, slot: slot}
			k.mu.Unlock()
			return pid, secret, nil
		}
		k.mu.Unlock()
	}
	return 0, 0, errNoFreePID
}

// remove drops pid once its session is over.
func (k *cancelKeys) remove(pid uint32) {
	k.mu.Lock()
	delete(k.byPID, pid)
	k.mu.Unlock()
}

// find returns the slot registered under pid if secret matches, or nil. The
// secret is compared in constant time, against a dummy when pid is unknown,
// so the time taken says nothing about the secret.
func (k *cancelKeys) find(pid, secret uint32) *cancelSlot {
	k.mu.Lock()
	e, ok := k.byPID[pid]
	k.mu.Unlock()
	var want, got [4]byte
	binary.BigEndian.PutUint32(want[:], e.secret)
	binary.BigEndian.PutUint32(got[:], secret)
	match := subtle.ConstantTimeCompare(want[:], got[:]) == 1
	if !ok || !match {
		return nil
	}
	return e.slot
}

// canceler handles CancelRequests: it checks the key and forwards the
// request to the backend the session holds.
type canceler struct {
	keys    cancelKeys
	dialer  *backend.Dialer
	metrics *metrics.Metrics
	// slots bounds concurrent forwards.
	slots chan struct{}
}

func newCanceler(dialer *backend.Dialer, m *metrics.Metrics) *canceler {
	return &canceler{dialer: dialer, metrics: m, slots: make(chan struct{}, maxCancelForwards)}
}

// handle acts on one CancelRequest packet. Like Postgres, it never answers:
// the caller closes the connection when it returns. It returns once the
// backend has acted on the request, or after cancelForwardTimeout, so a
// client that waits for the close (libpq and pgx do) knows the cancel was
// sent before it sends anything else.
func (c *canceler) handle(ctx context.Context, pkt startupPacket, log *slog.Logger) {
	c.metrics.CancelReceived()
	if len(pkt.raw) != cancelRequestLength {
		// A longer secret, from protocol 3.2. pgpilot never hands those out.
		c.drop(log, metrics.DropUnknownKey)
		return
	}
	pid := binary.BigEndian.Uint32(pkt.raw[8:12])
	slot := c.keys.find(pid, binary.BigEndian.Uint32(pkt.raw[12:16]))
	if slot == nil {
		c.drop(log, metrics.DropUnknownKey)
		return
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		c.drop(log, metrics.DropOverloaded)
		return
	}
	target, gen, ok := slot.begin()
	if !ok {
		c.drop(log, metrics.DropNotHeld)
		return
	}
	fctx, cancel := context.WithTimeout(ctx, cancelForwardTimeout)
	defer cancel()
	pending, err := c.dialer.Cancel(fctx, target.addr, target.pid, target.key)
	slot.end(gen, pending)
	if err != nil {
		c.metrics.CancelForwardFailed()
		log.Warn("cancel request not forwarded", "backend", target.addr, "error", err)
		return
	}
	c.metrics.CancelForwarded()
	log.Debug("cancel request forwarded", "backend", target.addr)
}

func (c *canceler) drop(log *slog.Logger, reason string) {
	c.metrics.CancelDropped(reason)
	log.Debug("cancel request dropped", "reason", reason)
}
