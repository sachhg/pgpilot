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
	"github.com/sachhg/pgpilot/internal/protocol"
)

// cancelForwardTimeout bounds one forwarded CancelRequest, from the dial to
// the backend closing the connection. It's a variable so tests can shrink it.
var cancelForwardTimeout = 5 * time.Second

// maxCancelForwards bounds how many cancels pgpilot forwards at once, so a
// flood of them can't use up file descriptors. Cancels past it are dropped.
// Each session has at most one forward under way, so one session can't take
// them all.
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
// each forward. One mutex covers both sides, and letGo waits for a forward
// that's under way, so a cancel can't reach a connection once another
// session has it.
//
// The slot also tracks whether the held backend has anything to cancel. A
// backend sitting at ReadyForQuery with nothing sent since would throw a
// cancel away, so pgpilot doesn't send one.
type cancelSlot struct {
	mu   sync.Mutex
	done sync.Cond // signalled when inflight drops to zero

	held   bool
	target cancelTarget
	// gen counts holds, so a forward that finishes late only marks the
	// connection it was aimed at.
	gen uint64
	// inflight counts forwards that have begun and not ended: at most one
	// per session, though a late one for a closed connection can overlap.
	inflight int
	// unsure is set when a forward to the current connection went out and
	// the backend never confirmed it, so it might still land.
	unsure bool

	// outstanding counts Query, Sync and FunctionCall messages sent to the
	// held backend that its ReadyForQuery hasn't answered yet. dirty is set
	// when anything else went out after the last of those, like a batch
	// that ends in Flush. The backend is idle only with both clear.
	outstanding int
	dirty       bool
}

func newCancelSlot() *cancelSlot {
	c := &cancelSlot{}
	c.done.L = &c.mu
	return c
}

// hold records conn, at addr, as the backend the session's queries run on.
// A connection is idle at ReadyForQuery when it's handed out.
func (c *cancelSlot) hold(addr string, conn *backend.Conn) {
	if c == nil {
		return
	}
	pid, key := conn.CancelKey()
	c.mu.Lock()
	c.held, c.target, c.unsure = true, cancelTarget{addr: addr, pid: pid, key: key}, false
	c.outstanding, c.dirty = 0, false
	c.gen++
	c.mu.Unlock()
}

// busy marks the held backend as having work, before pgpilot writes a
// request to it. It stays busy until idle or the next hold.
func (c *cancelSlot) busy() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.dirty = true
	c.mu.Unlock()
}

// idle marks the held backend as back at ReadyForQuery with everything
// pgpilot sent it answered.
func (c *cancelSlot) idle() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.outstanding, c.dirty = 0, false
	c.mu.Unlock()
}

// sent counts one client message of type typ going to the held backend,
// for a relay that passes messages through as they come. Call it before
// the write, so the reply can't be counted first.
func (c *cancelSlot) sent(typ byte) {
	if c == nil {
		return
	}
	c.mu.Lock()
	switch typ {
	case protocol.MsgQuery, protocol.MsgSync, protocol.MsgFunctionCall:
		c.outstanding++
		c.dirty = false
	default:
		c.dirty = true
	}
	c.mu.Unlock()
}

// ready counts one ReadyForQuery from the held backend. A Sync the server
// ignored (during COPY) is never answered, which leaves the count high:
// that only means cancels keep going through.
func (c *cancelSlot) ready() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.outstanding > 0 {
		c.outstanding--
	}
	c.mu.Unlock()
}

// letGo forgets the held backend before it goes back to the pool, and waits
// for a forward still under way to finish. That's bounded by
// cancelForwardTimeout, and in the usual case there's none. It reports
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
		c.done.Wait()
	}
	return !c.unsure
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
// belongs to. When there's nothing to forward it returns the reason
// instead: nothing held, the backend idle, or a forward from this session
// already under way (which will stop the query if anything does).
func (c *cancelSlot) begin() (target cancelTarget, gen uint64, dropped string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case !c.held:
		return cancelTarget{}, 0, metrics.DropNotHeld
	case c.inflight > 0:
		return cancelTarget{}, 0, metrics.DropInFlight
	case c.outstanding == 0 && !c.dirty:
		return cancelTarget{}, 0, metrics.DropIdle
	}
	c.inflight++
	return c.target, c.gen, ""
}

// end finishes a forward begun for hold gen. unsure says the request may
// have gone out and the backend never confirmed it.
func (c *cancelSlot) end(gen uint64, unsure bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inflight--
	if unsure && gen == c.gen {
		c.unsure = true
	}
	if c.inflight == 0 {
		c.done.Broadcast()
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
	target, gen, reason := slot.begin()
	if reason != "" {
		c.drop(log, reason)
		return
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		slot.end(gen, false)
		c.drop(log, metrics.DropOverloaded)
		return
	}
	fctx, cancel := context.WithTimeout(ctx, cancelForwardTimeout)
	defer cancel()
	unsure, err := c.dialer.Cancel(fctx, target.addr, target.pid, target.key)
	slot.end(gen, unsure)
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
