package proxy

import (
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/protocol"
)

// A replay parses the statement's SQL as it is now. If a table changed since
// the client prepared it, the replayed statement can return a different row
// shape from the one the client described, and a driver that cached that
// description (pgjdbc with binary transfer, say) would read the new rows
// wrong. Postgres itself sends 0A000 "cached plan must not change result
// type" in that case. So when the client has described the statement, its
// replay asks the server to describe it too, and the request waits there,
// at a gate, until the reply says whether the shapes match. Comparing after
// the fact won't do: by the time the reply arrived, a write in the same
// request would have run.

// segment is part of a request: bytes to write, and then, if gate is set,
// whatever the gate decides once its checks are answered.
type segment struct {
	data []byte
	gate *gate
}

type gateResult int

const (
	gateOK      gateResult = iota // every shape matched: carry on
	gateStale                     // one didn't: refuse the rest of the unit
	gateSkipped                   // the server skipped the checks after an error
	gateAborted                   // the relay ended; nothing more will come
)

// gate holds a request until the shape checks before it are answered.
type gate struct {
	result chan gateResult // receives exactly one result
	once   sync.Once

	mu      sync.Mutex
	pending int
	sealed  bool // no more checks are coming
	stale   bool
	skipped bool
}

func newGate() *gate { return &gate{result: make(chan gateResult, 1)} }

// expect adds a check the gate waits for.
func (g *gate) expect() {
	g.mu.Lock()
	g.pending++
	g.mu.Unlock()
}

// refuse makes the gate refuse whatever its checks say: something known
// before it was sent doesn't match.
func (g *gate) refuse() {
	g.mu.Lock()
	g.stale = true
	g.mu.Unlock()
}

// report answers one check.
func (g *gate) report(r gateResult) {
	g.mu.Lock()
	switch r {
	case gateStale:
		g.stale = true
	case gateSkipped:
		g.skipped = true
	}
	g.pending--
	g.mu.Unlock()
	g.settle()
}

// seal says the gate's checks are all in. It's placed in the request then.
func (g *gate) seal() {
	g.mu.Lock()
	g.sealed = true
	g.mu.Unlock()
	g.settle()
}

func (g *gate) settle() {
	g.mu.Lock()
	done := g.sealed && g.pending <= 0
	res := gateOK
	switch {
	case g.skipped:
		res = gateSkipped // the server is skipping, so nothing gets refused
	case g.stale:
		res = gateStale
	}
	g.mu.Unlock()
	if done {
		g.resolve(res)
	}
}

func (g *gate) resolve(r gateResult) {
	g.once.Do(func() { g.result <- r })
}

// What goes out at a gate. Either way it's one message the tracker records
// as the gate's: a Close of a name that doesn't exist, which completes and
// is dropped, or a Parse that fails, whose error the client sees as the 0A000
// Postgres would have sent. A real error, so an open transaction aborts just
// as it would have.
var (
	gatePass   = encode(nil, &pgproto3.Close{ObjectType: 'S', Name: noneName})
	gateRefuse = encode(nil, &pgproto3.Parse{Name: noneName, Query: "pgpilot refuses a statement whose result type changed"})
	// File and Routine are where Postgres raises it. pgjdbc goes by the
	// routine to tell this 0A000 apart: it re-prepares and retries the
	// query, so the application never sees it.
	staleError = &pgproto3.ErrorResponse{
		Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: "0A000",
		Message: "cached plan must not change result type",
		File:    "plancache.c", Routine: "RevalidateCachedQuery",
	}
)

// gateSent is the tracker's record of what goes out at a gate.
func gateSent() *sent {
	return &sent{typ: protocol.MsgClose, injected: true, errorAs: staleError}
}

var errGateAborted = errors.New("proxy: backend relay ended while a request waited on it")

// writeSegments writes a request, waiting at each gate for its checks.
func writeSegments(w io.Writer, segs []segment) error {
	for _, s := range segs {
		if len(s.data) > 0 {
			if _, err := w.Write(s.data); err != nil {
				return err
			}
		}
		if s.gate == nil {
			continue
		}
		out := gatePass
		switch <-s.gate.result {
		case gateStale:
			out = gateRefuse
		case gateAborted:
			return errGateAborted
		}
		if _, err := w.Write(out); err != nil {
			return err
		}
	}
	return nil
}

// afterHead returns segs without the head of its first segment, which
// dispatchRead already wrote.
func afterHead(segs []segment) []segment {
	if len(segs) == 0 {
		return nil
	}
	out := slices.Clone(segs)
	out[0].data = out[0].data[len(head(out[0].data)):]
	return out
}

// sameShape reports whether a statement returns what the client saw.
func sameShape(want, got []uint32) bool { return slices.Equal(want, got) }

// segs is a request being built: finished segments, and the bytes of the
// one still open.
type segs struct {
	done []segment
	cur  []byte
}

func (s *segs) write(b []byte) { s.cur = append(s.cur, b...) }

// gate ends the open segment at g.
func (s *segs) gate(g *gate) {
	s.done = append(s.done, segment{data: s.cur, gate: g})
	s.cur = nil
}

// add appends o's segments.
func (s *segs) add(o *segs) {
	for _, sg := range o.done {
		s.write(sg.data)
		s.gate(sg.gate)
	}
	s.write(o.cur)
	o.done, o.cur = nil, nil
}

func (s *segs) empty() bool { return len(s.done) == 0 && len(s.cur) == 0 }

// take returns everything and empties s.
func (s *segs) take() []segment {
	out := s.done
	if len(s.cur) > 0 {
		out = append(out, segment{data: s.cur})
	}
	s.done, s.cur = nil, nil
	return out
}

// shapeOf holds the result column types a client last saw described for a
// statement, so a replay can make sure it still returns them.
type shapeOf struct{ p atomic.Pointer[[]uint32] }

func (s *shapeOf) get() []uint32 {
	if p := s.p.Load(); p != nil {
		return *p
	}
	return nil
}

// set records types, or forgets the shape if they couldn't be read.
func (s *shapeOf) set(types []uint32) {
	if types == nil {
		s.p.Store(nil)
		return
	}
	s.p.Store(&types)
}
