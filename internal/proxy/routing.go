package proxy

import (
	"context"
	"sync"
	"time"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/detect"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/protocol"
)

// routeState is one session's routing state, carried from request to request.
type routeState struct {
	user, database string

	// held is the backend the session is on right now, nil between
	// transactions. heldAddr is its address.
	held     *backend.Conn
	heldAddr string

	// wroteThisTx is set once a write runs on the primary in the current
	// transaction, so its commit advances the fence.
	wroteThisTx bool
	// fence is the WAL position a read must not land behind.
	fence uint64
}

// release returns the held backend to its pool between transactions. A
// connection released here never ran a session-state statement (those pin), so
// it needs no reset.
func (st *routeState) release(s *session) {
	s.manager.ReleaseAt(st.user, st.database, st.heldAddr, st.held)
	st.held = nil
}

// discard closes the held backend after a failure.
func (st *routeState) discard(s *session) {
	s.manager.DiscardAt(st.user, st.database, st.heldAddr, st.held)
	st.held = nil
}

// work is one routed request: a simple query, for now.
type work struct {
	payload []byte         // bytes to send the backend
	class   classify.Class // where it may run
	sql     string         // what the routing policy fingerprints
	// breaks is set when the request leaves session state behind, so the
	// session pins to its backend once it's done.
	breaks bool
	// writes is set when the request runs a write, so its commit advances the
	// fence.
	writes bool
}

// serveRouting relays in routing mode: each simple query outside a transaction
// is classified and sent to the primary (writes) or an eligible replica (reads),
// while an explicit transaction is pinned to one backend. After a write commits
// on the primary, the session's LSN fence advances, and a subsequent read only
// goes to a replica that has replayed at or past that fence. A query that leaves
// session state (a session GUC, a temp table, a prepared statement, LISTEN) or
// the extended query protocol pins the session to its backend for the rest of
// its life.
func (s *session) serveRouting(ctx context.Context, user, database string) error {
	st := &routeState{user: user, database: database}

	watchDone := make(chan struct{})
	var watcher sync.WaitGroup
	watcher.Add(1)
	go func() {
		defer watcher.Done()
		select {
		case <-ctx.Done():
			_ = s.client.Close()
		case <-watchDone:
		}
	}()
	defer func() {
		close(watchDone)
		watcher.Wait()
		if st.held != nil {
			st.discard(s)
		}
	}()

	for {
		msgType, full, err := readMessage(s.in)
		if err != nil {
			return nil
		}
		if msgType == protocol.MsgTerminate {
			return nil
		}

		if msgType != protocol.MsgQuery {
			return s.pinExtended(ctx, st, full)
		}

		sql := queryString(full)
		class := classify.Classify(sql)
		breaks := false
		if class == classify.Write {
			_, breaks = detect.BreaksTxPooling(sql)
		}
		w := work{payload: full, class: class, sql: sql, breaks: breaks, writes: class == classify.Write}
		if done, err := s.dispatch(ctx, st, w); done {
			return err
		}
	}
}

// pinExtended pins the session to the primary, or to the backend an open
// transaction already holds, and hands off to the continuous relay for the
// rest of its life.
func (s *session) pinExtended(ctx context.Context, st *routeState, pending []byte) error {
	if st.held == nil {
		conn, err := s.manager.AcquireAt(ctx, st.user, st.database, s.cfg.Primary)
		if err != nil {
			return s.reject("53300", "could not acquire a backend connection")
		}
		st.held, st.heldAddr = conn, s.cfg.Primary
	}
	s.metrics.RoutingDecision(metrics.TargetPrimary, metrics.ReasonExtended)
	if _, err := st.held.NetConn().Write(pending); err != nil {
		st.discard(s)
		return nil
	}
	clean := s.relayPooled(ctx, st.held)
	s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
	st.held = nil
	return nil
}

// dispatch sends one request to its backend and relays the reply. A request
// that starts a transaction picks its backend: a read fails over across
// eligible replicas and then the primary, so a backend that dies before it
// answers never reaches the client as an error, and a write goes to the
// primary. Inside a transaction it goes to the backend already held. Once the
// reply is relayed it pins the session if the request left state behind,
// keeps the backend for an open transaction, or advances the fence after a
// committed write and releases the backend.
//
// done reports that the session is over: it pinned and has finished relaying,
// or a backend failed. err is set only when the client was rejected.
func (s *session) dispatch(ctx context.Context, st *routeState, w work) (done bool, err error) {
	primary := s.cfg.Primary

	// A read that the policy places on a replica owes exactly one Release,
	// paired with this Choose, so its in-flight count and latency estimate
	// stay accurate. routedAddr is empty for writes, in-transaction requests,
	// and reads that fall back to the primary (no Choose happened).
	var routedAddr, routedFP string
	newlyHeld := false
	sent := false
	if st.held == nil {
		newlyHeld = true
		if w.class == classify.Read {
			fp := ""
			if s.policy.NeedsFingerprint() {
				fp = classify.Fingerprint(w.sql)
			}
			var ok bool
			st.held, st.heldAddr, routedAddr, routedFP, ok = s.dispatchRead(ctx, st.user, st.database, w.payload, st.fence, fp)
			if !ok {
				return true, s.reject("53300", "could not acquire a backend connection")
			}
			sent = true // dispatchRead already wrote the request
		} else {
			conn, err := s.manager.AcquireAt(ctx, st.user, st.database, primary)
			if err != nil {
				return true, s.reject("53300", "could not acquire a backend connection")
			}
			st.held, st.heldAddr = conn, primary
		}
	}
	if w.writes && st.heldAddr == primary {
		st.wroteThisTx = true
	}
	s.recordDecision(newlyHeld, w.class, st.heldAddr, primary, routedAddr != "")

	start := time.Now()
	if !sent {
		if _, err := st.held.NetConn().Write(w.payload); err != nil {
			st.discard(s)
			return true, nil
		}
	}
	status, err := relayResponse(s.client, st.held.NetConn())
	elapsed := time.Since(start)
	if routedAddr != "" {
		// The read has run to ReadyForQuery; release it whatever the outcome.
		s.policy.Release(routedAddr, routedFP, elapsed)
	}
	s.metrics.ObserveQueryLatency(targetLabel(st.heldAddr, primary), elapsed.Seconds())
	if err != nil {
		st.discard(s)
		return true, nil
	}
	return s.settle(ctx, st, status, w.breaks), nil
}

// settle decides what happens to the held backend once a request's reply has
// been relayed, and reports whether the session is over (because it pinned).
func (s *session) settle(ctx context.Context, st *routeState, status protocol.TxStatus, breaks bool) (done bool) {
	if breaks {
		s.log.Debug("pinning session to its backend", "backend", st.heldAddr)
		clean := s.relayPooled(ctx, st.held)
		s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
		st.held = nil
		return true
	}
	if status != protocol.StatusIdle {
		return false // still in a transaction: keep the backend pinned
	}
	if st.heldAddr == s.cfg.Primary && st.wroteThisTx {
		if lsn, err := s.primaryLSN(ctx, st.held); err == nil && lsn > st.fence {
			st.fence = lsn
			s.log.Debug("advanced write fence", "lsn", lsn)
		}
	}
	st.wroteThisTx = false
	st.release(s)
	return false
}
