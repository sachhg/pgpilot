package proxy

import (
	"context"
	"time"

	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/protocol"
)

// streamBatch handles a batch that hit Flush before Sync. The client wants
// output now and may not send the rest of the batch until it gets it, so
// routing can't wait for the whole batch. It sends the batch to the backend the
// session holds, or else to the primary, since nothing says the rest of the
// batch will be a read. A second goroutine relays the backend's output while
// the client's messages are forwarded as they come, until the Sync that ends
// the batch has gone through and its ReadyForQuery has come back.
//
// Some things end the stream early and pin the session to the backend, with
// the continuous relay taking over: the backend going into COPY, and a simple
// Query or FunctionCall before the Sync. Those get a ReadyForQuery of their
// own, which this stream doesn't wait for.
func (s *session) streamBatch(ctx context.Context, st *routeState, b *batch) (done bool, err error) {
	primary := s.cfg.Primary
	class := st.classifyBatch(b).class

	newlyHeld := st.held == nil
	if newlyHeld {
		conn, err := s.manager.AcquireAt(ctx, st.user, st.database, primary)
		if err != nil {
			return true, s.reject("53300", "could not acquire a backend connection")
		}
		st.held, st.heldAddr = conn, primary
	}
	if !st.txPooling {
		s.recordFlushDecision(newlyHeld, class, st.heldAddr)
	}

	// Messages are rewritten as they're forwarded, so statements the backend
	// lacks are replayed right before the message that needs them.
	rw := s.newRewriter(st, st.held, false)
	rw.classify = b.classifier()
	eachMessage(b.raw, rw.msg)
	payload := rw.finish(newlyHeld)
	rw.commit()

	conn := st.held.NetConn()
	start := time.Now()

	// On shutdown, a deadline frees whichever direction is stuck on the
	// backend. It's stopped before the backend can go back to the pool, and a
	// backend it fired on is discarded.
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })

	type result struct {
		info replyInfo
		err  error
	}
	replied := make(chan result, 1)
	copying := make(chan struct{}) // closed when the backend goes into COPY
	beDone := make(chan struct{})  // closed when the relay after COPY returns
	go func() {
		// Nothing is answered once the relay is over: let go of any gate.
		defer rw.tr.abort()
		info, err := relayResponses(s.client, conn, rw.tr, false)
		if info.copyIn {
			close(copying)
			defer close(beDone)
			defer s.unblock(conn)
			_, _ = relayResponses(s.client, conn, rw.tr, true)
			return
		}
		if err != nil {
			// Unblock the main goroutine whether it's reading the client or
			// writing to a backend that no one reads any more.
			_ = conn.SetDeadline(time.Now())
			_ = s.client.Close()
		}
		replied <- result{info, err}
	}()

	// abandon stops the backend relay and drops the backend after the client
	// went away or a write to the backend failed.
	abandon := func() (bool, error) {
		stop()
		_ = conn.SetDeadline(time.Now())
		select {
		case <-replied:
		case <-beDone:
		}
		st.discard(s)
		return true, nil
	}

	// The relay is already running, so this write can't deadlock against a
	// backend that is waiting for its output to be read.
	if err := writeSegments(conn, payload); err != nil {
		return abandon()
	}

	pinNow := ""
	for synced := false; !synced && pinNow == ""; {
		hdr, err := s.in.Peek(1)
		if err != nil {
			return abandon()
		}
		if hdr[0] == protocol.MsgTerminate {
			// Close the batch so the backend comes back to ReadyForQuery, and
			// treat it as the clean exit it is.
			if _, err := s.in.Discard(5); err != nil {
				return abandon()
			}
			st.terminated = true
			rw.msg(protocol.MsgSync, []byte{protocol.MsgSync, 0, 0, 0, 4})
			if err := writeSegments(conn, rw.take()); err != nil {
				return abandon()
			}
			break
		}
		msgType, full, err := rw.forward(conn, s.in)
		if err != nil {
			return abandon()
		}
		if full == nil {
			// Too big to inspect: it went straight through. Pin afterwards.
			b.unroutable = "message too large to inspect"
		} else {
			b.add(msgType, full)
		}
		switch msgType {
		case protocol.MsgQuery, protocol.MsgFunctionCall:
			pinNow = "simple query or function call before Sync"
		default:
			synced = msgType == protocol.MsgSync
		}
	}

	select {
	case <-copying:
		// relayClient watches ctx from here, and discards the backend if the
		// deadline already fired.
		stop()
		return s.pinStream(ctx, st, rw, beDone, "COPY")
	case r := <-replied:
		if !stop() {
			st.discard(s)
			return true, nil
		}
		if !st.txPooling {
			s.metrics.ObserveQueryLatency(targetLabel(st.heldAddr, primary), time.Since(start).Seconds())
		}
		if r.err != nil {
			st.discard(s)
			return true, nil
		}
		if st.terminated {
			return true, nil // serveRoutes resets or discards the backend
		}
		if pinNow != "" {
			// That was the Query's or FunctionCall's ReadyForQuery. The batch is
			// still open on the backend, so stay on it for good.
			s.log.Debug("pinning session to its backend", "reason", pinNow, "backend", st.heldAddr)
			s.pin(ctx, st, rw, nil)
			return true, nil
		}
		// Classify everything the batch turned out to hold. Anything routing
		// can't follow now lives on this backend, so the session pins to it.
		info := st.classifyBatch(b)
		class, breaks := info.class, info.breaks
		st.dirty = st.dirty || info.opaque
		st.ctxChanged = st.ctxChanged || info.setsCtx
		if b.unroutable != "" {
			s.log.Debug("pinning session to its backend", "reason", b.unroutable, "backend", st.heldAddr)
			breaks = true
		}
		if class == classify.Write && b.executes && st.heldAddr == primary {
			st.wroteThisTx = true
		}
		return s.settle(ctx, st, r.info.status, breaks, rw), nil
	}
}

// pinStream hands a stream whose backend relay has gone continuous over to the
// continuous client relay, pinning the session to the backend for good.
func (s *session) pinStream(ctx context.Context, st *routeState, rw *rewriter, beDone <-chan struct{}, reason string) (bool, error) {
	s.log.Debug("pinning session to its backend", "reason", reason, "backend", st.heldAddr)
	rw.shared = false
	clean := s.relayRewritten(ctx, st.held, rw, nil, beDone)
	st.stmts.left(st.held)
	s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
	st.drop()
	return true, nil
}

// recordFlushDecision records where a Flush batch went. A read that started a
// transaction is the case worth counting: it could have gone to a replica.
func (s *session) recordFlushDecision(newlyHeld bool, class classify.Class, heldAddr string) {
	var target, reason string
	switch {
	case !newlyHeld:
		target, reason = targetLabel(heldAddr, s.cfg.Primary), metrics.ReasonPinned
	case class == classify.Write:
		target, reason = metrics.TargetPrimary, metrics.ReasonWrite
	default:
		target, reason = metrics.TargetPrimary, metrics.ReasonFlush
	}
	s.metrics.RoutingDecision(target, reason)
	s.log.Debug("routing", "target", target, "reason", reason, "backend", heldAddr)
}
