package proxy

import (
	"context"
	"io"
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
	w := s.batchWork(st, b)

	newlyHeld := st.held == nil
	if newlyHeld {
		conn, err := s.manager.AcquireAt(ctx, st.user, st.database, primary)
		if err != nil {
			return true, s.reject("53300", "could not acquire a backend connection")
		}
		st.held, st.heldAddr = conn, primary
	}
	if !st.txPooling {
		s.recordFlushDecision(newlyHeld, w.class, st.heldAddr)
	}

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
		info, err := relayResponses(s.client, conn, 1, w.swallowParse)
		if info.copyIn {
			close(copying)
			defer close(beDone)
			_ = protocol.Relay(s.client, conn, s.trackBackend)
			_ = s.client.Close()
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
	if _, err := conn.Write(w.payload); err != nil {
		return abandon()
	}

	pinNow := ""
	for synced := false; !synced && pinNow == ""; {
		n, err := nextBodyLen(s.in)
		if err != nil {
			return abandon()
		}
		if n > maxBufferedMessage {
			// Too big to inspect: pass it straight through and pin afterwards.
			b.unroutable = "message too large to inspect"
			if _, err := io.CopyN(conn, s.in, int64(5+n)); err != nil {
				return abandon()
			}
			continue
		}
		msgType, full, err := readMessage(s.in)
		if err != nil {
			return abandon()
		}
		if msgType == protocol.MsgTerminate {
			// Close the batch so the backend comes back to ReadyForQuery, and
			// treat it as the clean exit it is.
			full = []byte{protocol.MsgSync, 0, 0, 0, 4}
			st.terminated = true
		}
		b.add(msgType, full)
		if _, err := conn.Write(full); err != nil {
			return abandon()
		}
		switch msgType {
		case protocol.MsgQuery, protocol.MsgFunctionCall:
			pinNow = "simple query or function call before Sync"
		case protocol.MsgTerminate:
			synced = true
		default:
			synced = msgType == protocol.MsgSync
		}
	}

	select {
	case <-copying:
		// relayClient watches ctx from here, and discards the backend if the
		// deadline already fired.
		stop()
		return s.pinStream(ctx, st, beDone, "COPY")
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
			clean := s.relayPooled(ctx, st.held, nil, false)
			s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
			st.drop()
			return true, nil
		}
		// Classify everything the batch turned out to hold. A named statement
		// or anything else routing can't follow now lives on this backend, so
		// the session pins to it.
		class, breaks := st.classifyBatch(b)
		if b.unroutable != "" {
			s.log.Debug("pinning session to its backend", "reason", b.unroutable, "backend", st.heldAddr)
			breaks = true
		}
		if class == classify.Write && b.executes && st.heldAddr == primary {
			st.wroteThisTx = true
		}
		if s.settle(ctx, st, r.info.status, breaks) {
			return true, nil
		}
		st.noteUnnamed(b, r.info)
		return false, nil
	}
}

// pinStream hands a stream whose backend relay has gone continuous over to the
// continuous client relay, pinning the session to the backend for good.
func (s *session) pinStream(ctx context.Context, st *routeState, beDone <-chan struct{}, reason string) (bool, error) {
	s.log.Debug("pinning session to its backend", "reason", reason, "backend", st.heldAddr)
	clean := s.relayClient(ctx, st.held.NetConn(), beDone, nil)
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
