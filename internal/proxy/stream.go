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
// batch will be a read. Then it forwards the client's messages as they come
// while a second goroutine relays the backend's output, until the Sync that
// ends the batch has gone through and its ReadyForQuery has come back.
//
// If the backend goes into COPY partway through, the session pins to it and
// relays continuously, like the fallback does.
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
	if _, err := conn.Write(w.payload); err != nil {
		st.discard(s)
		return true, nil
	}

	type result struct {
		status protocol.TxStatus
		err    error
	}
	replied := make(chan result, 1)
	copying := make(chan struct{}) // closed when the backend goes into COPY
	beDone := make(chan struct{})  // closed when the relay after COPY returns
	go func() {
		status, copyIn, err := relayResponses(s.client, conn, 1, w.swallowParse)
		if copyIn {
			close(copying)
			defer close(beDone)
			_ = protocol.Relay(s.client, conn, s.trackBackend)
			_ = s.client.Close()
			return
		}
		if err != nil {
			_ = s.client.Close() // unblock the client read below
		}
		replied <- result{status, err}
	}()

	// abandon stops the backend relay and drops the backend after the client
	// went away or a write to the backend failed.
	abandon := func() (bool, error) {
		_ = conn.SetReadDeadline(time.Now())
		select {
		case <-replied:
		case <-beDone:
		}
		st.discard(s)
		return true, nil
	}

	for synced := false; !synced; {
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
		if err != nil || msgType == protocol.MsgTerminate {
			return abandon()
		}
		b.add(msgType, full)
		if _, err := conn.Write(full); err != nil {
			return abandon()
		}
		synced = msgType == protocol.MsgSync
	}

	select {
	case <-copying:
		s.log.Debug("pinning session to its backend", "reason", "COPY", "backend", st.heldAddr)
		clean := s.relayClient(ctx, conn, beDone)
		s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
		st.drop()
		return true, nil
	case r := <-replied:
		if !st.txPooling {
			s.metrics.ObserveQueryLatency(targetLabel(st.heldAddr, primary), time.Since(start).Seconds())
		}
		if r.err != nil {
			st.discard(s)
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
		if s.settle(ctx, st, r.status, breaks) {
			return true, nil
		}
		st.noteUnnamed(b)
		return false, nil
	}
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
