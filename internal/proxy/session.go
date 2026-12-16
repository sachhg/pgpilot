package proxy

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/detect"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/protocol"
	"github.com/sachhg/pgpilot/internal/registry"
	"github.com/sachhg/pgpilot/internal/router"
	"github.com/sachhg/pgpilot/internal/scram"
)

const (
	// sslNotSupported is the single byte a server sends to refuse an SSLRequest
	// or GSSENCRequest, telling the client to continue in cleartext.
	sslNotSupported = 'N'
	scramMechanism  = "SCRAM-SHA-256"
	resetTimeout    = 5 * time.Second
)

// session authenticates one client, acquires a pooled backend for its
// (user, database), and relays protocol messages between them, returning the
// backend to the pool when the client disconnects cleanly.
type session struct {
	client   net.Conn
	cfg      *config.Config
	manager  *backend.Manager
	registry *registry.Registry
	policy   router.Policy
	metrics  *metrics.Metrics
	log      *slog.Logger
	tracker  *protocol.TxTracker

	// in buffers everything read from the client after startup. Routing peeks
	// at it to find extended-protocol batches the client has already
	// pipelined, so every post-startup read has to go through it, or buffered
	// bytes get lost.
	in *bufio.Reader
}

// clientReadBuffer sizes the client read buffer. It bounds how much of a
// pipeline routing can see ahead of the batch it is handling.
const clientReadBuffer = 16 << 10

// serve runs the session to completion.
func (s *session) serve(ctx context.Context) error {
	defer func() { _ = s.client.Close() }()

	pkt, err := s.negotiateStartup()
	if err != nil {
		return fmt.Errorf("startup negotiation: %w", err)
	}
	if pkt.isCancelRequest() {
		// Cancel requests cannot yet be mapped to a pooled backend; ignore.
		s.log.Debug("ignoring unsupported cancel request")
		return nil
	}

	params, err := parseStartupParams(pkt)
	if err != nil {
		return s.reject("08P01", "invalid startup packet")
	}
	user := params["user"]
	if user == "" {
		return s.reject("08P01", "startup packet has no user")
	}
	database := params["database"]
	if database == "" {
		database = user
	}

	u, ok := s.cfg.User(user)
	if !ok {
		return s.reject("28P01", fmt.Sprintf("password authentication failed for user %q", user))
	}

	clientBackend := pgproto3.NewBackend(s.client, s.client)
	if err := s.authenticateClient(clientBackend, u.Password); err != nil {
		return err
	}

	be, err := s.manager.Acquire(ctx, user, database)
	if err != nil {
		return s.reject("53300", "could not acquire a backend connection")
	}
	if err := s.completeStartup(clientBackend, be); err != nil {
		s.manager.Discard(user, database, be)
		return fmt.Errorf("complete startup: %w", err)
	}
	s.in = bufio.NewReaderSize(s.client, clientReadBuffer)

	if s.routing() {
		// Routing mode: return the startup connection to the pool and route each
		// query to the primary or an eligible replica.
		s.manager.Release(user, database, be)
		return s.serveRouting(ctx, user, database)
	}
	if s.cfg.Pool.Mode == config.ModeTransaction {
		return s.serveTransaction(ctx, user, database, be)
	}

	// Session mode: hold the backend for the whole session.
	clean := false
	defer func() { s.finishBackend(user, database, be, clean) }()
	clean = s.relayPooled(ctx, be)
	return nil
}

// serveTransaction relays in transaction-pooling mode: a backend is acquired for
// a transaction and returned to the pool once the transaction ends, so idle
// clients do not hold backends. A session that uses a feature transaction
// pooling cannot share safely — a prepared statement, temp table, LISTEN, or
// session GUC, or the extended query protocol — is pinned to its backend for the
// rest of its life.
func (s *session) serveTransaction(ctx context.Context, user, database string, initial *backend.Conn) error {
	held := initial
	pinned := false
	clean := false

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
		if held != nil {
			s.finishBackend(user, database, held, clean)
		}
	}()

	for {
		msgType, full, err := readMessage(s.in)
		if err != nil {
			return nil // client closed, shutdown, or read error ends the session
		}
		if msgType == protocol.MsgTerminate {
			clean = true
			return nil
		}

		if held == nil {
			held, err = s.manager.Acquire(ctx, user, database)
			if err != nil {
				return s.reject("53300", "could not acquire a backend connection")
			}
		}

		if msgType != protocol.MsgQuery {
			// The extended query protocol spans several messages before a
			// response; rather than track that state machine, pin the session by
			// handing off to the continuous relay for the rest of its life.
			if _, err := held.NetConn().Write(full); err != nil {
				s.manager.Discard(user, database, held)
				held = nil
				return nil
			}
			ok := s.relayPooled(ctx, held)
			s.finishBackend(user, database, held, ok)
			held = nil
			return nil
		}

		if !pinned {
			if feat, breaks := detect.BreaksTxPooling(queryString(full)); breaks {
				pinned = true
				s.log.Debug("pinning session to its backend", "feature", string(feat))
			}
		}

		if _, err := held.NetConn().Write(full); err != nil {
			s.manager.Discard(user, database, held)
			held = nil
			return nil
		}
		status, err := relayResponse(s.client, held.NetConn())
		if err != nil {
			s.manager.Discard(user, database, held)
			held = nil
			return nil
		}
		if status == protocol.StatusIdle && !pinned {
			s.releaseBetweenTransactions(user, database, held)
			held = nil
		}
	}
}

// authenticateClient runs the server side of the SCRAM-SHA-256 exchange against
// the client, sending AuthenticationOk on success. On failure it sends a FATAL
// ErrorResponse and returns an error.
func (s *session) authenticateClient(be *pgproto3.Backend, password string) error {
	be.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{scramMechanism}})
	if err := be.Flush(); err != nil {
		return fmt.Errorf("send AuthenticationSASL: %w", err)
	}

	srv, err := scram.NewServer(password)
	if err != nil {
		return err
	}

	if err := be.SetAuthType(pgproto3.AuthTypeSASL); err != nil {
		return err
	}
	msg, err := be.Receive()
	if err != nil {
		return fmt.Errorf("receive SASL initial response: %w", err)
	}
	initial, ok := msg.(*pgproto3.SASLInitialResponse)
	if !ok {
		return fmt.Errorf("expected SASLInitialResponse, got %T", msg)
	}
	if initial.AuthMechanism != scramMechanism {
		return s.reject("28P01", "unsupported SASL mechanism")
	}
	serverFirst, err := srv.HandleClientFirst(string(initial.Data))
	if err != nil {
		return s.reject("28P01", "SCRAM negotiation failed")
	}
	be.Send(&pgproto3.AuthenticationSASLContinue{Data: []byte(serverFirst)})
	if err := be.Flush(); err != nil {
		return err
	}

	if err := be.SetAuthType(pgproto3.AuthTypeSASLContinue); err != nil {
		return err
	}
	msg, err = be.Receive()
	if err != nil {
		return fmt.Errorf("receive SASL response: %w", err)
	}
	resp, ok := msg.(*pgproto3.SASLResponse)
	if !ok {
		return fmt.Errorf("expected SASLResponse, got %T", msg)
	}
	serverFinal, err := srv.HandleClientFinal(string(resp.Data))
	if err != nil {
		return s.reject("28P01", "password authentication failed")
	}
	be.Send(&pgproto3.AuthenticationSASLFinal{Data: []byte(serverFinal)})
	be.Send(&pgproto3.AuthenticationOk{})
	if err := be.Flush(); err != nil {
		return err
	}
	return nil
}

// completeStartup finishes the client's startup after authentication: it replays
// the backend's parameters, sends a synthesized BackendKeyData, and reports the
// session ready.
func (s *session) completeStartup(be *pgproto3.Backend, conn *backend.Conn) error {
	for name, value := range conn.Params() {
		be.Send(&pgproto3.ParameterStatus{Name: name, Value: value})
	}
	pid, key, err := randomKeyData()
	if err != nil {
		return err
	}
	be.Send(&pgproto3.BackendKeyData{ProcessID: pid, SecretKey: key})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: byte(protocol.StatusIdle)})
	return be.Flush()
}

// relayPooled relays messages between the client and the backend until the
// client disconnects, and reports whether the backend is clean enough to reuse.
// The client's Terminate is intercepted, not forwarded, so the backend survives
// for the next client.
func (s *session) relayPooled(ctx context.Context, be *backend.Conn) (clean bool) {
	backendConn := be.NetConn()

	// On server shutdown, close the client and interrupt the backend read so
	// both relay directions unwind; on normal completion the watcher does
	// nothing.
	watchDone := make(chan struct{})
	var watcher sync.WaitGroup
	watcher.Add(1)
	go func() {
		defer watcher.Done()
		select {
		case <-ctx.Done():
			_ = s.client.Close()
			_ = backendConn.SetReadDeadline(time.Now())
		case <-watchDone:
		}
	}()
	defer func() {
		close(watchDone)
		watcher.Wait()
	}()

	// beDone only signals that the backend relay has returned. Its error is not
	// needed: if the backend ends on its own the connection is unusable whatever
	// the cause, and otherwise we ended it ourselves with a read deadline.
	beDone := make(chan struct{})
	go func() {
		defer close(beDone)
		_ = protocol.Relay(s.client, backendConn, s.trackBackend)
		_ = s.client.Close() // unblock the frontend relay if the backend ends first
	}()

	terminated, feErr := relayFrontend(backendConn, s.in)

	select {
	case <-beDone:
		// The backend relay ended on its own (backend closed, errored, or we are
		// shutting down): the connection is not reusable.
		return false
	default:
		_ = backendConn.SetReadDeadline(time.Now()) // interrupt the idle backend read
		<-beDone
		_ = backendConn.SetReadDeadline(time.Time{})
	}

	return terminated && feErr == nil && ctx.Err() == nil
}

// finishBackend returns the backend to its pool when the session ended cleanly,
// resetting its state first; a reset failure or an unclean end discards it.
func (s *session) finishBackend(user, database string, be *backend.Conn, clean bool) {
	if !clean {
		s.manager.Discard(user, database, be)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), resetTimeout)
	defer cancel()
	if err := be.Reset(ctx); err != nil {
		s.log.Debug("discarding backend that failed to reset", "error", err)
		s.manager.Discard(user, database, be)
		return
	}
	s.manager.Release(user, database, be)
}

// releaseBetweenTransactions returns an idle backend to its pool between
// transactions in transaction mode, clearing session state with DISCARD ALL so
// the next client sees a clean connection.
func (s *session) releaseBetweenTransactions(user, database string, be *backend.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), resetTimeout)
	defer cancel()
	if err := be.DiscardAll(ctx); err != nil {
		s.log.Debug("discarding backend that failed to reset", "error", err)
		s.manager.Discard(user, database, be)
		return
	}
	s.manager.Release(user, database, be)
}

// routing reports whether pgpilot routes reads to replicas. It does so when
// replicas are configured and the health registry is available.
func (s *session) routing() bool {
	return s.registry != nil && len(s.cfg.Replicas) > 0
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
	primary := s.cfg.Primary
	var held *backend.Conn
	heldAddr := ""
	wroteThisTx := false
	var fence uint64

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
		if held != nil {
			s.manager.DiscardAt(user, database, heldAddr, held)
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
			// The extended query protocol spans several messages before a
			// response; pin to the primary and hand off to the continuous relay.
			if held == nil {
				held, err = s.manager.AcquireAt(ctx, user, database, primary)
				if err != nil {
					return s.reject("53300", "could not acquire a backend connection")
				}
				heldAddr = primary
			}
			s.metrics.RoutingDecision(metrics.TargetPrimary, metrics.ReasonExtended)
			if _, err := held.NetConn().Write(full); err != nil {
				s.manager.DiscardAt(user, database, heldAddr, held)
				held = nil
				return nil
			}
			clean := s.relayPooled(ctx, held)
			s.finishBackendAt(user, database, heldAddr, held, clean)
			held = nil
			return nil
		}

		sql := queryString(full)
		class := classify.Classify(sql)
		breaks := false
		if class == classify.Write {
			_, breaks = detect.BreaksTxPooling(sql)
		}

		// A read that the policy places on a replica owes exactly one Release,
		// paired with this Choose, so its in-flight count and latency estimate
		// stay accurate. routedAddr is empty for writes, in-transaction reads,
		// and reads that fall back to the primary (no Choose happened).
		var (
			routedAddr string
			routedFP   string
		)

		// Choose and reach the target backend when starting a new transaction. A
		// fresh read fails over across eligible replicas and then the primary, so
		// a backend that dies before it answers never reaches the client as an
		// error; a write has no healthy alternative and simply acquires the
		// primary.
		newlyHeld := false
		wroteToBackend := false
		if held == nil {
			newlyHeld = true
			if class == classify.Read {
				fp := ""
				if s.policy.NeedsFingerprint() {
					fp = classify.Fingerprint(sql)
				}
				var ok bool
				held, heldAddr, routedAddr, routedFP, ok = s.dispatchRead(ctx, user, database, full, fence, fp)
				if !ok {
					return s.reject("53300", "could not acquire a backend connection")
				}
				wroteToBackend = true // dispatchRead already sent the query
			} else {
				held, err = s.manager.AcquireAt(ctx, user, database, primary)
				if err != nil {
					return s.reject("53300", "could not acquire a backend connection")
				}
				heldAddr = primary
			}
		}
		if class == classify.Write && heldAddr == primary {
			wroteThisTx = true
		}
		s.recordDecision(newlyHeld, class, heldAddr, primary, routedAddr != "")

		qStart := time.Now()
		if !wroteToBackend {
			if _, err := held.NetConn().Write(full); err != nil {
				s.manager.DiscardAt(user, database, heldAddr, held)
				held = nil
				return nil
			}
		}
		status, err := relayResponse(s.client, held.NetConn())
		elapsed := time.Since(qStart)
		if routedAddr != "" {
			// The read has run to ReadyForQuery; release it whatever the outcome.
			s.policy.Release(routedAddr, routedFP, elapsed)
		}
		s.metrics.ObserveQueryLatency(targetLabel(heldAddr, primary), elapsed.Seconds())
		if err != nil {
			s.manager.DiscardAt(user, database, heldAddr, held)
			held = nil
			return nil
		}

		if breaks {
			s.log.Debug("pinning session to its backend", "backend", heldAddr)
			clean := s.relayPooled(ctx, held)
			s.finishBackendAt(user, database, heldAddr, held, clean)
			held = nil
			return nil
		}
		if status != protocol.StatusIdle {
			continue // still in a transaction: keep the backend pinned
		}
		if heldAddr == primary && wroteThisTx {
			if lsn, lerr := s.primaryLSN(ctx, held); lerr == nil && lsn > fence {
				fence = lsn
				s.log.Debug("advanced write fence", "lsn", lsn)
			}
		}
		wroteThisTx = false
		// A released connection here never ran a session-state statement (those
		// pin above), so it is clean and needs no reset.
		s.manager.ReleaseAt(user, database, heldAddr, held)
		held = nil
	}
}

// targetLabel maps a backend address to its metrics target label.
func targetLabel(addr, primary string) string {
	if addr == primary {
		return metrics.TargetPrimary
	}
	return metrics.TargetReplica
}

// recordDecision records one routing decision per statement, as a metric and a
// debug log carrying the session id. A statement served by an already-held
// backend is "pinned" (an open transaction or a session-state statement); a
// fresh read on a replica is a "read"; a fresh read forced to the primary for
// lack of an eligible replica is a fence fallback; a fresh write is a "write".
func (s *session) recordDecision(newlyHeld bool, class classify.Class, heldAddr, primary string, routedToReplica bool) {
	var target, reason string
	switch {
	case !newlyHeld:
		target, reason = targetLabel(heldAddr, primary), metrics.ReasonPinned
	case class == classify.Read && routedToReplica:
		target, reason = metrics.TargetReplica, metrics.ReasonRead
	case class == classify.Read:
		s.metrics.FenceFallback()
		s.log.Debug("routing", "target", metrics.TargetPrimary, "reason", metrics.ReasonFenceFallback, "backend", heldAddr)
		return
	default:
		target, reason = metrics.TargetPrimary, metrics.ReasonWrite
	}
	s.metrics.RoutingDecision(target, reason)
	s.log.Debug("routing", "target", target, "reason", reason, "backend", heldAddr)
}

// selectReadTarget picks a backend to serve a read from a health snapshot under
// the current fence and fencing mode, skipping any address in exclude (backends
// already tried and failed this statement). It lets the routing policy choose
// among the eligible replicas; routed reports whether the policy was consulted
// (true) or the read fell back to the primary because no eligible replica
// remained (false), so the caller knows whether it owes the policy a Release.
// Taking the snapshot as an argument keeps it pure and unit-testable.
func (s *session) selectReadTarget(snapshot []registry.Status, fence uint64, fingerprint string, exclude map[string]bool) (addr string, routed bool) {
	var candidates []router.Candidate
	for _, st := range snapshot {
		if st.Role == registry.RoleReplica && st.Healthy && !exclude[st.Addr] && s.replicaEligible(st, fence) {
			candidates = append(candidates, router.Candidate{
				Addr:       st.Addr,
				LagBytes:   st.LagBytes,
				LagSeconds: st.LagSeconds,
			})
		}
	}
	if len(candidates) == 0 {
		return s.cfg.Primary, false
	}
	return s.policy.Choose(candidates, fingerprint), true
}

// dispatchRead acquires a backend for a fresh read and writes the query to it,
// failing over across eligible replicas and then the primary when a backend
// cannot be acquired or the write fails before any response has reached the
// client. Because nothing has been streamed to the client yet, such a retry is
// invisible to it. On success it returns the held connection, the address it
// landed on, and the policy selection (routedAddr/routedFP) the caller must
// Release after relaying; the query has already been written. ok is false only
// when every candidate — every eligible replica and the primary — failed, in
// which case the caller rejects. A failure once the relay has begun is not
// retried here (the client already holds bytes) and drops the session as before.
func (s *session) dispatchRead(ctx context.Context, user, database string, full []byte, fence uint64, fingerprint string) (held *backend.Conn, heldAddr, routedAddr, routedFP string, ok bool) {
	exclude := map[string]bool{}
	for {
		target, routed := s.selectReadTarget(s.registry.Snapshot(), fence, fingerprint, exclude)
		conn, err := s.manager.AcquireAt(ctx, user, database, target)
		if err == nil {
			_, werr := conn.NetConn().Write(full)
			if werr == nil {
				if routed {
					return conn, target, target, fingerprint, true
				}
				return conn, target, "", "", true
			}
			// The pooled connection was alive but the backend is gone; the query
			// never reached it, so discard and try another backend.
			s.manager.DiscardAt(user, database, target, conn)
			err = werr
		}
		if !routed {
			// The primary is the last resort; with it unreachable there is no
			// healthy alternative left, so the read legitimately fails.
			return nil, "", "", "", false
		}
		// A replica failed: release the policy slot its selection took and fail
		// over to the next eligible backend.
		s.policy.Release(target, fingerprint, 0)
		s.metrics.ReadFailover()
		s.log.Warn("read failover", "from", target, "error", err)
		exclude[target] = true
	}
}

func (s *session) replicaEligible(st registry.Status, fence uint64) bool {
	switch s.cfg.Fencing.Mode {
	case config.FenceRelaxed:
		return true
	case config.FenceBounded:
		return st.LagSeconds*1000 <= float64(s.cfg.Fencing.BoundedMs)
	default: // strict
		return st.LSN >= fence
	}
}

// primaryLSN reads the primary's current WAL position to advance the fence.
func (s *session) primaryLSN(ctx context.Context, conn *backend.Conn) (uint64, error) {
	cctx, cancel := context.WithTimeout(ctx, resetTimeout)
	defer cancel()
	row, err := conn.QueryRow(cctx, "SELECT pg_current_wal_lsn()")
	if err != nil {
		return 0, err
	}
	if len(row) < 1 {
		return 0, fmt.Errorf("proxy: empty pg_current_wal_lsn result")
	}
	return registry.ParseLSN(row[0])
}

// finishBackendAt returns a connection to a specific backend's pool when the
// session ended cleanly, resetting it first; otherwise it discards it.
func (s *session) finishBackendAt(user, database, addr string, be *backend.Conn, clean bool) {
	if !clean {
		s.manager.DiscardAt(user, database, addr, be)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), resetTimeout)
	defer cancel()
	if err := be.Reset(ctx); err != nil {
		s.manager.DiscardAt(user, database, addr, be)
		return
	}
	s.manager.ReleaseAt(user, database, addr, be)
}

// trackBackend updates the session's transaction status from ReadyForQuery.
func (s *session) trackBackend(msgType byte, body []byte) error {
	if msgType == protocol.MsgReadyForQuery {
		if st, ok := protocol.ParseReadyForQuery(body); ok && s.tracker.Update(st) {
			s.log.Debug("transaction status", "status", st.String())
		}
	}
	return nil
}

// negotiateStartup answers any SSLRequest/GSSENCRequest with a refusal until the
// client sends a real startup (or cancel) packet, which it returns.
func (s *session) negotiateStartup() (startupPacket, error) {
	for {
		pkt, err := readStartupPacket(s.client)
		if err != nil {
			return startupPacket{}, err
		}
		if pkt.isSSLRequest() || pkt.isGSSEncRequest() {
			if _, err := s.client.Write([]byte{sslNotSupported}); err != nil {
				return startupPacket{}, fmt.Errorf("write ssl refusal: %w", err)
			}
			continue
		}
		return pkt, nil
	}
}

// reject sends a FATAL ErrorResponse to the client and returns an error.
func (s *session) reject(code, message string) error {
	e := &pgproto3.ErrorResponse{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: code, Message: message}
	if buf, err := e.Encode(nil); err == nil {
		_, _ = s.client.Write(buf)
	}
	return fmt.Errorf("proxy: rejected client: %s %s", code, message)
}

// relayFrontend forwards frontend messages from src to dst until the client
// sends Terminate (which is not forwarded, so the backend can be reused) or the
// connection ends. It reports whether the client terminated cleanly.
func relayFrontend(dst io.Writer, src io.Reader) (terminated bool, err error) {
	var header [5]byte
	for {
		if _, err := io.ReadFull(src, header[:]); err != nil {
			if errors.Is(err, io.EOF) || isClosedConnErr(err) || errors.Is(err, os.ErrDeadlineExceeded) {
				return false, nil
			}
			return false, err
		}
		if header[0] == protocol.MsgTerminate {
			return true, nil
		}
		length := binary.BigEndian.Uint32(header[1:5])
		if length < 4 {
			return false, fmt.Errorf("proxy: frontend message length %d below minimum", length)
		}
		if _, err := dst.Write(header[:]); err != nil {
			return false, err
		}
		if _, err := io.CopyN(dst, src, int64(length-4)); err != nil {
			return false, err
		}
	}
}

// maxBufferedMessage bounds a frontend message that transaction mode buffers
// whole (a query or the first extended-protocol message); larger traffic flows
// through the streaming relay instead.
const maxBufferedMessage = 64 << 20

// readMessage reads one whole length-prefixed message and returns its type byte
// and full bytes (header included), for forwarding.
func readMessage(r io.Reader) (msgType byte, full []byte, err error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	length := binary.BigEndian.Uint32(header[1:5])
	if length < 4 {
		return 0, nil, fmt.Errorf("proxy: message length %d below minimum", length)
	}
	bodyLen := length - 4
	if bodyLen > maxBufferedMessage {
		return 0, nil, fmt.Errorf("proxy: message body %d exceeds the buffered limit", bodyLen)
	}
	full = make([]byte, 5+bodyLen)
	copy(full, header[:])
	if _, err := io.ReadFull(r, full[5:]); err != nil {
		return 0, nil, err
	}
	return header[0], full, nil
}

// relayResponse forwards backend messages from src to dst up to and including the
// next ReadyForQuery, whose transaction-status byte it returns. Large message
// bodies are streamed rather than buffered.
func relayResponse(dst io.Writer, src io.Reader) (protocol.TxStatus, error) {
	for {
		status, copyIn, err := relayResponses(dst, src, 1, false)
		if err != nil || !copyIn {
			return status, err
		}
	}
}

// relayResponses forwards backend messages from src to dst until it has passed
// on `replies` ReadyForQuery messages, and returns the last one's transaction
// status. Large bodies are streamed, not buffered.
//
// With swallowParse it drops the first ParseComplete, if that's the first reply
// to arrive: it answers a Parse pgpilot replayed, which the client never sent.
//
// It stops early, with copyIn set, right after relaying a CopyInResponse or
// CopyBothResponse. The backend is then waiting on client data, and only a
// continuous relay can carry that.
func relayResponses(dst io.Writer, src io.Reader, replies int, swallowParse bool) (status protocol.TxStatus, copyIn bool, err error) {
	var header [5]byte
	for {
		if _, err := io.ReadFull(src, header[:]); err != nil {
			return 0, false, err
		}
		length := binary.BigEndian.Uint32(header[1:5])
		if length < 4 {
			return 0, false, fmt.Errorf("proxy: backend message length %d below minimum", length)
		}
		bodyLen := int64(length - 4)
		msgType := header[0]

		if swallowParse && !isAsyncMessage(msgType) {
			swallowParse = false
			if msgType == protocol.MsgParseComplete {
				if _, err := io.CopyN(io.Discard, src, bodyLen); err != nil {
					return 0, false, err
				}
				continue
			}
		}

		if _, err := dst.Write(header[:]); err != nil {
			return 0, false, err
		}
		if msgType == protocol.MsgReadyForQuery {
			if bodyLen < 1 {
				return 0, false, fmt.Errorf("proxy: empty ReadyForQuery")
			}
			var st [1]byte
			if _, err := io.ReadFull(src, st[:]); err != nil {
				return 0, false, err
			}
			if _, err := dst.Write(st[:]); err != nil {
				return 0, false, err
			}
			if bodyLen > 1 {
				if _, err := io.CopyN(dst, src, bodyLen-1); err != nil {
					return 0, false, err
				}
			}
			status = protocol.TxStatus(st[0])
			if replies--; replies <= 0 {
				return status, false, nil
			}
			continue
		}
		if _, err := io.CopyN(dst, src, bodyLen); err != nil {
			return 0, false, err
		}
		if msgType == protocol.MsgCopyInResponse || msgType == protocol.MsgCopyBothResponse {
			return status, true, nil
		}
	}
}

// isAsyncMessage reports whether a backend message type can show up at any
// point, unprompted: a notice, a parameter change, or a notification.
func isAsyncMessage(msgType byte) bool {
	switch msgType {
	case 'N', 'S', 'A': // NoticeResponse, ParameterStatus, NotificationResponse
		return true
	}
	return false
}

// queryString extracts the SQL text from a simple Query message (type + length +
// NUL-terminated string).
func queryString(full []byte) string {
	if len(full) < 6 {
		return ""
	}
	return string(full[5 : len(full)-1])
}

// parseStartupParams decodes the StartupMessage parameters (user, database, ...).
func parseStartupParams(pkt startupPacket) (map[string]string, error) {
	var sm pgproto3.StartupMessage
	if err := sm.Decode(pkt.raw[4:]); err != nil {
		return nil, err
	}
	return sm.Parameters, nil
}

// randomKeyData generates a synthesized BackendKeyData for the client. pgpilot
// does not yet support cancellation, so these values are not mapped to a backend.
func randomKeyData() (pid, key uint32, err error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, 0, err
	}
	return binary.BigEndian.Uint32(b[0:4]), binary.BigEndian.Uint32(b[4:8]), nil
}

// isClosedConnErr reports whether err is the "use of closed network connection"
// error produced when a connection is closed during shutdown.
func isClosedConnErr(err error) bool {
	return errors.Is(err, net.ErrClosed)
}
