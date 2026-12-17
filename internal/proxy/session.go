package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/config"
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
	// client starts out as the TCP connection and becomes the TLS connection
	// once a handshake succeeds.
	client   net.Conn
	cfg      *config.Config
	manager  *backend.Manager
	registry *registry.Registry
	policy   router.Policy
	metrics  *metrics.Metrics
	log      *slog.Logger
	tracker  *protocol.TxTracker

	// tlsConfig is nil when TLS is off, and then every SSLRequest gets N.
	tlsConfig *tls.Config
	// tlsMode is config.TLSDisable, TLSAllow or TLSRequire.
	tlsMode string
	// encrypted reports whether client is running TLS.
	encrypted bool
	// authTimeout bounds everything up to AuthenticationOk. Zero means no
	// limit.
	authTimeout time.Duration

	// cancels checks CancelRequests and forwards them. cancel records the
	// backend this session holds, for them to find.
	cancels *canceler
	cancel  *cancelSlot
	// opened is set once the connection turns out to be a session rather
	// than a cancel request, and is counted as one.
	opened bool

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

	// Nothing else watches ctx until the client is authenticated, so close
	// the TCP connection on shutdown to unblock a startup read or a TLS
	// handshake. It's the raw connection on purpose: s.client changes once TLS
	// is up, and this runs on another goroutine.
	raw := s.client
	stopStartup := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stopStartup()
	// Like Postgres's authentication_timeout: a client gets this long for the
	// TLS handshake, the StartupMessage and SCRAM together. The deadline is
	// on the TCP connection, so it covers reads and writes under TLS too.
	if s.authTimeout > 0 {
		_ = raw.SetDeadline(time.Now().Add(s.authTimeout))
	}

	pkt, err := s.negotiateStartup(ctx)
	if err != nil {
		return fmt.Errorf("startup negotiation: %w", err)
	}
	if pkt.isCancelRequest() {
		// Checked before the require rule on purpose: pgx and older libpq
		// send cancels in cleartext even for a TLS session. The key is what
		// guards them.
		s.cancels.handle(ctx, pkt, s.log.With("tls", s.encrypted))
		return nil
	}
	// Anything else is a session, even one turned away below.
	s.opened = true
	s.metrics.SessionOpened()
	s.log.Info("session opened", "tls", s.encrypted)
	if s.tlsMode == config.TLSRequire && !s.encrypted {
		return s.reject("28000", "pgpilot requires TLS: connect with sslmode=require or stricter")
	}

	if pkt.major() != 3 {
		return s.reject("0A000", fmt.Sprintf(
			"unsupported frontend protocol %d.%d: server supports 3.0 to 3.0", pkt.major(), pkt.minor()))
	}
	params, err := parseStartupParams(pkt)
	if err != nil {
		return s.reject("08P01", "invalid startup packet")
	}
	if err := s.negotiateProtocol(pkt, params); err != nil {
		return err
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
	stopStartup()
	_ = raw.SetDeadline(time.Time{})

	be, err := s.manager.Acquire(ctx, user, database)
	if err != nil {
		return s.reject("53300", "could not acquire a backend connection")
	}
	pid, secret, err := s.cancels.keys.add(s.cancel)
	if err != nil {
		s.manager.Discard(user, database, be)
		return err
	}
	defer s.cancels.keys.remove(pid)
	if err := s.completeStartup(clientBackend, be, pid, secret); err != nil {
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
	s.cancel.hold(s.manager.Primary(), be)
	clean := false
	defer func() { s.finishBackend(user, database, be, clean) }()
	clean = s.relayPooled(ctx, be)
	return nil
}

// authenticateClient runs the server side of the SCRAM-SHA-256 exchange against
// the client, sending AuthenticationOk on success. On failure it sends a FATAL
// ErrorResponse and returns an error.
func (s *session) authenticateClient(be *pgproto3.Backend, password string) error {
	be.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{scramMechanism}})
	if err := be.Flush(); err != nil {
		return fmt.Errorf("send AuthenticationSASL: %w", err)
	}

	srv, err := scram.NewServer(password, false) // pgpilot only offers SCRAM-SHA-256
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
// the backend's parameters, sends the session's own BackendKeyData, and reports
// the session ready.
func (s *session) completeStartup(be *pgproto3.Backend, conn *backend.Conn, pid, secret uint32) error {
	for name, value := range conn.Params() {
		be.Send(&pgproto3.ParameterStatus{Name: name, Value: value})
	}
	be.Send(&pgproto3.BackendKeyData{ProcessID: pid, SecretKey: secret})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: byte(protocol.StatusIdle)})
	return be.Flush()
}

// relayPooled relays messages between the client and the backend until the
// client disconnects, and reports whether the backend is clean enough to reuse.
// The client's Terminate is intercepted, not forwarded, so the backend survives
// for the next client. Session pooling uses it: the client has the backend to
// itself, so nothing is rewritten.
func (s *session) relayPooled(ctx context.Context, be *backend.Conn) (clean bool) {
	backendConn := be.NetConn()

	// beDone only signals that the backend relay has returned. Its error is not
	// needed: if the backend ends on its own the connection is unusable whatever
	// the cause, and otherwise we ended it ourselves with a read deadline.
	beDone := make(chan struct{})
	go func() {
		defer close(beDone)
		defer s.unblock(backendConn)
		_ = protocol.Relay(s.client, backendConn, s.trackBackend)
	}()
	return s.relayClient(ctx, backendConn, beDone, nil, nil)
}

// relayRewritten is relayPooled for a routed session that pins: client
// messages go through rw, which renames statements and replays what the
// backend lacks, and replies go through rw's tracker. pending goes out first.
// If beDone is nil it starts the reply relay itself; otherwise one is already
// running (a stream that went into COPY) and closes beDone when it returns.
func (s *session) relayRewritten(ctx context.Context, be *backend.Conn, rw *rewriter, pending []segment, beDone <-chan struct{}) (clean bool) {
	backendConn := be.NetConn()
	if beDone == nil {
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer s.unblock(backendConn)
			defer rw.tr.abort()
			_, _ = relayResponses(s.client, backendConn, rw.tr, true)
		}()
		beDone = done
	}
	return s.relayClient(ctx, backendConn, beDone, pending, rw)
}

// unblock runs when a backend relay returns, whichever way it ended: it
// closes the client so its read fails, and puts a deadline on the backend so
// a write stuck on a backend nobody reads any more fails too. relayClient
// clears the deadline, or the connection is discarded.
func (s *session) unblock(backendConn net.Conn) {
	_ = backendConn.SetDeadline(time.Now())
	_ = s.client.Close()
}

// relayClient sends pending to the backend and then forwards the client to it
// until the client terminates, while another goroutine relays the backend to
// the client and closes beDone when it returns. With rw set, client messages
// are rewritten on the way. It reports whether the backend is clean enough to
// reuse.
func (s *session) relayClient(ctx context.Context, backendConn net.Conn, beDone <-chan struct{}, pending []segment, rw *rewriter) (clean bool) {
	// On server shutdown, close the client and interrupt the backend so both
	// relay directions unwind, including a write stuck on a backend that
	// isn't reading. If that fires, the backend is never reused.
	stop := context.AfterFunc(ctx, func() {
		_ = s.client.Close()
		_ = backendConn.SetDeadline(time.Now())
	})

	terminated, feErr := false, error(nil)
	if len(pending) > 0 {
		feErr = writeSegments(backendConn, pending)
	}
	if feErr == nil {
		if rw != nil {
			terminated, feErr = relayFrontendRewritten(backendConn, s.in, rw)
		} else {
			terminated, feErr = relayFrontend(backendConn, s.in, s.cancel.sent)
		}
	}

	select {
	case <-beDone:
		// The backend relay ended on its own (backend closed, errored, or we are
		// shutting down): the connection is not reusable.
		stop()
		return false
	default:
		_ = backendConn.SetReadDeadline(time.Now()) // interrupt the idle backend read
		<-beDone
	}
	if !stop() {
		return false // shutting down, and the deadline may land at any moment
	}
	_ = backendConn.SetDeadline(time.Time{})
	return terminated && feErr == nil
}

// finishBackend returns the backend to its pool when the session ended cleanly,
// resetting its state first; a reset failure, an unclean end or a cancel that
// might still land on it discards it.
func (s *session) finishBackend(user, database string, be *backend.Conn, clean bool) {
	if !clean {
		s.cancel.forget()
		s.manager.Discard(user, database, be)
		return
	}
	if !s.cancel.letGo() {
		s.log.Debug("discarding backend a cancel request might still reach")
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
// transactions in transaction mode, clearing session state so the next client
// sees a clean connection. With keepStatements it leaves pgpilot's prepared
// statements in place for the next client; otherwise it uses DISCARD ALL.
func (s *session) releaseBetweenTransactions(user, database string, be *backend.Conn, keepStatements bool) {
	if !s.cancel.letGo() {
		s.log.Debug("discarding backend a cancel request might still reach")
		s.manager.Discard(user, database, be)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), resetTimeout)
	defer cancel()
	reset := be.DiscardAll
	if keepStatements {
		reset = be.DiscardKeepingStatements
	}
	if err := reset(ctx); err != nil {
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

// headBytes is how much of a request goes out before pgpilot starts reading
// replies. It fits in any socket buffer, so the write can't block on a backend
// that is busy sending, and a backend that has gone away still shows up as a
// failed write while the read can fail over. The rest of the request is
// written while replies are relayed (see exchange).
const headBytes = 8 << 10

// head returns the part of payload sent before replies are read.
func head(payload []byte) []byte {
	return payload[:min(len(payload), headBytes)]
}

// headOf is head of a request in segments: it never goes past a gate.
func headOf(segs []segment) []byte {
	if len(segs) == 0 {
		return nil
	}
	return head(segs[0].data)
}

// dispatchRead acquires a backend for a fresh read and writes the head of the
// request to it, failing over across eligible replicas and then the primary
// when a backend cannot be acquired or that write fails before any response
// has reached the client. Because nothing has been streamed to the client yet,
// such a retry is invisible to it. On success it returns the held connection,
// the address it landed on, and the policy selection (routedAddr/routedFP) the
// caller must Release after relaying; the caller sends the rest of the request.
// ok is false only when every candidate (every eligible replica and the
// primary) failed, in which case the caller rejects. A failure once the relay
// has begun is not retried here (the client already holds bytes) and drops the
// session as before.
func (s *session) dispatchRead(ctx context.Context, user, database string, build func(*backend.Conn, bool) *rewriter, fence uint64, fingerprint string) (held *backend.Conn, heldAddr, routedAddr, routedFP string, rw *rewriter, ok bool) {
	exclude := map[string]bool{}
	for {
		target, routed := s.selectReadTarget(s.registry.Snapshot(), fence, fingerprint, exclude)
		conn, err := s.manager.AcquireAt(ctx, user, database, target)
		if err == nil {
			// Recorded before the request goes out, and again for each
			// backend tried, so a cancel follows the read wherever it lands.
			s.cancel.hold(target, conn)
			s.cancel.busy()
			// The request depends on what the connection already has, so it's
			// rebuilt for each one tried.
			rw = build(conn, true)
			_, werr := conn.NetConn().Write(headOf(rw.payload))
			if werr == nil {
				if routed {
					return conn, target, target, fingerprint, rw, true
				}
				return conn, target, "", "", rw, true
			}
			// The pooled connection was alive but the backend is gone; the query
			// never reached it, so discard and try another backend.
			s.cancel.forget()
			s.manager.DiscardAt(user, database, target, conn)
			err = werr
		}
		if !routed {
			// The primary is the last resort; with it unreachable there is no
			// healthy alternative left, so the read legitimately fails.
			return nil, "", "", "", nil, false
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
		s.cancel.forget()
		s.manager.DiscardAt(user, database, addr, be)
		return
	}
	if !s.cancel.letGo() {
		s.log.Debug("discarding backend a cancel request might still reach", "backend", addr)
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

// trackBackend updates the session's transaction status from ReadyForQuery,
// and tells the cancel slot the backend answered.
func (s *session) trackBackend(msgType byte, body []byte) error {
	if msgType == protocol.MsgReadyForQuery {
		s.cancel.ready()
		if st, ok := protocol.ParseReadyForQuery(body); ok && s.tracker.Update(st) {
			s.log.Debug("transaction status", "status", st.String())
		}
	}
	return nil
}

// errSilentClose means the client closed the connection without sending a
// byte. TCP health checks (a Kubernetes tcpSocket probe, a load balancer) do
// this all day, so it's logged at debug level. Postgres stays quiet about it
// for the same reason.
var errSilentClose = errors.New("client closed the connection without sending anything")

// negotiateStartup reads startup packets until the client sends a
// StartupMessage or CancelRequest, and returns that packet. On the way it
// answers an SSLRequest with S and runs the TLS handshake (or with N when TLS
// is off), answers a GSSENCRequest with N, and accepts a direct TLS
// ClientHello in place of an SSLRequest. Like PostgreSQL, it takes at most one
// of each request per connection and none once TLS is up, and drops a client
// that sends more.
func (s *session) negotiateStartup(ctx context.Context) (startupPacket, error) {
	var first [1]byte
	if _, err := io.ReadFull(s.client, first[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return startupPacket{}, errSilentClose
		}
		return startupPacket{}, err
	}
	sslDone, gssDone := false, false
	r := io.MultiReader(bytes.NewReader(first[:]), s.client)
	if first[0] == tlsHandshakeRecord {
		if s.tlsConfig == nil {
			return startupPacket{}, errors.New("direct TLS connection, but TLS is off")
		}
		if err := s.startTLS(ctx, &prefixConn{Conn: s.client, prefix: first[:]}, true); err != nil {
			return startupPacket{}, err
		}
		sslDone, gssDone = true, true
		r = s.client
	}

	for {
		pkt, err := readStartupPacket(r)
		if err != nil {
			return startupPacket{}, err
		}
		switch {
		case pkt.isSSLRequest() && !sslDone:
			sslDone = true
			if err := s.answerSSLRequest(ctx); err != nil {
				return startupPacket{}, err
			}
			// Postgres takes no GSSENCRequest once TLS is up either.
			gssDone = gssDone || s.encrypted
		case pkt.isGSSEncRequest() && !gssDone:
			gssDone = true
			if _, err := s.client.Write([]byte{sslNotSupported}); err != nil {
				return startupPacket{}, fmt.Errorf("write gss refusal: %w", err)
			}
		case pkt.isSSLRequest() || pkt.isGSSEncRequest():
			// Postgres treats a repeated request as an unknown protocol
			// version, and so does pgpilot, down to the wording.
			return startupPacket{}, s.reject("0A000", fmt.Sprintf(
				"unsupported frontend protocol %d.%d: server supports 3.0 to 3.0", pkt.code>>16, pkt.code&0xffff))
		default:
			return pkt, nil
		}
		r = s.client
	}
}

// answerSSLRequest answers an SSLRequest: N when TLS is off, or S and then
// the TLS handshake.
func (s *session) answerSSLRequest(ctx context.Context) error {
	if s.tlsConfig == nil {
		if _, err := s.client.Write([]byte{sslNotSupported}); err != nil {
			return fmt.Errorf("write ssl refusal: %w", err)
		}
		return nil
	}
	if _, err := s.client.Write([]byte{sslSupported}); err != nil {
		return fmt.Errorf("write ssl acceptance: %w", err)
	}
	return s.startTLS(ctx, s.client, false)
}

// reject sends a FATAL ErrorResponse to the client and returns an error.
func (s *session) reject(code, message string) error {
	e := &pgproto3.ErrorResponse{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: code, Message: message}
	if buf, err := e.Encode(nil); err == nil {
		_, _ = s.client.Write(buf)
	}
	return fmt.Errorf("proxy: rejected client: %s %s", code, message)
}

// relayFrontendRewritten is relayFrontend through a rewriter.
func relayFrontendRewritten(dst io.Writer, src *bufio.Reader, rw *rewriter) (terminated bool, err error) {
	for {
		hdr, err := src.Peek(1)
		if err != nil {
			if errors.Is(err, io.EOF) || isClosedConnErr(err) || errors.Is(err, os.ErrDeadlineExceeded) {
				return false, nil
			}
			return false, err
		}
		if hdr[0] == protocol.MsgTerminate {
			return true, nil
		}
		if _, _, err := rw.forward(dst, src); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || isClosedConnErr(err) || errors.Is(err, os.ErrDeadlineExceeded) {
				return false, nil
			}
			return false, err
		}
	}
}

// relayFrontend forwards frontend messages from src to dst until the client
// sends Terminate (which is not forwarded, so the backend can be reused) or the
// connection ends. It reports whether the client terminated cleanly. sent, if
// set, hears the type of each message before it's written.
func relayFrontend(dst io.Writer, src io.Reader, sent func(byte)) (terminated bool, err error) {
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
		if sent != nil {
			sent(header[0])
		}
		if _, err := dst.Write(header[:]); err != nil {
			return false, err
		}
		if _, err := io.CopyN(dst, src, int64(length-4)); err != nil {
			return false, err
		}
	}
}

// maxBufferedMessage bounds a frontend message that routing buffers whole to
// inspect it; larger traffic flows through the streaming relay instead. It's a
// variable so tests can shrink it.
var maxBufferedMessage = 64 << 20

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
	if int64(bodyLen) > int64(maxBufferedMessage) {
		return 0, nil, fmt.Errorf("proxy: message body %d exceeds the buffered limit", bodyLen)
	}
	full = make([]byte, 5+bodyLen)
	copy(full, header[:])
	if _, err := io.ReadFull(r, full[5:]); err != nil {
		return 0, nil, err
	}
	return header[0], full, nil
}

// queryString extracts the SQL text from a simple Query message (type + length +
// NUL-terminated string).
func queryString(full []byte) string {
	if len(full) < 6 {
		return ""
	}
	return string(full[5 : len(full)-1])
}

// parseStartupParams decodes the StartupMessage parameters (user, database,
// ...). It reads them itself rather than through pgproto3, which only takes
// protocol 3.0, so a client asking for a newer 3.x can be talked down.
func parseStartupParams(pkt startupPacket) (map[string]string, error) {
	rest := pkt.raw[8:]
	params := map[string]string{}
	for {
		i := bytes.IndexByte(rest, 0)
		if i < 0 {
			return nil, errors.New("proxy: startup packet isn't terminated")
		}
		if i == 0 {
			if len(rest) != 1 {
				return nil, errors.New("proxy: bytes after the end of the startup packet")
			}
			return params, nil
		}
		name := string(rest[:i])
		rest = rest[i+1:]
		j := bytes.IndexByte(rest, 0)
		if j < 0 {
			return nil, fmt.Errorf("proxy: startup parameter %q has no value", name)
		}
		params[name] = string(rest[:j])
		rest = rest[j+1:]
	}
}

// negotiateProtocol does what Postgres does when a client asks for a newer
// minor version than it speaks, or sends protocol options (names starting
// with _pq_.) it doesn't know: it sends NegotiateProtocolVersion with 3.0
// and every such option as unrecognized, and carries on at 3.0. pgpilot
// knows no options, so it takes them all out of params. libpq 18 with
// max_protocol_version=3.2 or latest goes on at 3.0 after this.
func (s *session) negotiateProtocol(pkt startupPacket, params map[string]string) error {
	var unknown []string
	for name := range params {
		if strings.HasPrefix(name, "_pq_.") {
			unknown = append(unknown, name)
			delete(params, name)
		}
	}
	if pkt.minor() == 0 && len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	s.log.Debug("client asked for a newer protocol; continuing at 3.0",
		"requested", fmt.Sprintf("%d.%d", pkt.major(), pkt.minor()), "unrecognized", unknown)
	if _, err := s.client.Write(negotiateProtocolVersion(protocolVersion30, unknown)); err != nil {
		return fmt.Errorf("send NegotiateProtocolVersion: %w", err)
	}
	return nil
}

// negotiateProtocolVersion encodes a NegotiateProtocolVersion message, which
// the pgproto3 version pgpilot uses doesn't have. The docs call its first
// field the newest minor version, but Postgres sends the whole version
// number there (196608 for 3.0), and libpq reads it that way: a bare 0 is
// taken as a downgrade to before 3.0 and refused.
func negotiateProtocolVersion(version uint32, unrecognized []string) []byte {
	body := binary.BigEndian.AppendUint32(nil, version)
	body = binary.BigEndian.AppendUint32(body, uint32(len(unrecognized))) //nolint:gosec // G115: a startup packet holds at most a few thousand
	for _, name := range unrecognized {
		body = append(body, name...)
		body = append(body, 0)
	}
	out := []byte{msgNegotiateProtocolVersion}
	out = binary.BigEndian.AppendUint32(out, uint32(len(body)+4)) //nolint:gosec // G115: bounded by the startup packet's size
	return append(out, body...)
}

// isClosedConnErr reports whether err is the "use of closed network connection"
// error produced when a connection is closed during shutdown.
func isClosedConnErr(err error) bool {
	return errors.Is(err, net.ErrClosed)
}
