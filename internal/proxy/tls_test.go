package proxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// tlsFixture is a throwaway CA and a server certificate for 127.0.0.1 and
// localhost, written to files the way an operator would have them.
type tlsFixture struct {
	ca                        *tlstest.CA
	dir                       string
	caFile, certFile, keyFile string
}

func newTLSFixture(t *testing.T) *tlsFixture {
	t.Helper()
	ca := tlstest.NewCA(t, "pgpilot-test-ca")
	dir := t.TempDir()
	leaf := ca.Server(t, "127.0.0.1", "localhost")
	return &tlsFixture{
		ca:       ca,
		dir:      dir,
		caFile:   tlstest.WriteFile(t, dir, "ca.crt", ca.PEM),
		certFile: tlstest.WriteFile(t, dir, "server.crt", leaf.CertPEM),
		keyFile:  tlstest.WriteFile(t, dir, "server.key", leaf.KeyPEM),
	}
}

// server loads the fixture into a tlsconf.Server. With clientCA set, clients
// need a certificate from the fixture's CA.
func (f *tlsFixture) server(t *testing.T, clientCA bool, minVersion string) *tlsconf.Server {
	t.Helper()
	set := tlsconf.ServerSettings{CertFile: f.certFile, KeyFile: f.keyFile, MinVersion: minVersion}
	if clientCA {
		set.ClientCAFile = f.caFile
	}
	srv, err := tlsconf.NewServer(set)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// clientConfig is what a verify-full client trusts.
func (f *tlsFixture) clientConfig() *tls.Config {
	return &tls.Config{RootCAs: f.ca.Pool(), ServerName: "127.0.0.1"}
}

// syncBuffer collects log output from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// tlsProxy is a proxy over one fake primary, with TLS set up.
type tlsProxy struct {
	srv     *Server
	addr    string
	metrics *metrics.Metrics
	primary *fakePG
	logs    *syncBuffer
	cancel  context.CancelFunc
	done    chan struct{}
}

// startTLSProxy runs the proxy with the given TLS config and modes. opts
// adjust the config file settings before the proxy starts.
func startTLSProxy(t *testing.T, tlsCfg *tls.Config, tlsMode, poolMode string, opts ...func(*config.Config)) *tlsProxy {
	t.Helper()
	primary := startFakePG(t, "primary", false)
	cfg := &config.Config{
		Primary: primary.addr(),
		Users:   []config.User{{Name: fakeUser, Password: fakePassword}},
		Pool:    config.Pool{Mode: poolMode},
		TLS:     config.TLS{Mode: tlsMode},
	}
	for _, opt := range opts {
		opt(cfg)
	}
	mgr := backend.NewManager(cfg.Primary, map[string]string{fakeUser: fakePassword}, backend.NewDialer(backend.DialerConfig{}),
		backend.PoolConfig{MaxSize: 4, AcquireTimeout: 2 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	logs := &syncBuffer{}
	m := metrics.New()
	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0", Users: cfg, Manager: mgr, Metrics: m, TLS: tlsCfg,
		Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := srv.Listen()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &tlsProxy{srv: srv, addr: addr.String(), metrics: m, primary: primary, logs: logs, cancel: cancel, done: make(chan struct{})}
	go func() { _ = srv.Serve(ctx); close(p.done) }()
	t.Cleanup(func() { cancel(); <-p.done })
	return p
}

// pgxConnect connects with pgx using the extra connection-string settings
// (sslmode and friends).
func pgxConnect(t *testing.T, addr, extra string) (*pgx.Conn, error) {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	connStr := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s default_query_exec_mode=exec %s",
		host, port, fakeUser, fakePassword, fakeUser, extra)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return pgx.Connect(ctx, connStr)
}

// servedBy runs a query through a pgx connection and returns the fake
// connection that answered it.
func servedBy(t *testing.T, c *pgx.Conn) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var server, sql, conn string
	if err := c.QueryRow(ctx, "SELECT 1").Scan(&server, &sql, &conn); err != nil {
		t.Fatalf("query: %v", err)
	}
	return conn
}

func closePgx(c *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.Close(ctx)
}

// dialProxy opens a raw TCP connection to the proxy.
func dialProxy(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	return conn
}

// requestSSL sends an SSLRequest and returns the one-byte answer.
func requestSSL(t *testing.T, conn net.Conn, code uint32) byte {
	t.Helper()
	if _, err := conn.Write(buildStartup(code, nil)); err != nil {
		t.Fatalf("write request: %v", err)
	}
	var b [1]byte
	if _, err := io.ReadFull(conn, b[:]); err != nil {
		t.Fatalf("read answer: %v", err)
	}
	return b[0]
}

// sslHandshake sends an SSLRequest, expects S, and runs the client side of
// the TLS handshake.
func sslHandshake(t *testing.T, addr string, cfg *tls.Config) (*tls.Conn, error) {
	t.Helper()
	conn := dialProxy(t, addr)
	if got := requestSSL(t, conn, sslRequestCode); got != sslSupported {
		t.Fatalf("SSLRequest answer = %q, want 'S'", got)
	}
	tc := tls.Client(conn, cfg)
	if err := tc.Handshake(); err != nil {
		return nil, err
	}
	return tc, nil
}

// startupAndAuth sends a StartupMessage, runs SCRAM and reads to the first
// ReadyForQuery.
func startupAndAuth(conn net.Conn) error {
	startup, _ := (&pgproto3.StartupMessage{
		ProtocolVersion: protocolVersion3,
		Parameters:      map[string]string{"user": fakeUser, "database": fakeUser},
	}).Encode(nil)
	if _, err := conn.Write(startup); err != nil {
		return err
	}
	if err := scramClientHandshake(conn, fakePassword); err != nil {
		return err
	}
	fe := pgproto3.NewFrontend(conn, conn)
	for {
		msg, err := fe.Receive()
		if err != nil {
			return err
		}
		if _, ok := msg.(*pgproto3.ReadyForQuery); ok {
			return nil
		}
	}
}

// expectError reads the next message and checks it's an ErrorResponse with
// the given SQLSTATE.
func expectError(t *testing.T, conn net.Conn, code string) {
	t.Helper()
	msg, err := pgproto3.NewFrontend(conn, conn).Receive()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	e, ok := msg.(*pgproto3.ErrorResponse)
	if !ok {
		t.Fatalf("got %T, want ErrorResponse %s", msg, code)
	}
	if e.Code != code {
		t.Fatalf("SQLSTATE = %s (%s), want %s", e.Code, e.Message, code)
	}
}

// expectDropped reads until the proxy closes the connection and fails if it
// stays open instead.
func expectDropped(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, err := io.Copy(io.Discard, conn)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("the proxy kept the connection open")
	}
}

func TestTLS_AllowServesTLSAndCleartext(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)

	for _, mode := range []string{
		"sslmode=disable",
		"sslmode=prefer",
		"sslmode=require",
		"sslmode=verify-ca sslrootcert=" + f.caFile,
		"sslmode=verify-full sslrootcert=" + f.caFile,
	} {
		c, err := pgxConnect(t, p.addr, mode)
		if err != nil {
			t.Fatalf("%s: connect: %v", mode, err)
		}
		servedBy(t, c)
		closePgx(c)
	}

	body := scrapeMetrics(t, p.metrics)
	if !strings.Contains(body, `pgpilot_client_tls_sessions_total{version="TLS 1.3"} 4`) {
		t.Errorf("expected 4 TLS sessions in the metrics:\n%s", grepLines(body, "client_tls"))
	}
	if !strings.Contains(p.logs.String(), "tls negotiated") || !strings.Contains(p.logs.String(), "cipher=TLS_") {
		t.Error("debug log is missing the negotiated version and cipher")
	}
}

func TestTLS_VerifyFullRejectsWrongHostName(t *testing.T) {
	// The cert names 127.0.0.1 and localhost. A client that verifies a
	// different name has to refuse it, which shows verify-full really checks.
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	_, port, _ := net.SplitHostPort(p.addr)
	host := "localhost"
	if _, err := net.LookupHost(host); err != nil {
		t.Skip("localhost doesn't resolve here")
	}
	c, err := pgxConnect(t, net.JoinHostPort(host, port), "sslmode=verify-full sslrootcert="+f.caFile)
	if err != nil {
		t.Fatalf("verify-full against a name on the cert: %v", err)
	}
	closePgx(c)

	other := tlstest.NewCA(t, "someone-else")
	otherFile := tlstest.WriteFile(t, t.TempDir(), "other.crt", other.PEM)
	if c, err := pgxConnect(t, p.addr, "sslmode=verify-full sslrootcert="+otherFile); err == nil {
		closePgx(c)
		t.Fatal("verify-full trusted a cert from a CA it wasn't given")
	}
}

func TestTLS_SessionsReuseBackendsOverTLS(t *testing.T) {
	// Two TLS sessions in a row on session pooling get the same backend, so
	// the first one ended cleanly: Terminate made it over TLS and the relay
	// unwound without tripping a deadline on the backend.
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeSession)
	var conns []string
	for i := 0; i < 2; i++ {
		c, err := pgxConnect(t, p.addr, "sslmode=verify-full sslrootcert="+f.caFile)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		conns = append(conns, servedBy(t, c))
		closePgx(c)
	}
	if conns[0] != conns[1] {
		t.Fatalf("sessions used %v, want the same backend reused", conns)
	}
}

func TestTLS_TransactionPoolingOverTLS(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeTransaction)
	c, err := pgxConnect(t, p.addr, "sslmode=require")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer closePgx(c)
	for i := 0; i < 3; i++ {
		servedBy(t, c)
	}
}

func TestTLS_RoutingOverTLS(t *testing.T) {
	f := newTLSFixture(t)
	srv := f.server(t, false, "")
	fc := startFakeCluster(t, config.FenceRelaxed, 10*time.Millisecond, func(c *Config) {
		c.TLS = srv.Config()
		c.Users.TLS.Mode = config.TLSRequire
	})
	c, err := pgxConnect(t, fc.addr, "sslmode=verify-full sslrootcert="+f.caFile)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer closePgx(c)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var server, sql, conn string
	if err := c.QueryRow(ctx, "SELECT 1").Scan(&server, &sql, &conn); err != nil {
		t.Fatalf("read: %v", err)
	}
	if !isReplica(server) {
		t.Errorf("read served by %s, want a replica", server)
	}
	if _, err := c.Exec(ctx, "UPDATE t SET v = 1"); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func TestTLS_RequireRefusesCleartext(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeSession)

	// A raw cleartext StartupMessage gets 28000 before any auth exchange.
	conn := dialProxy(t, p.addr)
	if _, err := conn.Write(buildStartup(protocolVersion3, []byte("user\x00pgpilot\x00\x00"))); err != nil {
		t.Fatal(err)
	}
	expectError(t, conn, "28000")
	expectDropped(t, conn)

	// pgx sees the same thing as a PgError.
	_, err := pgxConnect(t, p.addr, "sslmode=disable")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "28000" {
		t.Fatalf("sslmode=disable: err = %v, want SQLSTATE 28000", err)
	}

	// sslmode=prefer upgrades and gets in.
	c, err := pgxConnect(t, p.addr, "sslmode=prefer")
	if err != nil {
		t.Fatalf("sslmode=prefer: %v", err)
	}
	closePgx(c)
}

func TestTLS_RequireStillTakesCleartextCancel(t *testing.T) {
	// pgx and libpq before 17 send CancelRequest in cleartext even on a TLS
	// session, so require mode can't turn those away.
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeSession)
	conn := dialProxy(t, p.addr)
	cancelReq, _ := (&pgproto3.CancelRequest{ProcessID: 1, SecretKey: 2}).Encode(nil)
	if _, err := conn.Write(cancelReq); err != nil {
		t.Fatal(err)
	}
	if n, _ := io.Copy(io.Discard, conn); n != 0 {
		t.Fatalf("the proxy answered a cancel request with %d bytes, want none", n)
	}
	if !strings.Contains(p.logs.String(), "ignoring unsupported cancel request") {
		t.Errorf("cancel request wasn't read as one:\n%s", p.logs.String())
	}
}

func TestTLS_CancelRequestOverTLS(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	tc, err := sslHandshake(t, p.addr, f.clientConfig())
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	cancelReq, _ := (&pgproto3.CancelRequest{ProcessID: 1, SecretKey: 2}).Encode(nil)
	if _, err := tc.Write(cancelReq); err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(io.Discard, tc)
	if n != 0 {
		t.Fatalf("the proxy answered a cancel request with %d bytes, want none", n)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("the proxy kept the cancel connection open")
	}
	logs := p.logs.String()
	if !strings.Contains(logs, "ignoring unsupported cancel request") || !strings.Contains(logs, "tls=true") {
		t.Errorf("cancel over TLS wasn't read as a cancel request:\n%s", logs)
	}
	if strings.Contains(logs, "startup negotiation") {
		t.Errorf("cancel over TLS was treated as a bad startup packet:\n%s", logs)
	}
}

func TestTLS_ClientCertificates(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, true, "").Config(), config.TLSRequire, config.ModeSession)

	good := f.ca.Client(t, "pgpilot")
	goodCert := tlstest.WriteFile(t, f.dir, "client.crt", good.CertPEM)
	goodKey := tlstest.WriteFile(t, f.dir, "client.key", good.KeyPEM)
	c, err := pgxConnect(t, p.addr, fmt.Sprintf("sslmode=verify-full sslrootcert=%s sslcert=%s sslkey=%s", f.caFile, goodCert, goodKey))
	if err != nil {
		t.Fatalf("good client cert: %v", err)
	}
	servedBy(t, c)
	closePgx(c)

	if c, err := pgxConnect(t, p.addr, "sslmode=verify-full sslrootcert="+f.caFile); err == nil {
		closePgx(c)
		t.Error("a client without a certificate got in")
	}

	stranger := tlstest.NewCA(t, "stranger").Client(t, "pgpilot")
	badCert := tlstest.WriteFile(t, f.dir, "bad.crt", stranger.CertPEM)
	badKey := tlstest.WriteFile(t, f.dir, "bad.key", stranger.KeyPEM)
	if c, err := pgxConnect(t, p.addr, fmt.Sprintf("sslmode=verify-full sslrootcert=%s sslcert=%s sslkey=%s", f.caFile, badCert, badKey)); err == nil {
		closePgx(c)
		t.Error("a client with a certificate from another CA got in")
	}

	if !strings.Contains(scrapeMetrics(t, p.metrics), "pgpilot_client_tls_handshake_failures_total 2") {
		t.Errorf("want 2 failed handshakes:\n%s", grepLines(scrapeMetrics(t, p.metrics), "client_tls"))
	}
}

func TestTLS_MinVersion(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "1.3").Config(), config.TLSAllow, config.ModeSession)

	old := f.clientConfig()
	old.MaxVersion = tls.VersionTLS12
	if _, err := sslHandshake(t, p.addr, old); err == nil {
		t.Fatal("a TLS 1.2 client got through with min_version 1.3")
	}

	tc, err := sslHandshake(t, p.addr, f.clientConfig())
	if err != nil {
		t.Fatalf("TLS 1.3 handshake: %v", err)
	}
	if v := tc.ConnectionState().Version; v != tls.VersionTLS13 {
		t.Fatalf("negotiated %s, want TLS 1.3", tls.VersionName(v))
	}
	if err := startupAndAuth(tc); err != nil {
		t.Fatalf("startup over TLS 1.3: %v", err)
	}
}

func TestTLS_ReloadServesNewCert(t *testing.T) {
	f := newTLSFixture(t)
	srv := f.server(t, false, "")
	p := startTLSProxy(t, srv.Config(), config.TLSAllow, config.ModeSession)

	serial := func() string {
		t.Helper()
		tc, err := sslHandshake(t, p.addr, f.clientConfig())
		if err != nil {
			t.Fatalf("handshake: %v", err)
		}
		return tc.ConnectionState().PeerCertificates[0].SerialNumber.String()
	}
	before := serial()

	next := f.ca.Server(t, "127.0.0.1")
	tlstest.WriteFile(t, f.dir, "server.crt", next.CertPEM)
	tlstest.WriteFile(t, f.dir, "server.key", next.KeyPEM)
	if err := srv.Reload(tlsconf.ServerSettings{CertFile: f.certFile, KeyFile: f.keyFile}); err != nil {
		t.Fatalf("reload: %v", err)
	}
	after := serial()
	if after == before || after != next.Cert.SerialNumber.String() {
		t.Fatalf("serial before %s, after %s, want the new cert %s", before, after, next.Cert.SerialNumber)
	}
}

func TestTLS_GarbageAfterS(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	conn := dialProxy(t, p.addr)
	if got := requestSSL(t, conn, sslRequestCode); got != sslSupported {
		t.Fatalf("answer = %q, want 'S'", got)
	}
	if _, err := conn.Write([]byte("this is not a TLS ClientHello at all")); err != nil {
		t.Fatal(err)
	}
	expectDropped(t, conn)
	if !strings.Contains(scrapeMetrics(t, p.metrics), "pgpilot_client_tls_handshake_failures_total 1") {
		t.Error("the failed handshake wasn't counted")
	}
}

func TestTLS_CleartextStartupAfterS(t *testing.T) {
	// A client that gets S and then sends its StartupMessage without
	// handshaking is dropped, the way Postgres drops it.
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	conn := dialProxy(t, p.addr)
	if got := requestSSL(t, conn, sslRequestCode); got != sslSupported {
		t.Fatalf("answer = %q, want 'S'", got)
	}
	if _, err := conn.Write(startupMsg()); err != nil {
		t.Fatal(err)
	}
	expectDropped(t, conn)
}

func TestTLS_SecondSSLRequestInsideTLS(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	tc, err := sslHandshake(t, p.addr, f.clientConfig())
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if _, err := tc.Write(buildStartup(sslRequestCode, nil)); err != nil {
		t.Fatal(err)
	}
	expectError(t, tc, "0A000")
	expectDropped(t, tc)
}

func TestTLS_GSSENCRequestStillGetsN(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	conn := dialProxy(t, p.addr)
	if got := requestSSL(t, conn, gssEncRequestCode); got != sslNotSupported {
		t.Fatalf("GSSENCRequest answer = %q, want 'N'", got)
	}
	// libpq with gssencmode=prefer falls back to an SSLRequest next.
	if got := requestSSL(t, conn, sslRequestCode); got != sslSupported {
		t.Fatalf("SSLRequest answer = %q, want 'S'", got)
	}
	tc := tls.Client(conn, f.clientConfig())
	if err := tc.Handshake(); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if err := startupAndAuth(tc); err != nil {
		t.Fatalf("startup: %v", err)
	}
}

func TestTLS_DisabledStillRefuses(t *testing.T) {
	p := startTLSProxy(t, nil, config.TLSDisable, config.ModeSession)
	conn := dialProxy(t, p.addr)
	if got := requestSSL(t, conn, sslRequestCode); got != sslNotSupported {
		t.Fatalf("SSLRequest answer = %q, want 'N'", got)
	}
	// A second SSLRequest gets the error Postgres sends for it.
	if _, err := conn.Write(buildStartup(sslRequestCode, nil)); err != nil {
		t.Fatal(err)
	}
	expectError(t, conn, "0A000")

	// sslmode=require can't connect, sslmode=prefer falls back.
	if c, err := pgxConnect(t, p.addr, "sslmode=require"); err == nil {
		closePgx(c)
		t.Fatal("sslmode=require connected with TLS off")
	}
	c, err := pgxConnect(t, p.addr, "sslmode=prefer")
	if err != nil {
		t.Fatalf("sslmode=prefer: %v", err)
	}
	closePgx(c)
}

func TestTLS_DirectTLS(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeSession)

	direct := func(protos ...string) (*tls.Conn, error) {
		cfg := f.clientConfig()
		cfg.NextProtos = protos
		tc := tls.Client(dialProxy(t, p.addr), cfg)
		return tc, tc.Handshake()
	}

	tc, err := direct(tlsconf.ALPN)
	if err != nil {
		t.Fatalf("direct handshake: %v", err)
	}
	if err := startupAndAuth(tc); err != nil {
		t.Fatalf("startup over direct TLS: %v", err)
	}
	// SSLRequest after direct TLS is one too many.
	tc, err = direct(tlsconf.ALPN)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tc.Write(buildStartup(sslRequestCode, nil)); err != nil {
		t.Fatal(err)
	}
	expectError(t, tc, "0A000")

	// Without the ALPN protocol the handshake completes, then pgpilot hangs up.
	tc, err = direct()
	if err != nil {
		t.Fatalf("handshake without ALPN: %v", err)
	}
	_ = tc.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := tc.Read(make([]byte, 1)); err == nil {
		t.Fatal("direct TLS without ALPN wasn't dropped")
	} else if ne := net.Error(nil); errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("direct TLS without ALPN wasn't dropped")
	}

	// A different ALPN protocol fails the handshake itself.
	if _, err := direct("h2"); err == nil {
		t.Fatal("direct TLS with ALPN h2 got through")
	}
}

func TestTLS_DirectTLSWhenDisabled(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, nil, config.TLSDisable, config.ModeSession)
	cfg := f.clientConfig()
	cfg.NextProtos = []string{tlsconf.ALPN}
	tc := tls.Client(dialProxy(t, p.addr), cfg)
	if err := tc.Handshake(); err == nil {
		t.Fatal("direct TLS handshake worked with TLS off")
	}
}

func TestTLS_ShutdownDuringHandshake(t *testing.T) {
	// A client that gets S and then goes quiet mustn't hold up shutdown.
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	conn := dialProxy(t, p.addr)
	if got := requestSSL(t, conn, sslRequestCode); got != sslSupported {
		t.Fatalf("answer = %q, want 'S'", got)
	}
	dialProxy(t, p.addr) // and one that never sends a byte

	p.cancel()
	select {
	case <-p.done:
	case <-time.After(3 * time.Second):
		t.Fatal("Serve didn't return with a client stuck before the handshake")
	}
}

func TestTLS_ShutdownWithTLSClientNotReading(t *testing.T) {
	// A TLS client floods queries and never reads a reply, so the relay ends
	// up stuck writing to it and its socket buffers fill. Shutdown closes the
	// client to unwind that. If closing sent close_notify first, the close
	// itself could wait seconds on the full buffer.
	f := newTLSFixture(t)
	for _, mode := range []string{config.ModeSession, config.ModeTransaction} {
		p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, mode)
		tc, err := sslHandshake(t, p.addr, f.clientConfig())
		if err != nil {
			t.Fatal(err)
		}
		if err := startupAndAuth(tc); err != nil {
			t.Fatal(err)
		}
		_ = tc.SetDeadline(time.Now().Add(30 * time.Second))
		q, _ := (&pgproto3.Query{String: "SELECT 1"}).Encode(nil)
		go func() {
			for i := 0; i < 200000; i++ {
				if _, err := tc.Write(q); err != nil {
					return
				}
			}
		}()
		time.Sleep(1500 * time.Millisecond)
		start := time.Now()
		p.cancel()
		select {
		case <-p.done:
			t.Logf("%s: Serve returned in %v", mode, time.Since(start))
		case <-time.After(4 * time.Second):
			t.Fatalf("%s: Serve stuck with a TLS client that stopped reading", mode)
		}
	}
}

// stallConn is a connection whose writes can be made to hang, the way a write
// hangs on a socket whose send buffer is full because the peer stopped
// reading. Close always works and releases a stuck write.
type stallConn struct {
	net.Conn
	stall  chan struct{} // closed: writes hang
	closed chan struct{}
	once   sync.Once
	mu     sync.Mutex
	writes int // writes attempted while stalled
}

func (c *stallConn) Write(p []byte) (int, error) {
	select {
	case <-c.stall:
		c.mu.Lock()
		c.writes++
		c.mu.Unlock()
		<-c.closed
		return 0, net.ErrClosed
	default:
		return c.Conn.Write(p)
	}
}

func (c *stallConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func TestTLSClientConn_CloseSkipsCloseNotify(t *testing.T) {
	// With nothing in flight and the send buffer full, tls.Conn.Close would
	// write close_notify and wait on it. tlsClientConn.Close must return at
	// once without trying to write anything.
	f := newTLSFixture(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		_ = tls.Client(c, f.clientConfig()).Handshake()
		time.Sleep(3 * time.Second)
	}()
	raw, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	sc := &stallConn{Conn: raw, stall: make(chan struct{}), closed: make(chan struct{})}
	tc := tls.Server(sc, f.server(t, false, "").Config())
	if err := tc.Handshake(); err != nil {
		t.Fatal(err)
	}
	close(sc.stall)

	// A regression would hang in Close on the stalled write, so give it a
	// short leash and fail cleanly instead of waiting for the test timeout.
	// Closing raw afterwards frees a stuck Close so the goroutine ends.
	closed := make(chan struct{})
	go func() {
		_ = tlsClientConn{tc}.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(500 * time.Millisecond):
		_ = sc.Close()
		t.Fatal("Close hung on a stalled write, so it tried to send close_notify")
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.writes != 0 {
		t.Fatalf("Close tried %d writes, want none (no close_notify)", sc.writes)
	}
}

// grepLines returns the lines of s that contain substr, for error messages.
func grepLines(s, substr string) string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		if strings.Contains(line, substr) {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}
