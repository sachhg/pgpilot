package backend

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/pgtest"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

const testPassword = "secret"

var allModes = []string{
	tlsconf.ModeDisable, tlsconf.ModePrefer, tlsconf.ModeRequire, tlsconf.ModeVerifyCA, tlsconf.ModeVerifyFull,
}

// fixture is a CA, a server cert from it for the names a loopback dial
// checks, and the CA written to disk for root_cert_file.
type fixture struct {
	ca     *tlstest.CA
	dir    string
	caFile string
	leaf   tlstest.Leaf
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ca := tlstest.NewCA(t, "backend-ca")
	dir := t.TempDir()
	return &fixture{
		ca:     ca,
		dir:    dir,
		caFile: tlstest.WriteFile(t, dir, "ca.crt", ca.PEM),
		leaf:   ca.Server(t, "localhost", "127.0.0.1"),
	}
}

func serverTLS(t *testing.T, leaf tlstest.Leaf) *tls.Config {
	t.Helper()
	return &tls.Config{Certificates: []tls.Certificate{leaf.TLSCertificate(t)}}
}

// settings returns ClientSettings for mode, with the fixture's CA as the root
// for the modes that check one.
func (f *fixture) settings(mode string) tlsconf.ClientSettings {
	set := tlsconf.ClientSettings{Mode: mode}
	if mode == tlsconf.ModeVerifyCA || mode == tlsconf.ModeVerifyFull {
		set.RootCertFile = f.caFile
	}
	return set
}

type countingObserver struct {
	mu       sync.Mutex
	versions []string
	failures int
}

func (o *countingObserver) BackendConnection(_, version string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.versions = append(o.versions, version)
}

func (o *countingObserver) BackendTLSFailed(string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.failures++
}

func (o *countingObserver) snapshot() ([]string, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.versions...), o.failures
}

func newTestDialer(t *testing.T, set tlsconf.ClientSettings, obs Observer) *Dialer {
	t.Helper()
	cc, err := tlsconf.BuildClientConfig(set)
	if err != nil {
		t.Fatalf("BuildClientConfig: %v", err)
	}
	return NewDialer(DialerConfig{TLS: tlsconf.NewClient(cc), Observer: obs, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
}

func dial(t *testing.T, d *Dialer, addr string) (*Conn, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := d.Dial(ctx, addr, "u", testPassword, "db")
	if err == nil {
		t.Cleanup(func() { _ = c.Close() })
	}
	return c, err
}

func wantErr(t *testing.T, err error, substr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("dial worked, want an error containing %q", substr)
	}
	if !strings.Contains(err.Error(), substr) {
		t.Fatalf("error %q doesn't mention %q", err, substr)
	}
}

func TestDial_ServerSaysS(t *testing.T) {
	f := newFixture(t)
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.leaf), Password: testPassword})
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			obs := &countingObserver{}
			c, err := dial(t, newTestDialer(t, f.settings(mode), obs), srv.Addr())
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			st, encrypted := c.TLSState()
			if want := mode != tlsconf.ModeDisable; encrypted != want {
				t.Fatalf("encrypted = %v, want %v", encrypted, want)
			}
			conns := srv.Conns()
			last := conns[len(conns)-1]
			if last.TLS != encrypted || !last.Authenticated {
				t.Fatalf("server saw %+v", last)
			}
			if err := c.Ping(context.Background()); err != nil {
				t.Fatalf("ping: %v", err)
			}
			versions, failures := obs.snapshot()
			wantVersion := "none"
			if encrypted {
				wantVersion = tls.VersionName(st.Version)
			}
			if len(versions) != 1 || versions[0] != wantVersion || failures != 0 {
				t.Fatalf("observer saw %v and %d failures, want [%s] and none", versions, failures, wantVersion)
			}
		})
	}
}

func TestDial_ServerSaysN(t *testing.T) {
	f := newFixture(t)
	srv := pgtest.Start(t, pgtest.Options{SSLAnswer: 'N', Password: testPassword})
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			obs := &countingObserver{}
			c, err := dial(t, newTestDialer(t, f.settings(mode), obs), srv.Addr())
			switch mode {
			case tlsconf.ModeDisable, tlsconf.ModePrefer:
				if err != nil {
					t.Fatalf("dial: %v", err)
				}
				if _, encrypted := c.TLSState(); encrypted {
					t.Fatal("encrypted against a server that said N")
				}
				if versions, _ := obs.snapshot(); len(versions) != 1 || versions[0] != "none" {
					t.Fatalf("observer saw %v, want [none]", versions)
				}
			default:
				wantErr(t, err, "answered N")
				if _, failures := obs.snapshot(); failures != 1 {
					t.Fatalf("observer saw %d failures, want 1", failures)
				}
			}
		})
	}
}

// A server, or someone in the middle, that sends anything after S and
// before the handshake gets the connection dropped (CVE-2021-23222), in
// prefer mode too.
func TestDial_BytesAfterSAreRefused(t *testing.T) {
	f := newFixture(t)
	// Something that would pass for the start of a cleartext auth exchange.
	injected := []byte{'R', 0, 0, 0, 8, 0, 0, 0, 0}
	early := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.leaf), Extra: injected, Password: testPassword})
	late := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.leaf), LateExtra: injected, Password: testPassword})
	// The same server without the late bytes works, so a failure below is
	// down to them.
	if _, err := dial(t, newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil),
		pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.leaf), Password: testPassword}).Addr()); err != nil {
		t.Fatalf("control dial: %v", err)
	}
	for _, mode := range allModes[1:] {
		t.Run(mode, func(t *testing.T) {
			obs := &countingObserver{}
			d := newTestDialer(t, f.settings(mode), obs)
			_, err := dial(t, d, early.Addr())
			wantErr(t, err, "CVE-2021-23222")
			// Bytes that land after the one-byte read go to the handshake,
			// which turns them down, even though the server then goes on to
			// a real handshake.
			_, err = dial(t, d, late.Addr())
			wantErr(t, err, "first record does not look like a TLS handshake")
			if _, failures := obs.snapshot(); failures != 2 {
				t.Fatalf("observer saw %d failures, want 2", failures)
			}
		})
	}
	if n := len(early.Conns()) + len(late.Conns()); n != 0 {
		t.Fatalf("%d startup packets reached the server", n)
	}
}

func TestDial_UnexpectedSSLAnswer(t *testing.T) {
	f := newFixture(t)
	for _, answer := range []byte{'E', 'X'} {
		srv := pgtest.Start(t, pgtest.Options{SSLAnswer: answer, Password: testPassword})
		_, err := dial(t, newTestDialer(t, f.settings(tlsconf.ModePrefer), nil), srv.Addr())
		wantErr(t, err, "answered SSLRequest with")
	}
}

func TestDial_VerifyCA(t *testing.T) {
	f := newFixture(t)
	wrongName := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.ca.Server(t, "db.example.com")), Password: testPassword})
	other := tlstest.NewCA(t, "other-ca")
	otherCA := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, other.Server(t, "localhost", "127.0.0.1")), Password: testPassword})

	verifyCA := newTestDialer(t, f.settings(tlsconf.ModeVerifyCA), nil)
	if _, err := dial(t, verifyCA, wrongName.Addr()); err != nil {
		t.Fatalf("verify-ca turned down a cert from the right CA with another host name: %v", err)
	}
	_, err := dial(t, verifyCA, otherCA.Addr())
	wantErr(t, err, "unknown authority")

	verifyFull := newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil)
	_, err = dial(t, verifyFull, wrongName.Addr())
	wantErr(t, err, "127.0.0.1")
	_, err = dial(t, verifyFull, otherCA.Addr())
	wantErr(t, err, "unknown authority")

	// require checks nothing, which is the point of it and the danger.
	require := newTestDialer(t, f.settings(tlsconf.ModeRequire), nil)
	if _, err := dial(t, require, otherCA.Addr()); err != nil {
		t.Fatalf("require: %v", err)
	}
}

// verify-ca still wants a server cert: a CA cert or a client-only cert from
// the right CA isn't one.
func TestDial_VerifyCAChecksServerUsage(t *testing.T) {
	f := newFixture(t)
	clientOnly := f.ca.Client(t, "not-a-server")
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, clientOnly), Password: testPassword})
	_, err := dial(t, newTestDialer(t, f.settings(tlsconf.ModeVerifyCA), nil), srv.Addr())
	wantErr(t, err, "verify-ca")
}

func TestDial_ServerNameOverride(t *testing.T) {
	f := newFixture(t)
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.ca.Server(t, "db.internal")), Password: testPassword})

	_, err := dial(t, newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil), srv.Addr())
	wantErr(t, err, "certificate")

	set := f.settings(tlsconf.ModeVerifyFull)
	set.ServerName = "db.internal"
	if _, err := dial(t, newTestDialer(t, set, nil), srv.Addr()); err != nil {
		t.Fatalf("verify-full with server_name: %v", err)
	}
	conns := srv.Conns()
	if got := conns[len(conns)-1].ServerName; got != "db.internal" {
		t.Fatalf("SNI = %q, want db.internal", got)
	}

	// require sends the name for SNI too, which some cloud poolers route on.
	set = tlsconf.ClientSettings{Mode: tlsconf.ModeRequire, ServerName: "db.internal"}
	if _, err := dial(t, newTestDialer(t, set, nil), srv.Addr()); err != nil {
		t.Fatalf("require with server_name: %v", err)
	}
	conns = srv.Conns()
	if got := conns[len(conns)-1].ServerName; got != "db.internal" {
		t.Fatalf("SNI in require mode = %q, want db.internal", got)
	}
}

func TestDial_ClientCert(t *testing.T) {
	f := newFixture(t)
	scfg := serverTLS(t, f.leaf)
	scfg.ClientAuth = tls.RequireAndVerifyClientCert
	scfg.ClientCAs = f.ca.Pool()
	srv := pgtest.Start(t, pgtest.Options{TLS: scfg, Password: testPassword})

	_, err := dial(t, newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil), srv.Addr())
	if err == nil {
		t.Fatal("connected without a client cert to a server that wants one")
	}

	client := f.ca.Client(t, "pgpilot")
	set := f.settings(tlsconf.ModeVerifyFull)
	set.CertFile = tlstest.WriteFile(t, f.dir, "client.crt", client.CertPEM)
	set.KeyFile = tlstest.WriteFile(t, f.dir, "client.key", client.KeyPEM)
	if _, err := dial(t, newTestDialer(t, set, nil), srv.Addr()); err != nil {
		t.Fatalf("dial with a client cert: %v", err)
	}
	conns := srv.Conns()
	if got := conns[len(conns)-1].ClientCert; got != "pgpilot" {
		t.Fatalf("server saw client cert %q, want pgpilot", got)
	}
}

func TestDial_MinVersion(t *testing.T) {
	f := newFixture(t)
	scfg := serverTLS(t, f.leaf)
	scfg.MaxVersion = tls.VersionTLS12
	srv := pgtest.Start(t, pgtest.Options{TLS: scfg, Password: testPassword})

	set := f.settings(tlsconf.ModeVerifyFull)
	c, err := dial(t, newTestDialer(t, set, nil), srv.Addr())
	if err != nil {
		t.Fatalf("dial with the default min_version: %v", err)
	}
	if st, _ := c.TLSState(); st.Version != tls.VersionTLS12 {
		t.Fatalf("negotiated %s, want TLS 1.2", tls.VersionName(st.Version))
	}

	set.MinVersion = tlsconf.Version13
	_, err = dial(t, newTestDialer(t, set, nil), srv.Addr())
	wantErr(t, err, "TLS handshake")
}

// A swap of the TLS settings, as SIGHUP does, applies to the next dial.
func TestDial_ReloadPicksUpNewRootCA(t *testing.T) {
	f := newFixture(t)
	next := tlstest.NewCA(t, "next-ca")
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, next.Server(t, "127.0.0.1")), Password: testPassword})

	first, err := tlsconf.BuildClientConfig(f.settings(tlsconf.ModeVerifyFull))
	if err != nil {
		t.Fatal(err)
	}
	client := tlsconf.NewClient(first)
	d := NewDialer(DialerConfig{TLS: client})
	_, err = dial(t, d, srv.Addr())
	wantErr(t, err, "unknown authority")

	// Rotate the bundle on disk and rebuild, as config.Load does on SIGHUP.
	tlstest.WriteFile(t, f.dir, "ca.crt", append(append([]byte{}, f.ca.PEM...), next.PEM...))
	rotated, err := tlsconf.BuildClientConfig(f.settings(tlsconf.ModeVerifyFull))
	if err != nil {
		t.Fatal(err)
	}
	client.Swap(rotated)
	if _, err := dial(t, d, srv.Addr()); err != nil {
		t.Fatalf("dial after the CA rotation: %v", err)
	}

	// A mode change applies the same way.
	plain, err := tlsconf.BuildClientConfig(tlsconf.ClientSettings{Mode: tlsconf.ModeDisable})
	if err != nil {
		t.Fatal(err)
	}
	client.Swap(plain)
	c, err := dial(t, d, srv.Addr())
	if err != nil {
		t.Fatalf("dial after switching to disable: %v", err)
	}
	if _, encrypted := c.TLSState(); encrypted {
		t.Fatal("still encrypted after switching to disable")
	}
}

func TestDial_ChannelBindingOnly(t *testing.T) {
	f := newFixture(t)
	srv := pgtest.Start(t, pgtest.Options{
		TLS: serverTLS(t, f.leaf), Password: testPassword, Mechanisms: []string{"SCRAM-SHA-256-PLUS"},
	})
	_, err := dial(t, newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil), srv.Addr())
	wantErr(t, err, "channel binding")
}

// The relays interrupt a backend read with a deadline and then reuse the
// connection, and unblock a stuck write with a deadline before discarding
// it. Both have to work through TLS.
func TestDial_DeadlinesWorkThroughTLS(t *testing.T) {
	f := newFixture(t)
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.leaf), Password: testPassword})
	c, err := dial(t, newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil), srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	conn := c.NetConn()
	read := make(chan error, 1)
	go func() {
		var b [1]byte
		_, err := conn.Read(b[:])
		read <- err
	}()
	time.Sleep(20 * time.Millisecond)
	_ = conn.SetReadDeadline(time.Now())
	select {
	case err := <-read:
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatalf("read ended with %v, want a timeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a read deadline didn't interrupt a TLS read")
	}
	_ = conn.SetDeadline(time.Time{})
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("the connection isn't usable after an interrupted read: %v", err)
	}
}

// stalledTLSServer answers S, runs the handshake and then never reads again,
// like a backend that has stopped reading its socket.
func stalledTLSServer(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		close(done)
		_ = ln.Close()
	})
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		var req [8]byte
		if _, err := io.ReadFull(c, req[:]); err != nil || binary.BigEndian.Uint32(req[4:]) != sslRequestCode {
			return
		}
		if _, err := c.Write([]byte{'S'}); err != nil {
			return
		}
		if err := tls.Server(c, cfg).Handshake(); err != nil {
			return
		}
		<-done
	}()
	return ln.Addr().String()
}

// Closing a TLS backend that isn't reading mustn't wait the five seconds
// tls.Conn gives its close_notify.
func TestConn_CloseDoesNotWaitOnAStuckBackend(t *testing.T) {
	f := newFixture(t)
	addr := stalledTLSServer(t, serverTLS(t, f.leaf))
	d := newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := d.Connect(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	// Fill the socket buffers from underneath TLS, so the TLS connection
	// itself has seen no error and will try to send close_notify.
	tcp := conn.(tlsConn).NetConn()
	_ = tcp.SetWriteDeadline(time.Now().Add(300 * time.Millisecond))
	chunk := make([]byte, 64<<10)
	for {
		if _, err := tcp.Write(chunk); err != nil {
			break
		}
	}
	_ = tcp.SetWriteDeadline(time.Time{})
	start := time.Now()
	_ = conn.Close()
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("Close took %v", took)
	}
}

func TestDial_PlainDialerNeverSendsSSLRequest(t *testing.T) {
	srv := pgtest.Start(t, pgtest.Options{SSLAnswer: 'X', Password: testPassword})
	c, err := dial(t, NewDialer(DialerConfig{}), srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, encrypted := c.TLSState(); encrypted {
		t.Fatal("a dialer without TLS settings encrypted")
	}
}
