package proxy

import (
	"crypto/tls"
	"io"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

func TestTLS_PipelinedCleartextAfterSSLRequestIsNotInjected(t *testing.T) {
	// SSLRequest and a cleartext StartupMessage in one write, before S comes
	// back. The cleartext bytes have to land in the handshake and break it,
	// never be read as the first packet after TLS is up (the STARTTLS
	// injection behind CVE-2021-23214).
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeSession)
	conn := dialProxy(t, p.addr)
	if _, err := conn.Write(append(buildStartup(sslRequestCode, nil), startupMsg()...)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(conn, b[:]); err != nil {
		t.Fatal(err)
	}
	if b[0] != sslSupported {
		t.Fatalf("answer %q", b[0])
	}
	tc := tls.Client(conn, f.clientConfig())
	if err := tc.Handshake(); err == nil {
		_ = tc.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if n, _ := tc.Read(make([]byte, 64)); n > 0 {
			t.Fatal("the proxy answered an injected cleartext StartupMessage over TLS")
		}
	}
	expectDropped(t, conn)
	if strings.Contains(p.logs.String(), "tls negotiated") {
		t.Fatal("the handshake worked with injected bytes in front of it")
	}
	if !strings.Contains(scrapeMetrics(t, p.metrics), "pgpilot_client_tls_handshake_failures_total 1") {
		t.Error("the injection didn't fail the handshake")
	}
}

func TestTLS_JunkBeforeClientHello(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession)
	conn := dialProxy(t, p.addr)
	if _, err := conn.Write(append(buildStartup(sslRequestCode, nil), 0, 0, 0, 8, 0)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(conn, b[:]); err != nil {
		t.Fatal(err)
	}
	if err := tls.Client(conn, f.clientConfig()).Handshake(); err == nil {
		t.Fatal("handshake worked despite junk ahead of the ClientHello")
	}
}

// trickleConn sends the first bytes of every write one at a time, so the
// server sees a ClientHello arrive in pieces.
type trickleConn struct{ net.Conn }

func (c trickleConn) Write(p []byte) (int, error) {
	for i := range p {
		if _, err := c.Conn.Write(p[i : i+1]); err != nil {
			return i, err
		}
		if i < 16 {
			time.Sleep(2 * time.Millisecond)
		}
	}
	return len(p), nil
}

func TestTLS_DirectTLSFragmentedClientHello(t *testing.T) {
	// The byte pgpilot peeks at must be handed back exactly once, however
	// the rest of the ClientHello is split up.
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSRequire, config.ModeSession)
	cfg := f.clientConfig()
	cfg.NextProtos = []string{tlsconf.ALPN}
	tc := tls.Client(trickleConn{dialProxy(t, p.addr)}, cfg)
	if err := tc.Handshake(); err != nil {
		t.Fatalf("fragmented direct handshake: %v", err)
	}
	if err := startupAndAuth(tc); err != nil {
		t.Fatalf("startup: %v", err)
	}
}

func TestTLS_DirectTLSMinVersion(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "1.3").Config(), config.TLSRequire, config.ModeSession)
	cfg := f.clientConfig()
	cfg.NextProtos = []string{tlsconf.ALPN}
	cfg.MaxVersion = tls.VersionTLS12
	if err := tls.Client(dialProxy(t, p.addr), cfg).Handshake(); err == nil {
		t.Fatal("a TLS 1.2 direct client got through with min_version 1.3")
	}
}

func TestTLS_ReloadRaisesMinVersion(t *testing.T) {
	f := newTLSFixture(t)
	srv := f.server(t, false, "1.2")
	p := startTLSProxy(t, srv.Config(), config.TLSAllow, config.ModeSession)
	old := f.clientConfig()
	old.MaxVersion = tls.VersionTLS12
	if _, err := sslHandshake(t, p.addr, old); err != nil {
		t.Fatalf("TLS 1.2 before the reload: %v", err)
	}
	if err := srv.Reload(tlsconf.ServerSettings{CertFile: f.certFile, KeyFile: f.keyFile, MinVersion: "1.3"}); err != nil {
		t.Fatal(err)
	}
	if _, err := sslHandshake(t, p.addr, old); err == nil {
		t.Fatal("a TLS 1.2 client got through after a reload to min_version 1.3")
	}
}

func TestTLS_ResumptionAfterClientCARotation(t *testing.T) {
	// A client whose cert came from a CA that a reload dropped must not get
	// back in by resuming an old session.
	for _, maxV := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		f := newTLSFixture(t)
		srv := f.server(t, true, "")
		p := startTLSProxy(t, srv.Config(), config.TLSRequire, config.ModeSession)
		cfg := f.clientConfig()
		cfg.Certificates = []tls.Certificate{f.ca.Client(t, "pgpilot").TLSCertificate(t)}
		cfg.ClientSessionCache = tls.NewLRUClientSessionCache(4)
		cfg.MaxVersion = maxV
		for i := 0; i < 2; i++ {
			tc, err := sslHandshake(t, p.addr, cfg)
			if err != nil {
				t.Fatalf("%s connection %d: %v", tls.VersionName(maxV), i, err)
			}
			if err := startupAndAuth(tc); err != nil { // also reads a TLS 1.3 ticket
				t.Fatalf("auth: %v", err)
			}
			if tc.ConnectionState().DidResume {
				t.Errorf("%s: a session resumed with client certs required", tls.VersionName(maxV))
			}
			_ = tc.Close()
		}

		other := tlstest.WriteFile(t, f.dir, "ca2.crt", tlstest.NewCA(t, "rotated").PEM)
		if err := srv.Reload(tlsconf.ServerSettings{CertFile: f.certFile, KeyFile: f.keyFile, ClientCAFile: other}); err != nil {
			t.Fatal(err)
		}
		tc, err := sslHandshake(t, p.addr, cfg)
		if err == nil {
			err = startupAndAuth(tc)
		}
		if err == nil {
			t.Fatalf("%s: a cert from the dropped CA got in after rotation (resumed=%v)",
				tls.VersionName(maxV), tc.ConnectionState().DidResume)
		}
	}
}

func TestTLS_NoGoroutineLeakOnFailedHandshakes(t *testing.T) {
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, true, "1.3").Config(), config.TLSRequire, config.ModeSession)
	stranger := tlstest.NewCA(t, "stranger").Client(t, "x").TLSCertificate(t)
	attempt := func(i int) {
		switch i % 4 {
		case 0: // garbage after S
			c := dialProxy(t, p.addr)
			requestSSL(t, c, sslRequestCode)
			_, _ = c.Write([]byte("garbage-garbage-garbage"))
			_, _ = c.Read(make([]byte, 64))
			_ = c.Close()
		case 1: // client cert from another CA
			cfg := f.clientConfig()
			cfg.Certificates = []tls.Certificate{stranger}
			if tc, err := sslHandshake(t, p.addr, cfg); err == nil {
				_, _ = tc.Read(make([]byte, 1))
				_ = tc.Close()
			}
		case 2: // TLS version too old
			cfg := f.clientConfig()
			cfg.MaxVersion = tls.VersionTLS12
			_, _ = sslHandshake(t, p.addr, cfg)
		case 3: // direct TLS, no ALPN, no cert
			tc := tls.Client(dialProxy(t, p.addr), f.clientConfig())
			_ = tc.Handshake()
			_, _ = tc.Read(make([]byte, 1))
			_ = tc.Close()
		}
	}
	for i := 0; i < 8; i++ {
		attempt(i)
	}
	time.Sleep(300 * time.Millisecond)
	runtime.GC()
	base := runtime.NumGoroutine()
	for i := 0; i < 200; i++ {
		attempt(i)
	}
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > base+5 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base+5 {
		buf := make([]byte, 1<<20)
		t.Fatalf("goroutines %d -> %d\n%s", base, n, buf[:runtime.Stack(buf, true)])
	}
}
