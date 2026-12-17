package tlsconf

import (
	"crypto/tls"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// handshake runs a TLS handshake between srv and a client using clientCfg over
// loopback TCP (a net.Pipe has no buffer, so a server alert nobody reads would
// block), and returns the client's view of the connection.
func handshake(t *testing.T, srv *tls.Config, clientCfg *tls.Config) (tls.ConnectionState, error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	_ = a.SetDeadline(time.Now().Add(5 * time.Second))
	_ = b.SetDeadline(time.Now().Add(5 * time.Second))

	srvErr := make(chan error, 1)
	go func() {
		s := tls.Server(b, srv)
		err := s.Handshake()
		if err != nil {
			_ = b.Close() // let the client see it
		}
		srvErr <- err
	}()
	c := tls.Client(a, clientCfg)
	err = c.Handshake()
	if err == nil {
		// TLS 1.3 sends the client's certificate after the client thinks it's
		// done, so wait for the server's verdict too.
		err = <-srvErr
	}
	return c.ConnectionState(), err
}

func writeLeaf(t *testing.T, dir, prefix string, leaf tlstest.Leaf) (certFile, keyFile string) {
	t.Helper()
	return tlstest.WriteFile(t, dir, prefix+".crt", leaf.CertPEM), tlstest.WriteFile(t, dir, prefix+".key", leaf.KeyPEM)
}

func TestNewServer_ServesCertAndALPN(t *testing.T) {
	ca := tlstest.NewCA(t, "test-ca")
	dir := t.TempDir()
	cert, key := writeLeaf(t, dir, "server", ca.Server(t, "localhost"))
	srv, err := NewServer(ServerSettings{CertFile: cert, KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	st, err := handshake(t, srv.Config(), &tls.Config{
		RootCAs: ca.Pool(), ServerName: "localhost", NextProtos: []string{ALPN},
	})
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if st.NegotiatedProtocol != ALPN {
		t.Errorf("ALPN = %q, want %q", st.NegotiatedProtocol, ALPN)
	}
}

func TestNewServer_RejectsBadFiles(t *testing.T) {
	ca := tlstest.NewCA(t, "test-ca")
	dir := t.TempDir()
	cert, key := writeLeaf(t, dir, "a", ca.Server(t, "localhost"))
	_, otherKey := writeLeaf(t, dir, "b", ca.Server(t, "localhost"))
	garbage := tlstest.WriteFile(t, dir, "garbage.pem", []byte("not a cert"))

	cases := map[string]ServerSettings{
		"missing cert":     {CertFile: dir + "/nope.crt", KeyFile: key},
		"missing key":      {CertFile: cert, KeyFile: dir + "/nope.key"},
		"no key file":      {CertFile: cert},
		"mismatched key":   {CertFile: cert, KeyFile: otherKey},
		"garbage CA":       {CertFile: cert, KeyFile: key, ClientCAFile: garbage},
		"missing CA":       {CertFile: cert, KeyFile: key, ClientCAFile: dir + "/nope-ca.crt"},
		"bad min version":  {CertFile: cert, KeyFile: key, MinVersion: "1.1"},
		"word min version": {CertFile: cert, KeyFile: key, MinVersion: "tls12"},
	}
	for name, set := range cases {
		if _, err := NewServer(set); err == nil {
			t.Errorf("%s: NewServer accepted it", name)
		}
	}
}

func TestServer_MinVersion(t *testing.T) {
	ca := tlstest.NewCA(t, "test-ca")
	dir := t.TempDir()
	cert, key := writeLeaf(t, dir, "server", ca.Server(t, "localhost"))
	srv, err := NewServer(ServerSettings{CertFile: cert, KeyFile: key, MinVersion: "1.3"})
	if err != nil {
		t.Fatal(err)
	}
	client := &tls.Config{RootCAs: ca.Pool(), ServerName: "localhost", MaxVersion: tls.VersionTLS12}
	if _, err := handshake(t, srv.Config(), client); err == nil {
		t.Fatal("a TLS 1.2 client got through with min_version 1.3")
	}
	client.MaxVersion = tls.VersionTLS13
	st, err := handshake(t, srv.Config(), client)
	if err != nil {
		t.Fatalf("TLS 1.3 handshake: %v", err)
	}
	if st.Version != tls.VersionTLS13 {
		t.Errorf("version = %x, want TLS 1.3", st.Version)
	}
}

func TestServer_ClientCA(t *testing.T) {
	ca := tlstest.NewCA(t, "test-ca")
	other := tlstest.NewCA(t, "other-ca")
	dir := t.TempDir()
	cert, key := writeLeaf(t, dir, "server", ca.Server(t, "localhost"))
	caFile := tlstest.WriteFile(t, dir, "ca.crt", ca.PEM)
	srv, err := NewServer(ServerSettings{CertFile: cert, KeyFile: key, ClientCAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	client := func(certs ...tls.Certificate) *tls.Config {
		return &tls.Config{RootCAs: ca.Pool(), ServerName: "localhost", Certificates: certs}
	}

	if _, err := handshake(t, srv.Config(), client(ca.Client(t, "pgpilot").TLSCertificate(t))); err != nil {
		t.Fatalf("good client cert rejected: %v", err)
	}
	if _, err := handshake(t, srv.Config(), client()); err == nil {
		t.Error("client without a certificate got through")
	}
	if _, err := handshake(t, srv.Config(), client(other.Client(t, "pgpilot").TLSCertificate(t))); err == nil {
		t.Error("client with a certificate from another CA got through")
	}
}

func TestServer_ReloadSwapsCertAndKeepsOldOnError(t *testing.T) {
	ca := tlstest.NewCA(t, "test-ca")
	dir := t.TempDir()
	first := ca.Server(t, "localhost")
	cert, key := writeLeaf(t, dir, "server", first)
	srv, err := NewServer(ServerSettings{CertFile: cert, KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	cfg := srv.Config() // taken once, like the proxy does
	client := &tls.Config{RootCAs: ca.Pool(), ServerName: "localhost"}
	served := func() string {
		t.Helper()
		st, err := handshake(t, cfg, client)
		if err != nil {
			t.Fatalf("handshake: %v", err)
		}
		return st.PeerCertificates[0].SerialNumber.String()
	}
	if got := served(); got != first.Cert.SerialNumber.String() {
		t.Fatalf("served %s, want the first cert", got)
	}

	second := ca.Server(t, "localhost")
	writeLeaf(t, dir, "server", second)
	if err := srv.Reload(ServerSettings{CertFile: cert, KeyFile: key}); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if got := served(); got != second.Cert.SerialNumber.String() {
		t.Fatalf("served %s after reload, want the second cert", got)
	}

	// A broken reload leaves the working cert in place.
	tlstest.WriteFile(t, dir, "server.key", []byte("broken"))
	err = srv.Reload(ServerSettings{CertFile: cert, KeyFile: key})
	if err == nil || !strings.Contains(err.Error(), "key pair") {
		t.Fatalf("reload with a broken key: err = %v, want a key pair error", err)
	}
	if got := served(); got != second.Cert.SerialNumber.String() {
		t.Fatalf("served %s after a failed reload, want the second cert still", got)
	}
}

// resumes connects twice with one session cache and reports whether the
// second connection resumed the first one's session.
func resumes(t *testing.T, srv *tls.Config, client *tls.Config) bool {
	t.Helper()
	client.ClientSessionCache = tls.NewLRUClientSessionCache(4)
	var resumed bool
	for i := 0; i < 2; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s := tls.Server(c, srv)
			if s.Handshake() == nil {
				_, _ = s.Write([]byte{1}) // a TLS 1.3 ticket goes out before this
			}
			_ = s.Close()
		}()
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		tc := tls.Client(c, client)
		// Read can return the byte along with io.EOF when close_notify is
		// already buffered behind it, so look at n.
		if n, err := tc.Read(make([]byte, 1)); n != 1 {
			t.Fatalf("connection %d: %v", i, err)
		}
		resumed = tc.ConnectionState().DidResume
		_ = tc.Close()
		_ = ln.Close()
	}
	return resumed
}

func TestServer_NoSessionResumptionWithClientCA(t *testing.T) {
	ca := tlstest.NewCA(t, "test-ca")
	dir := t.TempDir()
	cert, key := writeLeaf(t, dir, "server", ca.Server(t, "localhost"))
	caFile := tlstest.WriteFile(t, dir, "ca.crt", ca.PEM)
	clientCert := ca.Client(t, "pgpilot").TLSCertificate(t)

	for _, v := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		client := func() *tls.Config {
			return &tls.Config{RootCAs: ca.Pool(), ServerName: "localhost", MaxVersion: v,
				Certificates: []tls.Certificate{clientCert}}
		}
		plain, err := NewServer(ServerSettings{CertFile: cert, KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		if !resumes(t, plain.Config(), client()) {
			t.Fatalf("%s: no resumption even without mTLS, so this test proves nothing", tls.VersionName(v))
		}
		mtls, err := NewServer(ServerSettings{CertFile: cert, KeyFile: key, ClientCAFile: caFile})
		if err != nil {
			t.Fatal(err)
		}
		if resumes(t, mtls.Config(), client()) {
			t.Errorf("%s: a session resumed with mTLS on, skipping the client cert check", tls.VersionName(v))
		}
	}
}
