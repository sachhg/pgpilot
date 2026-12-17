package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/registry"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// fakeBackends records the backend sets a reload hands it, and runs onCall
// at the moment of each one.
type fakeBackends struct {
	mu     sync.Mutex
	sets   [][]registry.Backend
	onCall func()
}

func (f *fakeBackends) Reconfigure(b []registry.Backend) {
	if f.onCall != nil {
		f.onCall()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sets = append(f.sets, b)
}

func (f *fakeBackends) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sets)
}

// serial runs a TLS handshake against cfg and returns the serial number of
// the certificate the server presented.
func serial(cfg *tls.Config, ca *tlstest.CA) (string, error) {
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	go func() { _ = tls.Server(b, cfg).Handshake() }()
	c := tls.Client(a, &tls.Config{RootCAs: ca.Pool(), ServerName: "localhost"})
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if err := c.Handshake(); err != nil {
		return "", err
	}
	return c.ConnectionState().PeerCertificates[0].SerialNumber.String(), nil
}

func servedSerial(t *testing.T, cfg *tls.Config, ca *tlstest.CA) string {
	t.Helper()
	s, err := serial(cfg, ca)
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	return s
}

func TestReloader_SIGHUPReloadsTheCertificate(t *testing.T) {
	ca := tlstest.NewCA(t, "test-ca")
	dir := t.TempDir()
	first := ca.Server(t, "localhost")
	certFile := tlstest.WriteFile(t, dir, "server.crt", first.CertPEM)
	keyFile := tlstest.WriteFile(t, dir, "server.key", first.KeyPEM)
	cfgPath := filepath.Join(dir, "pgpilot.json")
	body := fmt.Sprintf(`{
		"listen": "127.0.0.1:0",
		"primary": "127.0.0.1:5432",
		"users": [{"name": "u", "password": "p"}],
		"tls": {"cert_file": %q, "key_file": %q}
	}`, certFile, keyFile)
	if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	srv := tlsconf.NewServerFromConfig(cfg.TLS.ServerConfig()) // as main does
	tlsCfg := srv.Config()                                     // what the proxy holds for its whole life

	// TLS is swapped before the backends move: by the time Reconfigure runs,
	// the new cert is already what clients get.
	var servedAtReconfigure string
	backends := &fakeBackends{}
	backends.onCall = func() { servedAtReconfigure, _ = serial(tlsCfg, ca) }
	rl := &reloader{
		path: cfgPath, log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		backends: backends, tls: srv, tlsMode: cfg.TLS.Mode,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hup := make(chan os.Signal, 1)
	go rl.run(ctx, hup)

	if got := servedSerial(t, tlsCfg, ca); got != first.Cert.SerialNumber.String() {
		t.Fatalf("served %s, want the first cert", got)
	}

	// Rotate the cert on disk and send SIGHUP.
	second := ca.Server(t, "localhost")
	tlstest.WriteFile(t, dir, "server.crt", second.CertPEM)
	tlstest.WriteFile(t, dir, "server.key", second.KeyPEM)
	hup <- syscall.SIGHUP
	waitUntil(t, func() bool { return backends.count() == 1 })
	waitUntil(t, func() bool { return servedSerial(t, tlsCfg, ca) == second.Cert.SerialNumber.String() })

	if servedAtReconfigure != second.Cert.SerialNumber.String() {
		t.Errorf("backends moved while the old cert was still served")
	}

	// A half-written rotation (the key doesn't match) fails the whole reload:
	// neither the cert nor the backends change. reload runs synchronously
	// here, so there's no waiting on a goroutine to find out.
	third := ca.Server(t, "localhost")
	tlstest.WriteFile(t, dir, "server.crt", third.CertPEM)
	rl.reload()
	if backends.count() != 1 {
		t.Fatal("a reload with a broken key pair still reconfigured the backends")
	}
	if got := servedSerial(t, tlsCfg, ca); got != second.Cert.SerialNumber.String() {
		t.Fatalf("served %s after a broken reload, want the second cert", got)
	}
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
