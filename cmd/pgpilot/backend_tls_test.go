package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/pgtest"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

const pgtestPassword = "p"

// tlsOnlyBackend starts a fake Postgres that refuses a cleartext startup
// packet, serving a cert from ca.
func tlsOnlyBackend(t *testing.T, ca *tlstest.CA) *pgtest.Server {
	t.Helper()
	leaf := ca.Server(t, "localhost", "127.0.0.1")
	return pgtest.Start(t, pgtest.Options{
		TLS:        &tls.Config{Certificates: []tls.Certificate{leaf.TLSCertificate(t)}},
		RequireTLS: true,
		Password:   pgtestPassword,
	})
}

// writeBackendConfig writes a config whose primary and replica are the given
// servers, with the given backend_tls section, and returns its path.
func writeBackendConfig(t *testing.T, path, primary, replica, backendTLS string) {
	t.Helper()
	body := fmt.Sprintf(`{
		"listen": "127.0.0.1:0",
		"primary": %q,
		"replicas": [%q],
		"users": [{"name": "u", "password": %q}],
		"health": {"interval": "20ms"},
		"backend_tls": %s
	}`, primary, replica, pgtestPassword, backendTLS)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

type tlsCounter struct {
	mu       sync.Mutex
	byTLS    map[string]int
	failures int
}

func (c *tlsCounter) BackendConnection(_, version string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byTLS[version]++
}

func (c *tlsCounter) BackendTLSFailed(string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failures++
}

// TestBackends_EveryConnectionUsesBackendTLS wires the pool manager and the
// health poller the way main does, against backends that only take TLS. A
// dial path that went around the shared Dialer would show up as a cleartext
// startup packet (and a backend that never turns healthy).
func TestBackends_EveryConnectionUsesBackendTLS(t *testing.T) {
	ca := tlstest.NewCA(t, "backend-ca")
	primary, replica := tlsOnlyBackend(t, ca), tlsOnlyBackend(t, ca)
	dir := t.TempDir()
	caFile := tlstest.WriteFile(t, dir, "ca.crt", ca.PEM)
	path := filepath.Join(dir, "pgpilot.json")
	writeBackendConfig(t, path, primary.Addr(), replica.Addr(),
		fmt.Sprintf(`{"mode": "verify-full", "root_cert_file": %q}`, caFile))
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}

	counter := &tlsCounter{byTLS: map[string]int{}}
	bs := newBackends(cfg, counter, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer bs.mgr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		bs.reg.Wait()
	}()
	bs.reg.Start(ctx, backendsFrom(cfg))

	// Pooled connections, to the primary and to a replica, as reads and
	// writes (and fence queries, which run on them) would take.
	for _, addr := range []string{primary.Addr(), replica.Addr()} {
		actx, acancel := context.WithTimeout(ctx, 5*time.Second)
		c, err := bs.mgr.AcquireAt(actx, "u", "u", addr)
		acancel()
		if err != nil {
			t.Fatalf("acquire %s: %v", addr, err)
		}
		if _, encrypted := c.TLSState(); !encrypted {
			t.Fatalf("pooled connection to %s isn't encrypted", addr)
		}
		bs.mgr.DiscardAt("u", "u", addr, c)
	}

	// Health and lag polls.
	waitUntil(t, func() bool {
		snap := bs.reg.Snapshot()
		for _, st := range snap {
			if !st.Healthy {
				return false
			}
		}
		return len(snap) == 2
	})

	for name, srv := range map[string]*pgtest.Server{"primary": primary, "replica": replica} {
		conns := srv.Conns()
		if len(conns) < 2 {
			t.Errorf("%s saw %d connections, want a pooled one and a health poll", name, len(conns))
		}
		for _, c := range conns {
			if !c.TLS || !c.Authenticated {
				t.Errorf("%s: a connection came in without TLS: %+v", name, c)
			}
		}
	}
	counter.mu.Lock()
	defer counter.mu.Unlock()
	if counter.byTLS["none"] != 0 || counter.failures != 0 || len(counter.byTLS) == 0 {
		t.Errorf("connection counts = %v with %d failures, want TLS only", counter.byTLS, counter.failures)
	}
}

// A SIGHUP that rotates backend_tls.root_cert_file reaches the next pooled
// connection, and a mode change goes through too (it's safe to apply to new
// connections, unlike the client side).
func TestReloader_SwapsBackendTLS(t *testing.T) {
	oldCA, newCA := tlstest.NewCA(t, "old-ca"), tlstest.NewCA(t, "new-ca")
	primary := tlsOnlyBackend(t, newCA)
	dir := t.TempDir()
	caFile := tlstest.WriteFile(t, dir, "ca.crt", oldCA.PEM)
	path := filepath.Join(dir, "pgpilot.json")
	section := fmt.Sprintf(`{"mode": "verify-full", "root_cert_file": %q}`, caFile)
	writeBackendConfig(t, path, primary.Addr(), primary.Addr(), section)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	bs := newBackends(cfg, nil, log)
	defer bs.mgr.Close()
	rl := &reloader{path: path, log: log, backends: &fakeBackends{}, tlsMode: cfg.TLS.Mode, backendTLS: bs.tls}

	acquire := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := bs.mgr.Acquire(ctx, "u", "u")
		if err == nil {
			bs.mgr.Discard("u", "u", c)
		}
		return err
	}
	if err := acquire(); err == nil {
		t.Fatal("connected to a backend whose cert isn't from the configured CA")
	}

	tlstest.WriteFile(t, dir, "ca.crt", newCA.PEM)
	rl.reload()
	if err := acquire(); err != nil {
		t.Fatalf("acquire after rotating the CA: %v", err)
	}

	writeBackendConfig(t, path, primary.Addr(), primary.Addr(), `{"mode": "require"}`)
	rl.reload()
	if got := bs.tls.Current().Mode(); got != "require" {
		t.Fatalf("backend_tls.mode after reload = %q, want require", got)
	}
	if err := acquire(); err != nil {
		t.Fatalf("acquire after switching to require: %v", err)
	}

	// A reload that doesn't load leaves the settings alone.
	writeBackendConfig(t, path, primary.Addr(), primary.Addr(), `{"mode": "verify-everything"}`)
	rl.reload()
	if got := bs.tls.Current().Mode(); got != "require" {
		t.Fatalf("a broken reload changed backend_tls.mode to %q", got)
	}
}

// The health poller holds one connection across polls. A reload that
// changes backend_tls makes it dial again under the new settings.
func TestReloader_HealthPollerRedialsAfterBackendTLSChange(t *testing.T) {
	ca := tlstest.NewCA(t, "backend-ca")
	primary := tlsOnlyBackend(t, ca)
	dir := t.TempDir()
	path := filepath.Join(dir, "pgpilot.json")
	writeBackendConfig(t, path, primary.Addr(), primary.Addr(), `{"mode": "require"}`)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Replicas = nil
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	bs := newBackends(cfg, nil, log)
	defer bs.mgr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		bs.reg.Wait()
	}()
	bs.reg.Start(ctx, backendsFrom(cfg))
	waitUntil(t, func() bool { return len(primary.Conns()) == 1 && bs.reg.Snapshot()[0].Healthy })
	time.Sleep(100 * time.Millisecond) // a few polls, all on that one connection
	if n := len(primary.Conns()); n != 1 {
		t.Fatalf("the poller opened %d connections before the reload, want 1", n)
	}

	caFile := tlstest.WriteFile(t, dir, "ca.crt", ca.PEM)
	writeBackendConfig(t, path, primary.Addr(), primary.Addr(),
		fmt.Sprintf(`{"mode": "verify-full", "root_cert_file": %q}`, caFile))
	rl := &reloader{path: path, log: log, backends: &fakeBackends{}, tlsMode: cfg.TLS.Mode, backendTLS: bs.tls}
	rl.reload()
	waitUntil(t, func() bool { return len(primary.Conns()) == 2 })
	if !bs.reg.Snapshot()[0].Healthy {
		t.Fatal("the redial marked the backend unhealthy")
	}
}
