package backend

import (
	"context"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/pgtest"
	"github.com/sachhg/pgpilot/internal/tlsconf"
)

// reloadable sets up a pool against a server that offers TLS but also takes
// cleartext, with backend_tls starting at disable. It returns the manager,
// the settings holder a reload swaps, and the server.
func reloadable(t *testing.T, f *fixture) (*Manager, *tlsconf.Client, *pgtest.Server) {
	t.Helper()
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.leaf), Password: testPassword})
	plain, err := tlsconf.BuildClientConfig(tlsconf.ClientSettings{Mode: tlsconf.ModeDisable})
	if err != nil {
		t.Fatal(err)
	}
	client := tlsconf.NewClient(plain)
	m := NewManager(srv.Addr(), map[string]string{"u": testPassword}, NewDialer(DialerConfig{TLS: client}),
		PoolConfig{MaxSize: 2, AcquireTimeout: 2 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(m.Close)
	return m, client, srv
}

func acquire(t *testing.T, m *Manager) *Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := m.Acquire(ctx, "u", "db")
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	return c
}

func strictSettings(t *testing.T, f *fixture) *tlsconf.ClientConfig {
	t.Helper()
	cc, err := tlsconf.BuildClientConfig(f.settings(tlsconf.ModeVerifyFull))
	if err != nil {
		t.Fatal(err)
	}
	return cc
}

// After a reload to stricter settings, an idle connection dialed under the
// old ones isn't handed out again.
func TestManager_StricterReloadRetiresIdleConnections(t *testing.T) {
	f := newFixture(t)
	m, client, srv := reloadable(t, f)
	old := acquire(t, m)
	if _, enc := old.TLSState(); enc {
		t.Fatal("dialed with TLS under disable")
	}
	m.Release("u", "db", old)

	if !client.Swap(strictSettings(t, f)) {
		t.Fatal("Swap didn't see a change")
	}
	c := acquire(t, m)
	defer m.Release("u", "db", c)
	if c == old {
		t.Fatal("the pool handed out the connection dialed under disable")
	}
	if _, enc := c.TLSState(); !enc {
		t.Fatal("the new connection isn't encrypted")
	}
	if n := len(srv.Conns()); n != 2 {
		t.Fatalf("server saw %d connections, want 2", n)
	}
}

// A connection a session holds across a reload keeps working, so a
// transaction finishes where it started, and is retired when it's handed
// back.
func TestManager_HeldConnectionRetiresOnRelease(t *testing.T) {
	f := newFixture(t)
	m, client, _ := reloadable(t, f)
	held := acquire(t, m)
	client.Swap(strictSettings(t, f))

	if !held.Stale() {
		t.Fatal("a connection dialed before the reload isn't stale")
	}
	if err := held.Ping(context.Background()); err != nil {
		t.Fatalf("the held connection stopped working after the reload: %v", err)
	}
	m.Release("u", "db", held)
	if st := m.StatsByAddr(); len(st) != 1 || st[0].Idle != 0 || st[0].InUse != 0 {
		t.Fatalf("pool after releasing a stale connection: %+v, want it closed", st)
	}
	c := acquire(t, m)
	defer m.Release("u", "db", c)
	if c.Stale() {
		t.Fatal("a fresh connection is stale")
	}
}

// A reload that leaves backend_tls alone (to move replicas, say) keeps the
// pool as it is.
func TestManager_UnchangedReloadKeepsConnections(t *testing.T) {
	f := newFixture(t)
	m, client, _ := reloadable(t, f)
	c := acquire(t, m)
	m.Release("u", "db", c)
	same, err := tlsconf.BuildClientConfig(tlsconf.ClientSettings{Mode: tlsconf.ModeDisable})
	if err != nil {
		t.Fatal(err)
	}
	if client.Swap(same) {
		t.Fatal("Swap saw a change between two identical configs")
	}
	again := acquire(t, m)
	defer m.Release("u", "db", again)
	if again != c {
		t.Fatal("an unchanged reload threw away a pooled connection")
	}
}

// The case the review found: a cleartext connection from prefer (a server,
// or someone in the middle, said N) must not survive a reload to
// verify-full. Here the server only does cleartext, so after the reload
// there's no connection to be had at all.
func TestManager_StricterReloadDropsCleartextFromPrefer(t *testing.T) {
	f := newFixture(t)
	plain := pgtest.Start(t, pgtest.Options{SSLAnswer: 'N', Password: testPassword})
	cc, err := tlsconf.BuildClientConfig(tlsconf.ClientSettings{Mode: tlsconf.ModePrefer})
	if err != nil {
		t.Fatal(err)
	}
	client := tlsconf.NewClient(cc)
	m := NewManager(plain.Addr(), map[string]string{"u": testPassword}, NewDialer(DialerConfig{TLS: client}),
		PoolConfig{MaxSize: 2, AcquireTimeout: time.Second, IdleTimeout: time.Minute})
	defer m.Close()
	m.Release("u", "db", acquire(t, m))

	client.Swap(strictSettings(t, f))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if c, err := m.Acquire(ctx, "u", "db"); err == nil {
		_, enc := c.TLSState()
		m.Release("u", "db", c)
		t.Fatalf("after a reload to verify-full, Acquire still handed out a connection (encrypted %v)", enc)
	}
}
