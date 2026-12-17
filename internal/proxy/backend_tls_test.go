package proxy

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/pgtest"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// startBackendTLSProxy runs a proxy in front of a fake Postgres that only
// takes TLS, dialing it with verify-full, and returns the proxy address and
// the fake.
func startBackendTLSProxy(t *testing.T, poolMode string) (string, *pgtest.Server) {
	t.Helper()
	ca := tlstest.NewCA(t, "backend-ca")
	leaf := ca.Server(t, "127.0.0.1")
	be := pgtest.Start(t, pgtest.Options{
		TLS:        &tls.Config{Certificates: []tls.Certificate{leaf.TLSCertificate(t)}},
		RequireTLS: true,
		Password:   fakePassword,
	})
	cc, err := tlsconf.BuildClientConfig(tlsconf.ClientSettings{
		Mode:         tlsconf.ModeVerifyFull,
		RootCertFile: tlstest.WriteFile(t, t.TempDir(), "ca.crt", ca.PEM),
	})
	if err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	dialer := backend.NewDialer(backend.DialerConfig{TLS: tlsconf.NewClient(cc), Observer: m, Logger: discardLogger()})
	cfg := &config.Config{
		Primary: be.Addr(),
		Users:   []config.User{{Name: fakeUser, Password: fakePassword}},
		Pool:    config.Pool{Mode: poolMode},
	}
	mgr := backend.NewManager(cfg.Primary, map[string]string{fakeUser: fakePassword}, dialer,
		backend.PoolConfig{MaxSize: 1, AcquireTimeout: 2 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	srv, err := New(Config{ListenAddr: "127.0.0.1:0", Users: cfg, Manager: mgr, Metrics: m, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := srv.Listen()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return addr.String(), be
}

// simpleQuery connects through the proxy with the simple protocol (all the
// fake speaks), runs one query and disconnects.
func simpleQuery(t *testing.T, addr string) {
	t.Helper()
	host, port, _ := net.SplitHostPort(addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable default_query_exec_mode=simple_protocol",
		host, port, fakeUser, fakePassword, fakeUser))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = c.Close(ctx) }()
	var a, b, d string
	if err := c.QueryRow(ctx, "SELECT now()").Scan(&a, &b, &d); err != nil {
		t.Fatalf("query: %v", err)
	}
}

// Sessions in a row share one TLS backend connection. Ending a session
// interrupts the backend read with a deadline and then resets and reuses the
// connection, so this checks that path works through a *tls.Conn.
func TestBackendTLS_PooledConnectionsAreReused(t *testing.T) {
	for _, mode := range []string{config.ModeSession, config.ModeTransaction} {
		t.Run(mode, func(t *testing.T) {
			addr, be := startBackendTLSProxy(t, mode)
			for i := 0; i < 3; i++ {
				simpleQuery(t, addr)
			}
			conns := be.Conns()
			if len(conns) != 1 {
				t.Fatalf("backend saw %d connections, want one reused over TLS", len(conns))
			}
			if !conns[0].TLS || !conns[0].Authenticated {
				t.Fatalf("backend connection %+v, want TLS and authenticated", conns[0])
			}
		})
	}
}
