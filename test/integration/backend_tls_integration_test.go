//go:build integration

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/proxy"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// tlsUser can only log in over TLS: the dev cluster's pg_hba.conf has a
// hostssl rule for it and rejects it on hostnossl.
const (
	tlsUser = "pgpilot_tls"
	tlsPass = "pgpilot_tls"
)

// clusterCAFile copies the dev cluster's test CA out of the primary container
// and returns where it put it.
func clusterCAFile(t *testing.T) string {
	t.Helper()
	cmd := exec.Command("docker", "compose", "-f", composeFile(t), "exec", "-T", "primary", "cat", "/certs/ca.crt")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil || !bytes.Contains(out, []byte("BEGIN CERTIFICATE")) {
		t.Fatalf("read the cluster's test CA (a cluster from before backend TLS needs `make down && make up`): %v %s",
			err, strings.TrimSpace(stderr.String()))
	}
	return tlstest.WriteFile(t, t.TempDir(), "cluster-ca.crt", out)
}

func newBackendDialer(t *testing.T, set tlsconf.ClientSettings) *backend.Dialer {
	t.Helper()
	cc, err := tlsconf.BuildClientConfig(set)
	if err != nil {
		t.Fatalf("backend_tls: %v", err)
	}
	return backend.NewDialer(backend.DialerConfig{TLS: tlsconf.NewClient(cc)})
}

// backendDialer is what every proxy in this suite dials the cluster with:
// verify-full against the cluster's test CA. So the whole suite runs over
// backend TLS, with the cert checked.
func backendDialer(t *testing.T) *backend.Dialer {
	t.Helper()
	return newBackendDialer(t, tlsconf.ClientSettings{Mode: tlsconf.ModeVerifyFull, RootCertFile: clusterCAFile(t)})
}

// startUsersProxy runs a session-pooling proxy that knows both test users and
// dials the primary with dialer. It returns the proxy's address.
func startUsersProxy(t *testing.T, dialer *backend.Dialer) string {
	t.Helper()
	cfg := &config.Config{
		Listen:  "127.0.0.1:0",
		Primary: primaryHostPort,
		Users:   []config.User{{Name: pgUser, Password: pgPass}, {Name: tlsUser, Password: tlsPass}},
		Pool:    config.Pool{Mode: config.ModeSession},
	}
	mgr := backend.NewManager(cfg.Primary, map[string]string{pgUser: pgPass, tlsUser: tlsPass}, dialer,
		backend.PoolConfig{MaxSize: 4, AcquireTimeout: 5 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	srv, err := proxy.New(proxy.Config{
		ListenAddr: cfg.Listen, Users: cfg, Manager: mgr,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	addr, err := srv.Listen()
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return addr.String()
}

// backendSSL connects to the proxy at addr as user and asks Postgres whether
// the backend connection serving the session is encrypted.
func backendSSL(t *testing.T, addr, user, password string) (bool, error) {
	t.Helper()
	host, port, _ := net.SplitHostPort(addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable default_query_exec_mode=simple_protocol",
		host, port, user, password, pgDB))
	if err != nil {
		return false, err
	}
	defer func() { _ = c.Close(ctx) }()
	var ssl bool
	err = c.QueryRow(ctx, "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()").Scan(&ssl)
	return ssl, err
}

// The cluster only lets pgpilot_tls in over TLS, so a session as that role
// working through the proxy shows pgpilot dialed the backend with TLS, and
// pg_stat_ssl confirms it from the server's side.
func TestBackendTLS_ProxyReachesTheBackendOverTLS(t *testing.T) {
	requireCluster(t)
	addr := startUsersProxy(t, backendDialer(t))
	for _, user := range []struct{ name, pass string }{{tlsUser, tlsPass}, {pgUser, pgPass}} {
		ssl, err := backendSSL(t, addr, user.name, user.pass)
		if err != nil {
			t.Fatalf("%s through the proxy: %v", user.name, err)
		}
		if !ssl {
			t.Errorf("%s: pg_stat_ssl says the backend connection is cleartext", user.name)
		}
	}
}

// And the other way round: with backend_tls off, the hostssl-only role can't
// get in, which shows the rule above really bites.
func TestBackendTLS_DisableCantReachTheTLSOnlyRole(t *testing.T) {
	requireCluster(t)
	addr := startUsersProxy(t, newBackendDialer(t, tlsconf.ClientSettings{Mode: tlsconf.ModeDisable}))
	if _, err := backendSSL(t, addr, tlsUser, tlsPass); err == nil {
		t.Fatal("pgpilot_tls got in over a cleartext backend connection")
	}
	ssl, err := backendSSL(t, addr, pgUser, pgPass)
	if err != nil {
		t.Fatalf("%s: %v", pgUser, err)
	}
	if ssl {
		t.Error("pg_stat_ssl says encrypted with backend_tls disabled")
	}
}

// Every node serves TLS, and the verify modes check what they should against
// real Postgres certs.
func TestBackendTLS_VerifyModesAgainstTheCluster(t *testing.T) {
	requireCluster(t)
	caFile := clusterCAFile(t)
	dial := func(set tlsconf.ClientSettings, addr string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, err := newBackendDialer(t, set).Dial(ctx, addr, pgUser, pgPass, pgDB)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		row, err := c.QueryRow(ctx, "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
		if err != nil {
			return err
		}
		if len(row) != 1 || row[0] != "t" {
			return fmt.Errorf("pg_stat_ssl says %v", row)
		}
		return nil
	}

	full := tlsconf.ClientSettings{Mode: tlsconf.ModeVerifyFull, RootCertFile: caFile}
	for _, addr := range append([]string{primaryHostPort, "localhost:55432"}, replicaHostPorts...) {
		if err := dial(full, addr); err != nil {
			t.Errorf("verify-full to %s: %v", addr, err)
		}
	}

	wrongName := full
	wrongName.ServerName = "wrong.example.com"
	if err := dial(wrongName, primaryHostPort); err == nil || !strings.Contains(err.Error(), "wrong.example.com") {
		t.Errorf("verify-full with a name the cert doesn't have: err = %v", err)
	}
	wrongName.Mode = tlsconf.ModeVerifyCA
	if err := dial(wrongName, primaryHostPort); err != nil {
		t.Errorf("verify-ca should ignore the name: %v", err)
	}
	// The cluster's CA isn't in the system pool.
	if err := dial(tlsconf.ClientSettings{Mode: tlsconf.ModeVerifyFull}, primaryHostPort); err == nil {
		t.Error("verify-full against the system pool accepted the test CA")
	}
}
