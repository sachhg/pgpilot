//go:build integration

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/proxy"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// caInContainer is where the tests put their throwaway CA inside the primary
// container, for psql's sslrootcert.
const caInContainer = "/tmp/pgpilot-itest-ca.crt"

// startTLSProxy runs a session-pooling proxy with TLS in the given mode, using
// a cert for the given host names signed by ca. It listens on all interfaces
// so psql in the primary container can reach it through host.docker.internal.
func startTLSProxy(t *testing.T, ca *tlstest.CA, mode string, hosts ...string) (int, *metrics.Metrics) {
	t.Helper()
	dir := t.TempDir()
	leaf := ca.Server(t, hosts...)
	cfg := &config.Config{
		Listen:  "0.0.0.0:0",
		Primary: primaryHostPort,
		Users:   []config.User{{Name: pgUser, Password: pgPass}},
		Pool:    config.Pool{Mode: config.ModeSession},
		TLS: config.TLS{
			Mode:     mode,
			CertFile: tlstest.WriteFile(t, dir, "server.crt", leaf.CertPEM),
			KeyFile:  tlstest.WriteFile(t, dir, "server.key", leaf.KeyPEM),
		},
	}
	tlsSrv, err := tlsconf.NewServer(cfg.TLS.Settings())
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	mgr := backend.NewManager(cfg.Primary, map[string]string{pgUser: pgPass}, backendDialer(t),
		backend.PoolConfig{MaxSize: 5, AcquireTimeout: 5 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)

	m := metrics.New()
	srv, err := proxy.New(proxy.Config{
		ListenAddr: cfg.Listen,
		Users:      cfg,
		Manager:    mgr,
		Metrics:    m,
		TLS:        tlsSrv.Config(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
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
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("proxy Serve did not return after cancel")
		}
	})
	return addr.(*net.TCPAddr).Port, m
}

// copyCA writes the CA certificate into the primary container.
func copyCA(t *testing.T, compose string, ca *tlstest.CA) {
	t.Helper()
	cmd := exec.Command("docker", "compose", "-f", compose, "exec", "-T", "primary",
		"sh", "-c", "cat > "+caInContainer)
	cmd.Stdin = bytes.NewReader(ca.PEM)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("copy CA into the primary container: %v: %s", err, out)
	}
}

// runPsqlTLS runs one psql session from inside the primary container against
// the proxy at host.docker.internal:port, with the given libpq sslmode (and
// sslrootcert when rootCert is set).
func runPsqlTLS(compose string, port int, sslmode string, rootCert bool, cmds ...string) (string, error) {
	args := []string{
		"compose", "-f", compose, "exec", "-T",
		"-e", "PGPASSWORD=" + pgPass,
		"-e", "PGSSLMODE=" + sslmode,
	}
	if rootCert {
		args = append(args, "-e", "PGSSLROOTCERT="+caInContainer)
	}
	args = append(args, "primary",
		"psql", "-h", "host.docker.internal", "-p", strconv.Itoa(port), "-U", pgUser, "-d", pgDB, "-tAX")
	for _, c := range cmds {
		args = append(args, "-c", c)
	}
	cmd := exec.Command("docker", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}

func TestTLS_PsqlSSLModes(t *testing.T) {
	compose := requireCluster(t)
	ca := tlstest.NewCA(t, "pgpilot-itest-ca")
	copyCA(t, compose, ca)
	port, m := startTLSProxy(t, ca, config.TLSRequire, "host.docker.internal")

	for _, tc := range []struct {
		sslmode  string
		rootCert bool
	}{
		{"require", false},
		{"verify-ca", true},
		{"verify-full", true},
	} {
		t.Run(tc.sslmode, func(t *testing.T) {
			// \conninfo reports what libpq negotiated, and the query proves
			// SCRAM and the relay work over it.
			out, err := runPsqlTLS(compose, port, tc.sslmode, tc.rootCert,
				`\conninfo`, "SELECT count(*) FROM accounts")
			if err != nil {
				t.Fatalf("psql: %v", err)
			}
			if !strings.Contains(out, "SSL connection (protocol: TLSv1.3") {
				t.Errorf("psql didn't report a TLS 1.3 connection:\n%s", out)
			}
			direct, err := runPsqlOn(compose, "primary", "SELECT count(*) FROM accounts")
			if err != nil {
				t.Fatalf("direct: %v", err)
			}
			if lastLine(out) != direct {
				t.Errorf("count through the proxy = %q, direct = %q", lastLine(out), direct)
			}
		})
	}

	// sslmode=disable is turned away before auth.
	if _, err := runPsqlTLS(compose, port, "disable", false, "SELECT 1"); err == nil ||
		!strings.Contains(err.Error(), "requires TLS") {
		t.Errorf("sslmode=disable against require mode: err = %v, want a requires-TLS error", err)
	}

	rec := scrape(m)
	if !strings.Contains(rec, `pgpilot_client_tls_sessions_total{version="TLS 1.3"} 3`) {
		t.Errorf("want 3 TLS sessions in the metrics, got:\n%s", rec)
	}
}

func TestTLS_PsqlVerifyFullChecksTheHostName(t *testing.T) {
	compose := requireCluster(t)
	ca := tlstest.NewCA(t, "pgpilot-itest-ca")
	copyCA(t, compose, ca)
	// A cert from the trusted CA, but for a name psql isn't connecting to.
	port, _ := startTLSProxy(t, ca, config.TLSAllow, "somewhere-else.example")

	if _, err := runPsqlTLS(compose, port, "verify-full", true, "SELECT 1"); err == nil {
		t.Fatal("verify-full accepted a cert for another host name")
	}
	// verify-ca doesn't check the name, so it gets in.
	if out, err := runPsqlTLS(compose, port, "verify-ca", true, "SELECT 1"); err != nil || out != "1" {
		t.Fatalf("verify-ca: out = %q, err = %v", out, err)
	}
	// allow mode still takes cleartext.
	if out, err := runPsqlTLS(compose, port, "disable", false, "SELECT 1"); err != nil || out != "1" {
		t.Fatalf("sslmode=disable in allow mode: out = %q, err = %v", out, err)
	}
}

// scrape renders m in Prometheus text format.
func scrape(m *metrics.Metrics) string {
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}
