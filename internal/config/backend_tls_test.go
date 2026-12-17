package config_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// backendTLSConfig returns a config file body with the given backend_tls
// section and primary address.
func backendTLSConfig(primary, section string) string {
	return fmt.Sprintf(`{
		"listen": "127.0.0.1:6432",
		"primary": %q,
		"replicas": ["replica1:5432"],
		"users": [{"name": "u", "password": "p"}],
		"backend_tls": %s
	}`, primary, section)
}

func TestLoad_BackendTLSDefaultsToPrefer(t *testing.T) {
	c, err := config.Load(writeConfig(t, `{
		"listen": "127.0.0.1:6432",
		"primary": "127.0.0.1:55432",
		"users": [{"name": "u", "password": "p"}]
	}`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.BackendTLS.Mode != tlsconf.ModePrefer || c.BackendTLS.MinVersion != "1.2" {
		t.Errorf("backend_tls = %q / %q, want prefer / 1.2", c.BackendTLS.Mode, c.BackendTLS.MinVersion)
	}
	cc := c.BackendTLS.ClientConfig()
	if cc == nil || cc.Mode() != tlsconf.ModePrefer {
		t.Fatalf("ClientConfig = %v, want a prefer config", cc)
	}
}

func TestLoad_BackendTLSVerifyFull(t *testing.T) {
	dir := t.TempDir()
	ca := tlstest.NewCA(t, "ca")
	client := ca.Client(t, "pgpilot")
	section := fmt.Sprintf(`{"mode": "verify-full", "root_cert_file": %q, "cert_file": %q, "key_file": %q, "min_version": "1.3"}`,
		tlstest.WriteFile(t, dir, "ca.crt", ca.PEM),
		tlstest.WriteFile(t, dir, "client.crt", client.CertPEM),
		tlstest.WriteFile(t, dir, "client.key", client.KeyPEM))
	c, err := config.Load(writeConfig(t, backendTLSConfig("db.example.com:5432", section)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	tc, err := c.BackendTLS.ClientConfig().ForAddr("db.example.com:5432")
	if err != nil {
		t.Fatal(err)
	}
	if tc.ServerName != "db.example.com" || len(tc.Certificates) != 1 || tc.RootCAs == nil {
		t.Errorf("tls config: name %q, %d certs, roots %v", tc.ServerName, len(tc.Certificates), tc.RootCAs != nil)
	}
}

func TestLoad_BackendTLSErrors(t *testing.T) {
	dir := t.TempDir()
	ca := tlstest.NewCA(t, "ca")
	client := ca.Client(t, "pgpilot")
	other := ca.Client(t, "other")
	caFile := tlstest.WriteFile(t, dir, "ca.crt", ca.PEM)
	certFile := tlstest.WriteFile(t, dir, "client.crt", client.CertPEM)
	otherKey := tlstest.WriteFile(t, dir, "other.key", other.KeyPEM)

	for _, tc := range []struct {
		name, primary, section, want string
	}{
		{"bad mode", "db:5432", `{"mode": "allow"}`, "backend_tls"},
		{"verify-ca without a CA", "db:5432", `{"mode": "verify-ca"}`, "needs root_cert_file"},
		{"missing CA", "db:5432", fmt.Sprintf(`{"mode": "verify-ca", "root_cert_file": %q}`, filepath.Join(dir, "nope")), "read CA file"},
		{"mismatched key", "db:5432", fmt.Sprintf(`{"cert_file": %q, "key_file": %q}`, certFile, otherKey), "load key pair"},
		{"CA in require", "db:5432", fmt.Sprintf(`{"mode": "require", "root_cert_file": %q}`, caFile), "verify-ca"},
		{"files with disable", "db:5432", fmt.Sprintf(`{"mode": "disable", "root_cert_file": %q}`, caFile), "do nothing"},
		{"old min version", "db:5432", `{"min_version": "1.0"}`, "min_version"},
		{"verify-full without a host", ":5432", fmt.Sprintf(`{"mode": "verify-full", "root_cert_file": %q}`, caFile), "server_name"},
		{"unknown field", "db:5432", `{"sslmode": "require"}`, "unknown field"},
	} {
		_, err := config.Load(writeConfig(t, backendTLSConfig(tc.primary, tc.section)))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one mentioning %q", tc.name, err, tc.want)
		}
	}

	// server_name fills in for an address without a host.
	section := fmt.Sprintf(`{"mode": "verify-full", "root_cert_file": %q, "server_name": "db.internal"}`, caFile)
	if _, err := config.Load(writeConfig(t, backendTLSConfig(":5432", section))); err != nil {
		t.Errorf("verify-full with server_name: %v", err)
	}
}

func TestLoad_BackendAuth(t *testing.T) {
	c, err := config.Load(writeConfig(t, backendTLSConfig("db:5432", `{}`)))
	if err != nil {
		t.Fatal(err)
	}
	if c.BackendAuth.AllowTrust {
		t.Error("allow_trust is on by default")
	}
	c, err = config.Load(writeConfig(t, `{
		"listen": "127.0.0.1:6432",
		"primary": "db:5432",
		"users": [{"name": "u", "password": "p"}],
		"backend_auth": {"allow_trust": true}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if !c.BackendAuth.AllowTrust {
		t.Error("backend_auth.allow_trust didn't load")
	}
}
