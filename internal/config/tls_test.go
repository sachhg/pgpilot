package config_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// tlsConfig returns a config file body with the given tls section.
func tlsConfig(tlsSection string) string {
	return fmt.Sprintf(`{
		"listen": "127.0.0.1:6432",
		"primary": "127.0.0.1:55432",
		"users": [{"name": "u", "password": "p"}],
		"tls": %s
	}`, tlsSection)
}

type tlsFiles struct{ cert, key, ca, otherKey string }

func writeTLSFiles(t *testing.T) tlsFiles {
	t.Helper()
	dir := t.TempDir()
	ca := tlstest.NewCA(t, "test-ca")
	leaf := ca.Server(t, "localhost")
	other := ca.Server(t, "localhost")
	return tlsFiles{
		cert:     tlstest.WriteFile(t, dir, "server.crt", leaf.CertPEM),
		key:      tlstest.WriteFile(t, dir, "server.key", leaf.KeyPEM),
		ca:       tlstest.WriteFile(t, dir, "ca.crt", ca.PEM),
		otherKey: tlstest.WriteFile(t, dir, "other.key", other.KeyPEM),
	}
}

func TestLoad_TLSDefaults(t *testing.T) {
	c, err := config.Load(writeConfig(t, tlsConfig(`{}`)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.TLS.Mode != config.TLSDisable {
		t.Errorf("mode without a cert = %q, want %q", c.TLS.Mode, config.TLSDisable)
	}
	if c.TLS.MinVersion != "1.2" {
		t.Errorf("min_version = %q, want 1.2", c.TLS.MinVersion)
	}

	f := writeTLSFiles(t)
	c, err = config.Load(writeConfig(t, tlsConfig(fmt.Sprintf(`{"cert_file": %q, "key_file": %q}`, f.cert, f.key))))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.TLS.Mode != config.TLSAllow {
		t.Errorf("mode with a cert = %q, want %q", c.TLS.Mode, config.TLSAllow)
	}
	if c.TLS.ServerConfig() == nil {
		t.Error("ServerConfig is nil with TLS on")
	}

	// A client CA with no mode means require, so cleartext clients can't
	// skip the certificate check.
	c, err = config.Load(writeConfig(t, tlsConfig(fmt.Sprintf(
		`{"cert_file": %q, "key_file": %q, "client_ca_file": %q}`, f.cert, f.key, f.ca))))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.TLS.Mode != config.TLSRequire {
		t.Errorf("mode with a client CA = %q, want %q", c.TLS.Mode, config.TLSRequire)
	}

	// An explicit disable keeps TLS off even with files named.
	c, err = config.Load(writeConfig(t, tlsConfig(fmt.Sprintf(
		`{"mode": "disable", "cert_file": %q, "key_file": %q}`, f.cert, f.key))))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.TLS.Mode != config.TLSDisable || c.TLS.ServerConfig() != nil {
		t.Errorf("explicit disable: mode %q, server config %v", c.TLS.Mode, c.TLS.ServerConfig())
	}
}

func TestLoad_AuthenticationTimeout(t *testing.T) {
	c, err := config.Load(writeConfig(t, tlsConfig(`{}`)))
	if err != nil {
		t.Fatal(err)
	}
	if c.AuthenticationTimeout.Std() != 60*time.Second {
		t.Errorf("default authentication_timeout = %v, want 60s", c.AuthenticationTimeout.Std())
	}
	body := `{"listen": "x:1", "primary": "y:2", "users": [{"name": "u", "password": "p"}], "authentication_timeout": "5s"}`
	if c, err = config.Load(writeConfig(t, body)); err != nil {
		t.Fatal(err)
	}
	if c.AuthenticationTimeout.Std() != 5*time.Second {
		t.Errorf("authentication_timeout = %v, want 5s", c.AuthenticationTimeout.Std())
	}
	body = `{"listen": "x:1", "primary": "y:2", "users": [{"name": "u", "password": "p"}], "authentication_timeout": "-1s"}`
	if _, err := config.Load(writeConfig(t, body)); err == nil {
		t.Error("negative authentication_timeout accepted")
	}
}

func TestLoad_TLSValid(t *testing.T) {
	f := writeTLSFiles(t)
	c, err := config.Load(writeConfig(t, tlsConfig(fmt.Sprintf(
		`{"mode": "require", "cert_file": %q, "key_file": %q, "client_ca_file": %q, "min_version": "1.3"}`,
		f.cert, f.key, f.ca))))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.TLS.Mode != config.TLSRequire || c.TLS.ClientCAFile != f.ca || c.TLS.MinVersion != "1.3" {
		t.Errorf("tls = %+v", c.TLS)
	}
}

func TestLoad_TLSInvalid(t *testing.T) {
	f := writeTLSFiles(t)
	cases := map[string]struct{ section, wantErr string }{
		"require without a cert": {`{"mode": "require"}`, "cert_file and tls.key_file are both required"},
		"allow without a cert":   {`{"mode": "allow"}`, "cert_file and tls.key_file are both required"},
		"cert without a key":     {fmt.Sprintf(`{"cert_file": %q}`, f.cert), "cert_file and tls.key_file are both required"},
		"unknown mode":           {fmt.Sprintf(`{"mode": "prefer", "cert_file": %q, "key_file": %q}`, f.cert, f.key), "tls.mode"},
		"unreadable cert":        {fmt.Sprintf(`{"cert_file": "/nonexistent/server.crt", "key_file": %q}`, f.key), "key pair"},
		"mismatched key":         {fmt.Sprintf(`{"cert_file": %q, "key_file": %q}`, f.cert, f.otherKey), "key pair"},
		"unreadable client CA":   {fmt.Sprintf(`{"cert_file": %q, "key_file": %q, "client_ca_file": "/nonexistent/ca.crt"}`, f.cert, f.key), "CA file"},
		"old min_version":        {fmt.Sprintf(`{"cert_file": %q, "key_file": %q, "min_version": "1.0"}`, f.cert, f.key), "min_version"},
		"client CA with allow":   {fmt.Sprintf(`{"mode": "allow", "cert_file": %q, "key_file": %q, "client_ca_file": %q}`, f.cert, f.key, f.ca), "client_ca_file needs tls.mode"},
		// Settings without a cert must not quietly turn TLS off.
		"key and CA, no cert": {fmt.Sprintf(`{"key_file": %q, "client_ca_file": %q, "min_version": "1.3"}`, f.key, f.ca), "both required"},
		"only min_version":    {`{"min_version": "1.3"}`, "both required"},
		// min_version is checked even with TLS off.
		"bad min_version, disabled": {`{"mode": "disable", "min_version": "1.0"}`, "min_version"},
	}
	for name, tc := range cases {
		_, err := config.Load(writeConfig(t, tlsConfig(tc.section)))
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: err = %v, want one mentioning %q", name, err, tc.wantErr)
		}
	}
}
