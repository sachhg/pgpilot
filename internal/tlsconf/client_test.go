package tlsconf

import (
	"crypto/tls"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

func TestBuildClientConfig_Defaults(t *testing.T) {
	cfg, err := BuildClientConfig(ClientSettings{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode() != ModePrefer || !cfg.WantsTLS() || cfg.NeedsTLS() {
		t.Fatalf("default mode = %q (wants %v, needs %v), want prefer", cfg.Mode(), cfg.WantsTLS(), cfg.NeedsTLS())
	}
	tc, err := cfg.ForAddr("db.example.com:5432")
	if err != nil {
		t.Fatal(err)
	}
	if tc.MinVersion != tls.VersionTLS12 {
		t.Errorf("min version = %x, want TLS 1.2", tc.MinVersion)
	}
	if tc.ServerName != "db.example.com" {
		t.Errorf("ServerName = %q, want the host from the address", tc.ServerName)
	}
	if len(tc.NextProtos) != 1 || tc.NextProtos[0] != ALPN {
		t.Errorf("NextProtos = %v, want [%s]", tc.NextProtos, ALPN)
	}
}

func TestBuildClientConfig_ModeFlags(t *testing.T) {
	ca := tlstest.NewCA(t, "ca")
	caFile := tlstest.WriteFile(t, t.TempDir(), "ca.crt", ca.PEM)
	for _, tc := range []struct {
		mode        string
		wants       bool
		needs       bool
		skipsVerify bool
		hook        bool
	}{
		{ModeDisable, false, false, false, false},
		{ModePrefer, true, false, true, false},
		{ModeRequire, true, true, true, false},
		{ModeVerifyCA, true, true, true, true},
		{ModeVerifyFull, true, true, false, false},
	} {
		set := ClientSettings{Mode: tc.mode}
		if tc.mode == ModeVerifyCA || tc.mode == ModeVerifyFull {
			set.RootCertFile = caFile
		}
		cfg, err := BuildClientConfig(set)
		if err != nil {
			t.Fatalf("%s: %v", tc.mode, err)
		}
		if cfg.WantsTLS() != tc.wants || cfg.NeedsTLS() != tc.needs {
			t.Errorf("%s: wants %v needs %v", tc.mode, cfg.WantsTLS(), cfg.NeedsTLS())
		}
		if !tc.wants {
			continue
		}
		c, err := cfg.ForAddr("127.0.0.1:5432")
		if err != nil {
			t.Fatal(err)
		}
		if c.InsecureSkipVerify != tc.skipsVerify || (c.VerifyConnection != nil) != tc.hook {
			t.Errorf("%s: InsecureSkipVerify %v, VerifyConnection set %v", tc.mode, c.InsecureSkipVerify, c.VerifyConnection != nil)
		}
		if (tc.mode == ModeVerifyCA || tc.mode == ModeVerifyFull) && c.RootCAs == nil {
			t.Errorf("%s: no RootCAs", tc.mode)
		}
	}
}

func TestBuildClientConfig_ServerNameOverride(t *testing.T) {
	cfg, err := BuildClientConfig(ClientSettings{Mode: ModeRequire, ServerName: "db.internal"})
	if err != nil {
		t.Fatal(err)
	}
	a, err := cfg.ForAddr("10.0.0.5:5432")
	if err != nil {
		t.Fatal(err)
	}
	if a.ServerName != "db.internal" {
		t.Errorf("ServerName = %q, want the override", a.ServerName)
	}
	// Each dial gets its own copy.
	a.ServerName = "changed"
	b, _ := cfg.ForAddr("10.0.0.5:5432")
	if b.ServerName != "db.internal" {
		t.Error("ForAddr handed out a shared config")
	}
}

func TestBuildClientConfig_SystemPoolForVerifyModes(t *testing.T) {
	cfg, err := BuildClientConfig(ClientSettings{Mode: ModeVerifyFull})
	if err != nil {
		t.Skipf("no system CA pool here: %v", err)
	}
	c, err := cfg.ForAddr("db.example.com:5432")
	if err != nil {
		t.Fatal(err)
	}
	if c.RootCAs == nil {
		t.Error("verify-full without root_cert_file has no roots")
	}
}

func TestBuildClientConfig_Errors(t *testing.T) {
	dir := t.TempDir()
	ca := tlstest.NewCA(t, "ca")
	leaf := ca.Client(t, "pgpilot")
	other := ca.Client(t, "other")
	caFile := tlstest.WriteFile(t, dir, "ca.crt", ca.PEM)
	certFile := tlstest.WriteFile(t, dir, "client.crt", leaf.CertPEM)
	keyFile := tlstest.WriteFile(t, dir, "client.key", leaf.KeyPEM)
	otherKey := tlstest.WriteFile(t, dir, "other.key", other.KeyPEM)
	notPEM := tlstest.WriteFile(t, dir, "junk.crt", []byte("not a cert"))

	for _, tc := range []struct {
		name string
		set  ClientSettings
		want string
	}{
		{"unknown mode", ClientSettings{Mode: "allow"}, "mode must be"},
		{"disable with a CA", ClientSettings{Mode: ModeDisable, RootCertFile: caFile}, "do nothing"},
		{"disable with a server name", ClientSettings{Mode: ModeDisable, ServerName: "x"}, "do nothing"},
		{"verify-ca with the system pool", ClientSettings{Mode: ModeVerifyCA}, "needs root_cert_file"},
		{"prefer with a CA", ClientSettings{Mode: ModePrefer, RootCertFile: caFile}, "verify-ca"},
		{"require with a CA", ClientSettings{Mode: ModeRequire, RootCertFile: caFile}, "verify-ca"},
		{"cert without key", ClientSettings{Mode: ModeRequire, CertFile: certFile}, "go together"},
		{"key without cert", ClientSettings{Mode: ModeRequire, KeyFile: keyFile}, "go together"},
		{"mismatched key", ClientSettings{Mode: ModeRequire, CertFile: certFile, KeyFile: otherKey}, "load key pair"},
		{"missing CA file", ClientSettings{Mode: ModeVerifyFull, RootCertFile: filepath.Join(dir, "nope.crt")}, "read CA file"},
		{"CA file without certs", ClientSettings{Mode: ModeVerifyCA, RootCertFile: notPEM}, "no PEM certificates"},
		{"old min version", ClientSettings{Mode: ModeRequire, MinVersion: "1.1"}, "min_version"},
	} {
		_, err := BuildClientConfig(tc.set)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one mentioning %q", tc.name, err, tc.want)
		}
	}
}

func TestClient_Swap(t *testing.T) {
	first, _ := BuildClientConfig(ClientSettings{Mode: ModePrefer})
	second, _ := BuildClientConfig(ClientSettings{Mode: ModeRequire})
	c := NewClient(first)
	if c.Current() != first {
		t.Fatal("Current isn't the starting config")
	}
	c.Swap(second)
	if c.Current() != second {
		t.Fatal("Swap didn't take")
	}
}

func TestClient_GenerationMovesOnlyOnChange(t *testing.T) {
	dir := t.TempDir()
	a, b := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b")
	caFile := tlstest.WriteFile(t, dir, "ca.crt", a.PEM)
	build := func(set ClientSettings) *ClientConfig {
		t.Helper()
		cfg, err := BuildClientConfig(set)
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	full := ClientSettings{Mode: ModeVerifyFull, RootCertFile: caFile}
	c := NewClient(build(full))
	if c.Generation() != 0 {
		t.Fatalf("starting generation %d", c.Generation())
	}
	if c.Swap(build(full)) || c.Generation() != 0 {
		t.Fatal("reloading the same settings moved the generation")
	}
	// The same path with new contents is a change.
	tlstest.WriteFile(t, dir, "ca.crt", b.PEM)
	if !c.Swap(build(full)) || c.Generation() != 1 {
		t.Fatal("a rotated CA didn't move the generation")
	}
	for i, set := range []ClientSettings{
		{Mode: ModeVerifyFull, RootCertFile: caFile, ServerName: "db"},
		{Mode: ModeVerifyFull, RootCertFile: caFile, ServerName: "db", MinVersion: Version13},
		{Mode: ModeRequire},
		{Mode: ModeDisable},
	} {
		if !c.Swap(build(set)) || c.Generation() != uint64(i+2) {
			t.Fatalf("change %d (%+v) didn't move the generation", i, set)
		}
	}
	// A new client cert is a change too.
	certA, certB := a.Client(t, "pgpilot"), a.Client(t, "pgpilot")
	withCert := func(l tlstest.Leaf) ClientSettings {
		return ClientSettings{Mode: ModeRequire, CertFile: tlstest.WriteFile(t, dir, "c.crt", l.CertPEM), KeyFile: tlstest.WriteFile(t, dir, "c.key", l.KeyPEM)}
	}
	c.Swap(build(withCert(certA)))
	g := c.Generation()
	if !c.Swap(build(withCert(certB))) || c.Generation() != g+1 {
		t.Fatal("a rotated client cert didn't move the generation")
	}
}
