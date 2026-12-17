//go:build integration

package backend

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/tlsconf"
)

// clusterDialer dials the dev cluster with backend_tls in require mode. The
// cluster serves TLS, so every integration test in this package runs over it.
func clusterDialer() *Dialer {
	cc, err := tlsconf.BuildClientConfig(tlsconf.ClientSettings{Mode: tlsconf.ModeRequire})
	if err != nil {
		panic(err)
	}
	return NewDialer(DialerConfig{TLS: tlsconf.NewClient(cc)})
}

// Dial stands in for the package-level Dial that Dialer replaced, so the
// integration tests here keep reading the same way.
func Dial(ctx context.Context, addr, user, password, database string) (*Conn, error) {
	return clusterDialer().Dial(ctx, addr, user, password, database)
}

// TestDial_ClusterConnectionIsEncrypted asks Postgres itself whether the
// connection runs TLS.
func TestDial_ClusterConnectionIsEncrypted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, primaryAddr, "pgpilot", "pgpilot", "pgpilot")
	if err != nil {
		t.Fatalf("Dial: %v (is `make up` running?)", err)
	}
	defer func() { _ = c.Close() }()
	row, err := c.QueryRow(ctx, "SELECT ssl, version FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
	if err != nil {
		t.Fatal(err)
	}
	if len(row) != 2 || row[0] != "t" || !strings.HasPrefix(row[1], "TLS") {
		t.Fatalf("pg_stat_ssl says %v, want an encrypted connection", row)
	}
	if _, ok := c.TLSState(); !ok {
		t.Fatal("TLSState says cleartext")
	}
}
