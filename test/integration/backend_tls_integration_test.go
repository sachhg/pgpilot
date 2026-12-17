//go:build integration

package integration

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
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
