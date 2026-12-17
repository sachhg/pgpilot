package backend

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/pgtest"
	"github.com/sachhg/pgpilot/internal/tlsconf"
	"github.com/sachhg/pgpilot/internal/tlsconf/tlstest"
)

// verify-ca checks no name, so with the system pool it would take any
// publicly trusted cert for any domain. It needs root_cert_file, like
// PostgreSQL 16 refuses sslrootcert=system below verify-full.
func TestDial_VerifyCANeedsARootCertFile(t *testing.T) {
	if _, err := tlsconf.BuildClientConfig(tlsconf.ClientSettings{Mode: tlsconf.ModeVerifyCA}); err == nil {
		t.Fatal("verify-ca without root_cert_file was accepted")
	}
}

// What verify-ca does by design: any cert from a CA in root_cert_file
// passes, whatever name it carries. That's why the bundle has to be one the
// operator picked, not the system pool.
func TestDial_VerifyCAAcceptsAnyNameFromTheGivenCA(t *testing.T) {
	ca := tlstest.NewCA(t, "db CA")
	set := tlsconf.ClientSettings{Mode: tlsconf.ModeVerifyCA, RootCertFile: tlstest.WriteFile(t, t.TempDir(), "ca.crt", ca.PEM)}
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, ca.Server(t, "attacker.example")), Password: testPassword})
	if _, err := dial(t, newTestDialer(t, set, nil), srv.Addr()); err != nil {
		t.Fatalf("verify-ca: %v", err)
	}
}

type chainCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newChainKey(t *testing.T) *ecdsa.PrivateKey {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func issueCert(t *testing.T, tmpl *x509.Certificate, parent *chainCA, key *ecdsa.PrivateKey) (*x509.Certificate, []byte) {
	t.Helper()
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	signer, parentCert := key, tmpl
	if parent != nil {
		signer, parentCert = parent.key, parent.cert
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parentCert, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	return c, der
}

func newChainCA(t *testing.T, name string, parent *chainCA) *chainCA {
	k := newChainKey(t)
	c, der := issueCert(t, &x509.Certificate{
		Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}, parent, k)
	return &chainCA{cert: c, key: k, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func chainLeafTLS(t *testing.T, parent *chainCA, notAfter time.Time, chain ...[]byte) *tls.Config {
	k := newChainKey(t)
	_, der := issueCert(t, &x509.Certificate{
		Subject: pkix.Name{CommonName: "db"}, NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: notAfter,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature,
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}, parent, k)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: append([][]byte{der}, chain...), PrivateKey: k}}}
}

// Both verify modes follow a chain through an intermediate the server sends,
// and turn down a missing intermediate, an expired leaf and a self-signed one.
func TestDial_VerifyChainEdges(t *testing.T) {
	root := newChainCA(t, "root", nil)
	inter := newChainCA(t, "inter", root)
	dir := t.TempDir()
	set := tlsconf.ClientSettings{Mode: tlsconf.ModeVerifyCA, RootCertFile: tlstest.WriteFile(t, dir, "root.crt", root.pem)}
	interDER, _ := pem.Decode(inter.pem)

	for _, mode := range []string{tlsconf.ModeVerifyCA, tlsconf.ModeVerifyFull} {
		set.Mode = mode
		d := newTestDialer(t, set, nil)
		cases := []struct {
			name string
			cfg  *tls.Config
			ok   bool
		}{
			{"leaf via intermediate sent by server", chainLeafTLS(t, inter, time.Now().Add(time.Hour), interDER.Bytes), true},
			{"leaf via intermediate not sent", chainLeafTLS(t, inter, time.Now().Add(time.Hour)), false},
			{"expired leaf", chainLeafTLS(t, root, time.Now().Add(-time.Hour)), false},
			{"self-signed leaf", chainLeafTLS(t, nil, time.Now().Add(time.Hour)), false},
		}
		for _, c := range cases {
			srv := pgtest.Start(t, pgtest.Options{TLS: c.cfg, Password: testPassword})
			_, err := dial(t, d, srv.Addr())
			if (err == nil) != c.ok {
				t.Errorf("%s / %s: err=%v, want ok=%v", mode, c.name, err, c.ok)
			}
		}
	}
}
