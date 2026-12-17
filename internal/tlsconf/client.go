package tlsconf

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
)

// Backend TLS modes. They mean what libpq's sslmode values of the same name
// mean (pgpilot is the client here), minus "allow", which nobody should want.
const (
	// ModeDisable never asks for TLS.
	ModeDisable = "disable"
	// ModePrefer asks for TLS and carries on in cleartext if the server says
	// no. The certificate isn't checked.
	ModePrefer = "prefer"
	// ModeRequire insists on TLS but doesn't check the certificate.
	ModeRequire = "require"
	// ModeVerifyCA insists on TLS and checks the certificate chain, but not
	// the host name in it.
	ModeVerifyCA = "verify-ca"
	// ModeVerifyFull insists on TLS and checks both the chain and that the
	// certificate names the host pgpilot dialed (or ServerName).
	ModeVerifyFull = "verify-full"
)

// ClientSettings says how pgpilot talks TLS to its backends.
type ClientSettings struct {
	// Mode is one of the Mode constants. Empty means ModePrefer.
	Mode string
	// RootCertFile is a PEM bundle of the CAs a backend cert must chain to.
	// Only verify-ca and verify-full use it. verify-ca needs it; verify-full
	// falls back to the system pool without it.
	RootCertFile string
	// CertFile and KeyFile are a client cert and key to present to the
	// backend, for clientcert=verify-ca or cert auth in pg_hba. Optional.
	CertFile string
	KeyFile  string
	// MinVersion is "1.2" or "1.3". Empty means "1.2".
	MinVersion string
	// ServerName overrides the name sent in SNI and, for verify-full, the name
	// the cert has to match. Empty means the host part of the backend address.
	ServerName string
}

// ClientConfig is a loaded, ready to use set of backend TLS settings. It's
// never changed after BuildClientConfig returns it, so it's safe to share.
type ClientConfig struct {
	mode       string
	serverName string
	base       *tls.Config
}

// Mode returns the mode, one of the Mode constants.
func (c *ClientConfig) Mode() string { return c.mode }

// WantsTLS reports whether the mode asks the server for TLS at all.
func (c *ClientConfig) WantsTLS() bool { return c.mode != ModeDisable }

// NeedsTLS reports whether a server that turns TLS down must be refused.
func (c *ClientConfig) NeedsTLS() bool { return c.mode != ModeDisable && c.mode != ModePrefer }

// ForAddr returns a fresh tls.Config for one connection to addr ("host:port").
// SNI and, for verify-full, the expected cert name come from ServerName when
// it's set and from the host in addr otherwise.
func (c *ClientConfig) ForAddr(addr string) (*tls.Config, error) {
	name := c.serverName
	if name == "" {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("tls: backend address %q: %w", addr, err)
		}
		name = host
	}
	cfg := c.base.Clone()
	cfg.ServerName = name
	return cfg, nil
}

// BuildClientConfig checks the settings and loads every file they name, so a
// missing file, a key that doesn't match its cert or an unknown mode fails
// here rather than on the first backend connection.
func BuildClientConfig(set ClientSettings) (*ClientConfig, error) {
	mode := set.Mode
	if mode == "" {
		mode = ModePrefer
	}
	minVersion := set.MinVersion
	if minVersion == "" {
		minVersion = Version12
	}
	version, err := ParseVersion(minVersion)
	if err != nil {
		return nil, err
	}
	verify := mode == ModeVerifyCA || mode == ModeVerifyFull
	switch mode {
	case ModeDisable:
		if set.RootCertFile != "" || set.CertFile != "" || set.KeyFile != "" || set.ServerName != "" {
			return nil, errors.New("tls: mode \"disable\" never uses TLS, so root_cert_file, cert_file, key_file and server_name do nothing; drop them or pick another mode")
		}
		return &ClientConfig{mode: mode}, nil
	case ModePrefer, ModeRequire:
		if set.RootCertFile != "" {
			return nil, fmt.Errorf("tls: mode %q doesn't check the server certificate, so root_cert_file would do nothing; use %q to check it against that CA", mode, ModeVerifyCA)
		}
	case ModeVerifyCA:
		// verify-ca checks no name, so whoever can get a cert from any CA in
		// the pool passes. Against the system pool that's anyone with a
		// domain. PostgreSQL 16 refuses sslrootcert=system below verify-full
		// for the same reason.
		if set.RootCertFile == "" {
			return nil, errors.New("tls: mode \"verify-ca\" needs root_cert_file: without a host name check, the system CA pool would accept any publicly trusted cert for any domain; set root_cert_file to the CA that signs your database certs, or use \"verify-full\"")
		}
	case ModeVerifyFull:
	default:
		return nil, fmt.Errorf("tls: mode must be %q, %q, %q, %q or %q, got %q",
			ModeDisable, ModePrefer, ModeRequire, ModeVerifyCA, ModeVerifyFull, mode)
	}
	if (set.CertFile == "") != (set.KeyFile == "") {
		return nil, errors.New("tls: cert_file and key_file go together; set both or neither")
	}

	cfg := &tls.Config{
		MinVersion: version,
		// libpq 17 sends this too. A server that knows ALPN and wants
		// something else fails the handshake, and older servers ignore it.
		NextProtos: []string{ALPN},
		// Every handshake is a full one, so a rotated root CA or a revoked
		// server cert is checked on the next connection, not after the
		// session ticket runs out.
		ClientSessionCache: nil,
	}
	if set.CertFile != "" {
		cert, err := LoadKeyPair(set.CertFile, set.KeyFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	var roots *x509.CertPool
	if verify {
		if set.RootCertFile != "" {
			roots, err = LoadCAPool(set.RootCertFile)
		} else {
			// Only verify-full gets here: it checks the name, so the system
			// pool is safe to use.
			roots, err = x509.SystemCertPool()
			if err != nil {
				err = fmt.Errorf("tls: no root_cert_file given and the system CA pool didn't load: %w", err)
			}
		}
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = roots
	}
	switch mode {
	case ModePrefer, ModeRequire:
		// These modes encrypt without checking who's on the other end, the
		// same as libpq. That's the whole point of them, and the docs say so.
		cfg.InsecureSkipVerify = true //nolint:gosec // G402: prefer and require don't verify, by definition
	case ModeVerifyCA:
		// Go has no switch for "check the chain but not the name", so turn
		// its own check off and do the chain part in VerifyConnection.
		cfg.InsecureSkipVerify = true //nolint:gosec // G402: VerifyConnection checks the chain below
		cfg.VerifyConnection = verifyChain(roots)
	}
	return &ClientConfig{mode: mode, serverName: set.ServerName, base: cfg}, nil
}

// verifyChain returns a VerifyConnection hook that checks the server's chain
// against roots, ignoring the names in the leaf. It's what verify-ca does.
func verifyChain(roots *x509.CertPool) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return errors.New("tls: the server sent no certificate")
		}
		opts := x509.VerifyOptions{
			Roots:         roots,
			Intermediates: x509.NewCertPool(),
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
		for _, c := range cs.PeerCertificates[1:] {
			opts.Intermediates.AddCert(c)
		}
		if _, err := cs.PeerCertificates[0].Verify(opts); err != nil {
			return fmt.Errorf("tls: verify-ca: %w", err)
		}
		return nil
	}
}

// Client holds the backend TLS settings in force. A reload swaps in a new
// ClientConfig, and every connection after that uses it. Connections already
// open keep whatever they negotiated.
type Client struct {
	cur atomic.Pointer[ClientConfig]
}

// NewClient returns a Client that starts out with cfg.
func NewClient(cfg *ClientConfig) *Client {
	c := &Client{}
	c.Swap(cfg)
	return c
}

// Swap puts cfg in force for new connections. It can't fail.
func (c *Client) Swap(cfg *ClientConfig) { c.cur.Store(cfg) }

// Current returns the settings in force.
func (c *Client) Current() *ClientConfig { return c.cur.Load() }
