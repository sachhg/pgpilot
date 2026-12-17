// Package tlsconf loads pgpilot's TLS material from disk and builds the
// tls.Config the proxy serves clients with. The server config can be reloaded
// in place, so a rotated certificate takes effect on SIGHUP without a restart.
// The loaders here (key pairs, CA bundles, version names) are meant to be
// shared with the backend side once pgpilot talks TLS to Postgres too.
package tlsconf

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
)

// ALPN is the application protocol Postgres clients and servers agree on
// (PostgreSQL 17 and later). It's required for direct TLS connections.
const ALPN = "postgresql"

// Version names accepted for min_version.
const (
	Version12 = "1.2"
	Version13 = "1.3"
)

// ParseVersion turns "1.2" or "1.3" into a crypto/tls version constant.
// Anything older isn't accepted.
func ParseVersion(s string) (uint16, error) {
	switch s {
	case Version12:
		return tls.VersionTLS12, nil
	case Version13:
		return tls.VersionTLS13, nil
	default:
		return 0, fmt.Errorf("tls: min_version must be %q or %q, got %q", Version12, Version13, s)
	}
}

// LoadKeyPair reads a PEM certificate chain and its private key. It fails if
// either file can't be read or the key doesn't match the certificate.
func LoadKeyPair(certFile, keyFile string) (tls.Certificate, error) {
	if certFile == "" || keyFile == "" {
		return tls.Certificate{}, errors.New("tls: cert_file and key_file are both required")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tls: load key pair (%s, %s): %w", certFile, keyFile, err)
	}
	return cert, nil
}

// LoadCAPool reads a PEM bundle of CA certificates. It fails if the file
// can't be read or holds no certificates.
func LoadCAPool(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file) //nolint:gosec // G304: the path comes from the operator's config
	if err != nil {
		return nil, fmt.Errorf("tls: read CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("tls: no PEM certificates found in %s", file)
	}
	return pool, nil
}

// ServerSettings says where the server's TLS material lives.
type ServerSettings struct {
	CertFile string
	KeyFile  string
	// ClientCAFile, when set, turns on mutual TLS: every client must present a
	// certificate signed by one of these CAs.
	ClientCAFile string
	// MinVersion is "1.2" or "1.3". Empty means "1.2".
	MinVersion string
}

// Server is a reloadable server-side TLS configuration.
type Server struct {
	cur atomic.Pointer[tls.Config]
}

// NewServer loads the settings and returns a Server, or an error if any file
// is missing, unreadable or doesn't parse.
func NewServer(set ServerSettings) (*Server, error) {
	cfg, err := BuildServerConfig(set)
	if err != nil {
		return nil, err
	}
	return NewServerFromConfig(cfg), nil
}

// NewServerFromConfig returns a Server that starts out serving cfg, which
// should come from BuildServerConfig.
func NewServerFromConfig(cfg *tls.Config) *Server {
	s := &Server{}
	s.Swap(cfg)
	return s
}

// Reload loads the settings again and swaps them in. On error the old config
// stays in place.
func (s *Server) Reload(set ServerSettings) error {
	cfg, err := BuildServerConfig(set)
	if err != nil {
		return err
	}
	s.Swap(cfg)
	return nil
}

// Swap puts cfg in service. Handshakes already under way finish with the old
// config, and new ones get cfg. It can't fail, so a caller that built cfg
// first can apply it as the step of a reload that nothing else depends on.
func (s *Server) Swap(cfg *tls.Config) {
	s.cur.Store(cfg)
}

// Config returns a tls.Config for tls.Server that picks up the current
// settings for every handshake, so it survives a Reload or Swap.
func (s *Server) Config() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return s.cur.Load(), nil
		},
	}
}

// BuildServerConfig loads the files named in set and returns the tls.Config
// to serve them with.
func BuildServerConfig(set ServerSettings) (*tls.Config, error) {
	minVersion := set.MinVersion
	if minVersion == "" {
		minVersion = Version12
	}
	version, err := ParseVersion(minVersion)
	if err != nil {
		return nil, err
	}
	cert, err := LoadKeyPair(set.CertFile, set.KeyFile)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   version,
		NextProtos:   []string{ALPN},
	}
	if set.ClientCAFile != "" {
		pool, err := LoadCAPool(set.ClientCAFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		// A resumed session skips the client certificate check, and whether
		// a ticket minted under an old client CA still resumes after the CA
		// is rotated out depends on the Go version. With mTLS on, every
		// handshake is a full one, so a reload that drops a CA always bites.
		cfg.SessionTicketsDisabled = true
	}
	return cfg, nil
}
