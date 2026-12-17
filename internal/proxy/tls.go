package proxy

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"

	"github.com/sachhg/pgpilot/internal/tlsconf"
)

const (
	// sslSupported is the byte a server sends to accept an SSLRequest. The TLS
	// handshake starts right after it.
	sslSupported = 'S'
	// tlsHandshakeRecord is the first byte of a TLS record that carries a
	// handshake message, which is how a ClientHello starts. A startup packet
	// can't start with it: its first byte is the top of a length capped at
	// 10000, so it's always zero.
	tlsHandshakeRecord = 0x16
)

// startTLS runs the server side of a TLS handshake on conn and, if it works,
// makes the TLS connection the session's client connection. A direct TLS
// connection (no SSLRequest first) must have negotiated the "postgresql" ALPN
// protocol, the same rule PostgreSQL 17 applies.
func (s *session) startTLS(ctx context.Context, conn net.Conn, direct bool) error {
	tc := tls.Server(conn, s.tlsConfig)
	if err := tc.HandshakeContext(ctx); err != nil {
		s.metrics.TLSHandshakeFailed()
		return fmt.Errorf("tls handshake: %w", err)
	}
	st := tc.ConnectionState()
	if direct && st.NegotiatedProtocol != tlsconf.ALPN {
		s.metrics.TLSHandshakeFailed()
		return fmt.Errorf("direct TLS connection without the %q ALPN protocol", tlsconf.ALPN)
	}
	s.client = tlsClientConn{tc}
	s.encrypted = true

	version := tls.VersionName(st.Version)
	s.metrics.TLSSession(version)
	attrs := []any{"version", version, "cipher", tls.CipherSuiteName(st.CipherSuite), "direct", direct}
	if len(st.PeerCertificates) > 0 {
		attrs = append(attrs, "client_cert", st.PeerCertificates[0].Subject.String())
	}
	s.log.Debug("tls negotiated", attrs...)
	return nil
}

// tlsClientConn is a client connection after the TLS handshake. Its Close
// drops the TCP connection without sending a close_notify alert. The relay
// closes the client to unblock a goroutine stuck on it, and tls.Conn.Close
// would first try to write the alert, which can hang for up to five seconds
// on a client that has stopped reading. Every Postgres message carries its own
// length, so the alert tells a client nothing it needs.
type tlsClientConn struct{ *tls.Conn }

// Close closes the underlying TCP connection.
func (c tlsClientConn) Close() error { return c.NetConn().Close() }

// prefixConn hands back bytes already read from a connection before reading
// any more from it. It lets the TLS handshake see the first byte of a direct
// TLS ClientHello, which pgpilot had to read to tell it apart from a startup
// packet.
type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}
