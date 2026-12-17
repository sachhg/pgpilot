package backend

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/sachhg/pgpilot/internal/tlsconf"
)

// sslRequestCode is the protocol version an SSLRequest carries in place of
// a real one.
const sslRequestCode = 80877103

// closeNotifyWait bounds how long closing a TLS backend connection waits to
// hand its close_notify alert to the kernel. On a healthy socket that's
// instant. On one whose send buffer is full because the backend stopped
// reading, tls.Conn would wait five seconds, so the TCP connection is closed
// out from under it instead.
const closeNotifyWait = 100 * time.Millisecond

// TLS label value for a backend connection that stayed in cleartext.
const tlsNone = "none"

// Observer gets told about every backend connection pgpilot opens. The
// metrics package implements it.
type Observer interface {
	// BackendConnection records a connection to backend that got through
	// TLS negotiation, with the TLS version ("TLS 1.3") or "none".
	BackendConnection(backend, tlsVersion string)
	// BackendTLSFailed records a connection to backend that failed TLS
	// negotiation: a server that said no when TLS was required, a bad
	// answer to SSLRequest, or a failed handshake or cert check.
	BackendTLSFailed(backend string)
}

// DialerConfig configures a Dialer.
type DialerConfig struct {
	// TLS holds the backend TLS settings. A reload swaps them, and the next
	// dial picks them up. Nil means plain TCP, as with mode "disable".
	TLS *tlsconf.Client
	// Observer, when set, is told about every connection. Optional.
	Observer Observer
	// Logger gets a debug line per TLS connection. Nil means slog.Default.
	Logger *slog.Logger
}

// Dialer opens every connection pgpilot makes to a Postgres backend: pooled
// connections, health and lag polls, and anything added later (cancel
// requests too). Going through one Dialer is what makes backend_tls apply
// everywhere, and a test in this package fails the build's tests if some
// other code dials a backend on its own.
type Dialer struct {
	tls        *tlsconf.Client
	obs        Observer
	log        *slog.Logger
	allowTrust atomic.Bool
}

// NewDialer returns a Dialer.
func NewDialer(cfg DialerConfig) *Dialer {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Dialer{tls: cfg.TLS, obs: cfg.Observer, log: log}
}

// Dial opens a connection to addr, negotiates TLS as backend_tls says and
// authenticates as user/password for the given database with SCRAM-SHA-256.
// It returns once the backend reaches ReadyForQuery.
func (d *Dialer) Dial(ctx context.Context, addr, user, password, database string) (*Conn, error) {
	raw, gen, err := d.connect(ctx, addr)
	if err != nil {
		return nil, err
	}
	c := &Conn{raw: raw, params: make(map[string]string), tlsSrc: d.tls, tlsGen: gen, allowTrust: &d.allowTrust}
	if err := c.authenticate(user, password, database, d.allowTrust.Load()); err != nil {
		_ = raw.Close()
		return nil, err
	}
	_ = raw.SetDeadline(time.Time{}) // clear the startup deadline before relaying
	return c, nil
}

// Connect opens a connection to addr and gets it ready for a startup packet:
// plain TCP, or TCP then SSLRequest and a TLS handshake, as the current
// backend_tls settings say. The returned connection still carries ctx's
// deadline, if it has one, for the rest of startup. A CancelRequest has to
// go through here as well, so it's sent the way the session was.
func (d *Dialer) Connect(ctx context.Context, addr string) (net.Conn, error) {
	conn, _, err := d.connect(ctx, addr)
	return conn, err
}

// connect is Connect, and also returns the generation of the backend_tls
// settings the connection was made under.
func (d *Dialer) connect(ctx context.Context, addr string) (net.Conn, uint64, error) {
	cfg, gen := d.settings()
	var nd net.Dialer
	raw, err := nd.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, 0, fmt.Errorf("backend: dial %s: %w", addr, err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = raw.SetDeadline(deadline)
	}
	if cfg == nil || !cfg.WantsTLS() {
		d.observe(addr, tlsNone)
		return raw, gen, nil
	}
	conn, err := d.negotiate(ctx, raw, addr, cfg)
	if err != nil {
		_ = raw.Close()
		if d.obs != nil {
			d.obs.BackendTLSFailed(addr)
		}
		return nil, 0, err
	}
	return conn, gen, nil
}

// settings returns the TLS settings in force for this dial and their
// generation, or nil for plain TCP.
func (d *Dialer) settings() (*tlsconf.ClientConfig, uint64) {
	if d.tls == nil {
		return nil, 0
	}
	return d.tls.Snapshot()
}

// SetAllowTrust says whether a backend may let pgpilot in without any
// password exchange (trust auth in pg_hba.conf). It's off by default: under
// prefer or require, anyone in the path can answer with AuthenticationOk and
// stand in for the database. It applies to the next dial, and turning it off
// also retires connections that got in on trust, the same way a backend_tls
// change does.
func (d *Dialer) SetAllowTrust(allow bool) { d.allowTrust.Store(allow) }

// negotiate sends SSLRequest on raw and, if the server agrees, runs the TLS
// handshake. In prefer mode a server that says N gets the startup packet in
// cleartext on the same connection, like libpq does.
func (d *Dialer) negotiate(ctx context.Context, raw net.Conn, addr string, cfg *tlsconf.ClientConfig) (net.Conn, error) {
	var req [8]byte
	binary.BigEndian.PutUint32(req[0:4], 8)
	binary.BigEndian.PutUint32(req[4:8], sslRequestCode)
	if _, err := raw.Write(req[:]); err != nil {
		return nil, fmt.Errorf("backend: send SSLRequest to %s: %w", addr, err)
	}

	answer, err := readSSLAnswer(raw)
	if err != nil {
		return nil, fmt.Errorf("backend: SSLRequest to %s: %w", addr, err)
	}
	switch answer {
	case 'S':
	case 'N':
		if cfg.NeedsTLS() {
			return nil, fmt.Errorf("backend: %s doesn't do TLS (it answered N to SSLRequest), and backend_tls.mode is %q", addr, cfg.Mode())
		}
		d.log.Debug("backend refused TLS, carrying on in cleartext", "backend", addr, "mode", cfg.Mode())
		d.observe(addr, tlsNone)
		return raw, nil
	case 'E':
		return nil, fmt.Errorf("backend: %s answered SSLRequest with an error message; it may be too old or not be Postgres", addr)
	default:
		return nil, fmt.Errorf("backend: %s answered SSLRequest with %q, not S or N", addr, answer)
	}

	tcfg, err := cfg.ForAddr(addr)
	if err != nil {
		return nil, err
	}
	tc := tls.Client(raw, tcfg)
	if err := tc.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("backend: TLS handshake with %s (backend_tls.mode %q): %w", addr, cfg.Mode(), err)
	}
	st := tc.ConnectionState()
	version := tls.VersionName(st.Version)
	d.log.Debug("backend tls negotiated", "backend", addr, "version", version,
		"cipher", tls.CipherSuiteName(st.CipherSuite), "mode", cfg.Mode(), "server_name", tcfg.ServerName)
	d.observe(addr, version)
	return tlsConn{tc}, nil
}

// readSSLAnswer reads the server's one-byte answer to SSLRequest straight off
// the socket, with no buffering that could take in handshake bytes too. It
// reads into a slightly bigger array so it can tell when the server sent
// more than that one byte. A server must wait for the ClientHello after S
// (and for the startup packet after N), so anything extra is either a broken
// server or someone in the middle injecting cleartext that would otherwise be
// read as if it came over TLS. That was CVE-2021-23222 in libpq, and like
// libpq 14.1 and later this fails the connection. Bytes that turn up after
// this read go to the TLS handshake, which rejects them because they aren't
// part of a transcript the server signed.
func readSSLAnswer(raw net.Conn) (byte, error) {
	var buf [16]byte
	for {
		n, err := raw.Read(buf[:])
		if n > 1 {
			return 0, fmt.Errorf("server sent %d bytes after its answer to SSLRequest, before the TLS handshake; refusing the connection (CVE-2021-23222)", n-1)
		}
		if n == 1 {
			return buf[0], nil
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, errors.New("server closed the connection instead of answering")
			}
			return 0, err
		}
	}
}

func (d *Dialer) observe(addr, version string) {
	if d.obs != nil {
		d.obs.BackendConnection(addr, version)
	}
}

// tlsConn is a backend connection that runs TLS. Close sends close_notify so
// Postgres sees a clean shutdown rather than logging an unexpected EOF, but
// doesn't let that alert hold the caller up: see closeNotifyWait.
type tlsConn struct{ *tls.Conn }

// Close sends close_notify, for at most closeNotifyWait, and closes the
// connection.
func (c tlsConn) Close() error {
	t := time.AfterFunc(closeNotifyWait, func() { _ = c.NetConn().Close() })
	defer t.Stop()
	err := c.Conn.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil // the timer got there first
	}
	return err
}

// Stale reports whether the connection was set up under rules a reload has
// since changed: the backend_tls settings, or backend_auth.allow_trust turned
// off for a connection the server let in on trust. A stale connection is
// still sound to finish what it is doing, but it shouldn't be handed out
// again: the pool discards it on acquire and on release, and the health
// poller redials.
func (c *Conn) Stale() bool {
	if c.trusted && c.allowTrust != nil && !c.allowTrust.Load() {
		return true
	}
	return c.tlsSrc != nil && c.tlsSrc.Generation() != c.tlsGen
}

// TLSState reports the TLS state of the connection, and false when it runs
// in cleartext.
func (c *Conn) TLSState() (tls.ConnectionState, bool) {
	if tc, ok := c.raw.(tlsConn); ok {
		return tc.ConnectionState(), true
	}
	return tls.ConnectionState{}, false
}
