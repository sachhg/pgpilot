package proxy

import (
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/config"
)

func TestNew_FailsClosedWithoutTLSConfig(t *testing.T) {
	f := newTLSFixture(t)
	tlsCfg := f.server(t, false, "").Config()
	cases := []struct {
		mode    string
		tls     *tls.Config
		want    string // resolved mode, or "" for an error
		comment string
	}{
		{config.TLSRequire, nil, "", "require with no TLS config must not let cleartext in"},
		{config.TLSAllow, nil, "", "allow with no TLS config is a mistake too"},
		{config.TLSRequire, tlsCfg, config.TLSRequire, ""},
		{config.TLSAllow, tlsCfg, config.TLSAllow, ""},
		{config.TLSDisable, tlsCfg, config.TLSDisable, "an explicit disable wins"},
		{"", tlsCfg, config.TLSAllow, "no mode with a TLS config"},
		{"", nil, config.TLSDisable, "no mode, no TLS"},
		{"prefer", tlsCfg, "", "unknown mode"},
	}
	for _, tc := range cases {
		srv, err := New(Config{
			ListenAddr: "127.0.0.1:0", Logger: discardLogger(), TLS: tc.tls,
			Users: &config.Config{TLS: config.TLS{Mode: tc.mode}},
		})
		switch {
		case tc.want == "" && err == nil:
			t.Errorf("mode %q, tls %v: New worked (%s)", tc.mode, tc.tls != nil, tc.comment)
		case tc.want != "" && err != nil:
			t.Errorf("mode %q, tls %v: %v", tc.mode, tc.tls != nil, err)
		case tc.want != "" && srv.tlsMode != tc.want:
			t.Errorf("mode %q, tls %v: resolved %q, want %q", tc.mode, tc.tls != nil, srv.tlsMode, tc.want)
		}
	}
}

// withAuthTimeout shortens authentication_timeout so tests can watch it fire.
func withAuthTimeout(d time.Duration) func(*config.Config) {
	return func(c *config.Config) { c.AuthenticationTimeout = config.Duration(d) }
}

// expectDroppedWithin fails unless the proxy closes conn within d.
func expectDroppedWithin(t *testing.T, conn net.Conn, d time.Duration) {
	t.Helper()
	start := time.Now()
	_ = conn.SetReadDeadline(time.Now().Add(d))
	_, err := io.Copy(io.Discard, conn)
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("connection still open after %v", time.Since(start))
	}
}

func TestAuthTimeout_DropsSlowClients(t *testing.T) {
	const timeout = 300 * time.Millisecond
	f := newTLSFixture(t)
	p := startTLSProxy(t, f.server(t, false, "").Config(), config.TLSAllow, config.ModeSession, withAuthTimeout(timeout))

	t.Run("silent before any packet", func(t *testing.T) {
		conn := dialProxy(t, p.addr)
		expectDroppedWithin(t, conn, 2*time.Second)
	})
	t.Run("half a StartupMessage", func(t *testing.T) {
		conn := dialProxy(t, p.addr)
		if _, err := conn.Write(startupMsg()[:6]); err != nil {
			t.Fatal(err)
		}
		expectDroppedWithin(t, conn, 2*time.Second)
	})
	t.Run("silent after S", func(t *testing.T) {
		conn := dialProxy(t, p.addr)
		if got := requestSSL(t, conn, sslRequestCode); got != sslSupported {
			t.Fatalf("answer = %q", got)
		}
		expectDroppedWithin(t, conn, 2*time.Second)
	})
	t.Run("half a direct ClientHello", func(t *testing.T) {
		conn := dialProxy(t, p.addr)
		if _, err := conn.Write([]byte{tlsHandshakeRecord, 3, 1}); err != nil {
			t.Fatal(err)
		}
		expectDroppedWithin(t, conn, 2*time.Second)
	})
	t.Run("silent during SCRAM", func(t *testing.T) {
		tc, err := sslHandshake(t, p.addr, f.clientConfig())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tc.Write(startupMsgFor(fakeUser)); err != nil {
			t.Fatal(err)
		}
		msg, err := pgproto3.NewFrontend(tc, tc).Receive()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := msg.(*pgproto3.AuthenticationSASL); !ok {
			t.Fatalf("got %T, want AuthenticationSASL", msg)
		}
		expectDroppedWithin(t, tc, 2*time.Second)
	})
	t.Run("cleared once authenticated", func(t *testing.T) {
		for _, extra := range []string{"sslmode=disable", "sslmode=require"} {
			c, err := pgxConnect(t, p.addr, extra)
			if err != nil {
				t.Fatalf("%s: %v", extra, err)
			}
			time.Sleep(3 * timeout)
			servedBy(t, c)
			closePgx(c)
		}
	})
}

func TestAuthTimeout_SetAppliesToNewConnections(t *testing.T) {
	// A reload changes authentication_timeout through SetAuthTimeout. It
	// takes effect on the next connection, with no restart.
	p := startTLSProxy(t, nil, config.TLSDisable, config.ModeSession)
	p.srv.SetAuthTimeout(300 * time.Millisecond)
	expectDroppedWithin(t, dialProxy(t, p.addr), 2*time.Second)
}

func startupMsgFor(user string) []byte {
	b, _ := (&pgproto3.StartupMessage{ProtocolVersion: protocolVersion3,
		Parameters: map[string]string{"user": user, "database": user}}).Encode(nil)
	return b
}
