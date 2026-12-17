package backend

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/tlsconf"
)

// A server that skips authentication altogether (trust) is refused when
// there's a password to check it with, unless allow_trust is set.
func TestDial_TrustNeedsAllowTrust(t *testing.T) {
	addr := fakeTrust(t)
	d := NewDialer(DialerConfig{})
	_, err := dial(t, d, addr)
	wantErr(t, err, "without asking for a password")
	d.SetAllowTrust(true)
	if _, err := dial(t, d, addr); err != nil {
		t.Fatalf("trust with allow_trust: %v", err)
	}
	// With no password configured there's nothing to check, so trust is fine.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d.SetAllowTrust(false)
	c, err := d.Dial(ctx, addr, "u", "", "db")
	if err != nil {
		t.Fatalf("trust with no password: %v", err)
	}
	_ = c.Close()
}

// fakeTrust says AuthenticationOk straight after the startup packet, for
// every connection.
func fakeTrust(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				be := pgproto3.NewBackend(c, c)
				if _, err := be.ReceiveStartupMessage(); err != nil {
					return
				}
				be.Send(&pgproto3.AuthenticationOk{})
				be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				_ = be.Flush()
				_, _ = io.Copy(io.Discard, c)
			}()
		}
	}()
	return ln.Addr().String()
}

// fakeCutsSCRAMShort answers SSLRequest with N, starts SCRAM and then claims
// AuthenticationOk without ever sending SASLContinue or SASLFinal, as
// something in the path that doesn't know the password would.
func fakeCutsSCRAMShort(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		var hdr [8]byte
		_, _ = io.ReadFull(c, hdr[:]) // SSLRequest
		if binary.BigEndian.Uint32(hdr[4:]) == sslRequestCode {
			_, _ = c.Write([]byte{'N'})
		}
		be := pgproto3.NewBackend(c, c)
		if _, err := be.ReceiveStartupMessage(); err != nil {
			return
		}
		be.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{"SCRAM-SHA-256"}})
		_ = be.Flush()
		_ = be.SetAuthType(pgproto3.AuthTypeSASL)
		if _, err := be.Receive(); err != nil {
			return
		}
		// Never send SASLContinue/SASLFinal; just claim success.
		be.Send(&pgproto3.AuthenticationOk{})
		be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		_ = be.Flush()
		time.Sleep(time.Second)
	}()
	return ln.Addr().String()
}

func TestDial_SCRAMMustFinishBeforeAuthenticationOk(t *testing.T) {
	addr := fakeCutsSCRAMShort(t)
	cc, _ := tlsconf.BuildClientConfig(tlsconf.ClientSettings{Mode: tlsconf.ModePrefer})
	d := NewDialer(DialerConfig{TLS: tlsconf.NewClient(cc)})
	_, err := dial(t, d, addr)
	wantErr(t, err, "before finishing SCRAM")
}
