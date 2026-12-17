package backend

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/pgtest"
	"github.com/sachhg/pgpilot/internal/tlsconf"
)

func TestCancel_Cleartext(t *testing.T) {
	srv := pgtest.Start(t, pgtest.Options{Password: testPassword})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pending, err := NewDialer(DialerConfig{}).Cancel(ctx, srv.Addr(), 7, 9)
	if err != nil || pending {
		t.Fatalf("Cancel = pending %v, %v; want done, nil", pending, err)
	}
	got := srv.Cancels()
	if len(got) != 1 || got[0] != (pgtest.Cancel{PID: 7, Key: 9}) {
		t.Fatalf("server got %+v, want one cleartext cancel for 7/9", got)
	}
}

// A cancel goes the way the session did: SSLRequest, TLS with the cert
// checked, and only then the request.
func TestCancel_OverTLS(t *testing.T) {
	f := newFixture(t)
	srv := pgtest.Start(t, pgtest.Options{TLS: serverTLS(t, f.leaf), RequireTLS: true, Password: testPassword})
	d := newTestDialer(t, f.settings(tlsconf.ModeVerifyFull), nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if pending, err := d.Cancel(ctx, srv.Addr(), 7, 9); err != nil || pending {
		t.Fatalf("Cancel = pending %v, %v; want done, nil", pending, err)
	}
	got := srv.Cancels()
	if len(got) != 1 || got[0] != (pgtest.Cancel{TLS: true, PID: 7, Key: 9}) {
		t.Fatalf("server got %+v, want one cancel for 7/9 over TLS", got)
	}
}

// A backend that takes the request and never hangs up doesn't hold the
// caller past ctx, and the request counts as possibly still in flight.
func TestCancel_TimesOut(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { close(done); _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { <-done; _ = c.Close() }()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	pending, err := NewDialer(DialerConfig{}).Cancel(ctx, ln.Addr().String(), 7, 9)
	if err == nil || !pending {
		t.Fatalf("Cancel = pending %v, %v; want pending and an error", pending, err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Cancel took %v", took)
	}
}

// Nothing was sent when the dial fails, so nothing is in flight.
func TestCancel_DialFailsIsNotPending(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pending, err := NewDialer(DialerConfig{}).Cancel(ctx, addr, 7, 9)
	if err == nil || pending {
		t.Fatalf("Cancel = pending %v, %v; want not pending and an error", pending, err)
	}
}
