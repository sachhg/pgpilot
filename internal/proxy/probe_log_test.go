package proxy

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/sachhg/pgpilot/internal/config"
)

// A TCP health check connects and hangs up without a byte. That's routine, so
// it goes to debug. A client that stops halfway through a packet still warns.
func TestHandle_PreStartupCloseLogLevel(t *testing.T) {
	cases := []struct {
		name     string
		send     []byte
		wantWarn bool
	}{
		{"silent close", nil, false},
		{"half a length prefix", []byte{0, 0}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			srv, err := New(Config{ListenAddr: "127.0.0.1:0", Logger: logger, Users: &config.Config{}})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			clientEnd, serverEnd := net.Pipe()
			done := make(chan struct{})
			go func() {
				srv.handle(context.Background(), serverEnd)
				close(done)
			}()
			if len(tc.send) > 0 {
				if _, err := clientEnd.Write(tc.send); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			_ = clientEnd.Close()
			<-done

			out := buf.String()
			if !strings.Contains(out, "connection closed before startup") {
				t.Fatalf("nothing logged for the closed connection:\n%s", out)
			}
			if got := strings.Contains(out, "level=WARN"); got != tc.wantWarn {
				t.Fatalf("warned = %v, want %v:\n%s", got, tc.wantWarn, out)
			}
		})
	}
}
