package proxy

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/config"
)

// startupWith encodes a StartupMessage with any protocol version and the
// parameters in order.
func startupWith(version uint32, kv ...string) []byte {
	var body []byte
	for _, s := range kv {
		body = append(body, s...)
		body = append(body, 0)
	}
	return buildStartup(version, append(body, 0))
}

// readNegotiate reads a NegotiateProtocolVersion straight off conn and
// returns the version and options it names, or fails if the next message
// is something else.
func readNegotiate(t *testing.T, conn net.Conn) (uint32, []string) {
	t.Helper()
	var hdr [5]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		t.Fatal(err)
	}
	body := make([]byte, binary.BigEndian.Uint32(hdr[1:])-4)
	if _, err := io.ReadFull(conn, body); err != nil {
		t.Fatal(err)
	}
	if hdr[0] != 'v' {
		t.Fatalf("got message %q (%q), want NegotiateProtocolVersion", hdr[0], body)
	}
	version := binary.BigEndian.Uint32(body[0:4])
	n := binary.BigEndian.Uint32(body[4:8])
	names := strings.Split(strings.TrimSuffix(string(body[8:]), "\x00"), "\x00")
	if n == 0 {
		names = nil
	}
	if len(names) != int(n) {
		t.Fatalf("NegotiateProtocolVersion says %d options and lists %q", n, names)
	}
	return version, names
}

// A client that asks for protocol 3.2 (libpq 18 with max_protocol_version
// set) is told 3.0, like Postgres tells it, and carries on.
func TestStartup_NewerMinorIsNegotiatedDown(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeSession, 1)
	for _, tc := range []struct {
		version uint32
		kv      []string
		want    []string
	}{
		{3<<16 | 2, nil, nil},
		{3<<16 | 2, []string{"_pq_.test_protocol_negotiation", "x"}, []string{"_pq_.test_protocol_negotiation"}},
		{3 << 16, []string{"_pq_.b", "1", "_pq_.a", "2"}, []string{"_pq_.a", "_pq_.b"}},
		{3<<16 | 9999, nil, nil},
	} {
		conn, err := net.Dial("tcp", fc.addr)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		kv := append([]string{"user", fakeUser, "database", fakeUser}, tc.kv...)
		if _, err := conn.Write(startupWith(tc.version, kv...)); err != nil {
			t.Fatal(err)
		}
		version, names := readNegotiate(t, conn)
		if version != 3<<16 || !reflect.DeepEqual(names, tc.want) {
			t.Fatalf("version %d.%d: NegotiateProtocolVersion(%d, %q), want (196608, %q)",
				tc.version>>16, tc.version&0xffff, version, names, tc.want)
		}
		fe := pgproto3.NewFrontend(conn, conn)
		if err := scramHandshakeOn(fe, fakePassword); err != nil {
			t.Fatalf("auth after negotiating: %v", err)
		}
		c := &fakeClient{t: t, conn: conn, fe: fe}
		c.untilReady()
		if server := c.servedBy("SELECT 1"); server != "primary" {
			t.Fatalf("query after negotiating served by %q", server)
		}
		_ = conn.Close()
	}
}

// A plain 3.0 startup gets no NegotiateProtocolVersion.
func TestStartup_Plain30IsNotNegotiated(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeSession, 1)
	conn, err := net.Dial("tcp", fc.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(startupWith(3<<16, "user", fakeUser)); err != nil {
		t.Fatal(err)
	}
	if err := scramHandshakeOn(pgproto3.NewFrontend(conn, conn), fakePassword); err != nil {
		t.Fatalf("plain 3.0 startup: %v", err)
	}
}

// Another major version is refused with Postgres's error.
func TestStartup_OtherMajorIsRefused(t *testing.T) {
	fc := startFakeModeProxy(t, config.ModeSession, 1)
	for _, version := range []uint32{2 << 16, 4 << 16} {
		conn, err := net.Dial("tcp", fc.addr)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Write(startupWith(version, "user", fakeUser)); err != nil {
			t.Fatal(err)
		}
		expectError(t, conn, "0A000")
		_ = conn.Close()
	}
}

func TestParseStartupParams_Malformed(t *testing.T) {
	for name, body := range map[string][]byte{
		"no terminator":       []byte("user\x00alice\x00"),
		"name with no value":  []byte("user\x00alice\x00database\x00"),
		"bytes after the end": []byte("user\x00alice\x00\x00junk"),
	} {
		pkt := startupPacket{raw: buildStartup(3<<16, body), code: 3 << 16}
		if _, err := parseStartupParams(pkt); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
	pkt := startupPacket{raw: startupWith(3<<16, "user", "alice", "options", ""), code: 3 << 16}
	params, err := parseStartupParams(pkt)
	if err != nil || params["user"] != "alice" || params["options"] != "" || len(params) != 2 {
		t.Fatalf("params = %v, %v", params, err)
	}
}

func TestNegotiateProtocolVersion_Encoding(t *testing.T) {
	got := negotiateProtocolVersion(protocolVersion30, []string{"_pq_.a"})
	want := []byte{'v', 0, 0, 0, 19, 0, 3, 0, 0, 0, 0, 0, 1, '_', 'p', 'q', '_', '.', 'a', 0}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
