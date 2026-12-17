//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/proxy"
	"github.com/sachhg/pgpilot/internal/scram"
)

// A client asking for protocol 3.2 with a protocol option, as libpq 18
// does with max_protocol_version=latest, is told 3.0 and the option is
// unrecognized, as Postgres would tell it. Then it logs in and runs a query
// against the real cluster at 3.0. This is the wire-level version of what
// TestProto32_Libpq18 does with psql 18, so it runs in CI too.
func TestProto32_NegotiatedDownToThreeZero(t *testing.T) {
	requireCluster(t)
	port := startProxy(t, config.ModeSession, 2)
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	var body []byte
	for _, s := range []string{"user", pgUser, "database", pgDB, "_pq_.test_protocol_negotiation", "on"} {
		body = append(append(body, s...), 0)
	}
	body = append(body, 0)
	startup := binary.BigEndian.AppendUint32(nil, uint32(8+len(body)))
	startup = binary.BigEndian.AppendUint32(startup, 3<<16|2)
	if _, err := conn.Write(append(startup, body...)); err != nil {
		t.Fatal(err)
	}

	var hdr [5]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		t.Fatal(err)
	}
	msg := make([]byte, binary.BigEndian.Uint32(hdr[1:])-4)
	if _, err := io.ReadFull(conn, msg); err != nil {
		t.Fatal(err)
	}
	if hdr[0] != 'v' {
		t.Fatalf("got %q %q, want NegotiateProtocolVersion", hdr[0], msg)
	}
	if version, n := binary.BigEndian.Uint32(msg[0:4]), binary.BigEndian.Uint32(msg[4:8]); version != 3<<16 || n != 1 ||
		!bytes.Equal(msg[8:], []byte("_pq_.test_protocol_negotiation\x00")) {
		t.Fatalf("NegotiateProtocolVersion %q, want 3.0 and the option unrecognized", msg)
	}

	fe := pgproto3.NewFrontend(conn, conn)
	if err := scramLogin(fe, pgPass); err != nil {
		t.Fatalf("login at 3.0: %v", err)
	}
	fe.Send(&pgproto3.Query{String: "SELECT 'ok'"})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}
	got := ""
	for {
		m, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		switch m := m.(type) {
		case *pgproto3.DataRow:
			got = string(m.Values[0])
		case *pgproto3.ErrorResponse:
			t.Fatalf("query: %s %s", m.Code, m.Message)
		}
		if _, ok := m.(*pgproto3.ReadyForQuery); ok {
			break
		}
	}
	if got != "ok" {
		t.Fatalf("query returned %q", got)
	}
}

// scramLogin runs the client side of SCRAM-SHA-256 on fe and reads to the
// first ReadyForQuery.
func scramLogin(fe *pgproto3.Frontend, password string) error {
	m, err := fe.Receive()
	if err != nil {
		return err
	}
	if _, ok := m.(*pgproto3.AuthenticationSASL); !ok {
		return fmt.Errorf("got %T, want AuthenticationSASL", m)
	}
	c, err := scram.NewClient(password)
	if err != nil {
		return err
	}
	fe.Send(&pgproto3.SASLInitialResponse{AuthMechanism: "SCRAM-SHA-256", Data: []byte(c.FirstMessage())})
	if err := fe.Flush(); err != nil {
		return err
	}
	if m, err = fe.Receive(); err != nil {
		return err
	}
	cont, ok := m.(*pgproto3.AuthenticationSASLContinue)
	if !ok {
		return fmt.Errorf("got %T, want AuthenticationSASLContinue", m)
	}
	final, err := c.HandleServerFirst(string(cont.Data))
	if err != nil {
		return err
	}
	fe.Send(&pgproto3.SASLResponse{Data: []byte(final)})
	if err := fe.Flush(); err != nil {
		return err
	}
	for {
		m, err := fe.Receive()
		if err != nil {
			return err
		}
		switch m := m.(type) {
		case *pgproto3.AuthenticationSASLFinal:
			if err := c.HandleServerFinal(string(m.Data)); err != nil {
				return err
			}
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("%s %s", m.Code, m.Message)
		case *pgproto3.ReadyForQuery:
			return nil
		}
	}
}

// pg18 is a throwaway Postgres 18 container, for libpq 18 and for the
// release race against the newest server. It only runs where the
// postgres:18 image is already on the machine; nothing gets pulled.
type pg18 struct {
	name string
	addr string
}

func startPG18(t *testing.T) pg18 {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not on PATH")
	}
	if err := exec.Command("docker", "image", "inspect", "postgres:18").Run(); err != nil {
		t.Skip("no postgres:18 image here; `docker pull postgres:18` to run this")
	}
	name := fmt.Sprintf("pgpilot-test-pg18-%d", time.Now().UnixNano())
	out, err := exec.Command("docker", "run", "-d", "--rm", "--name", name,
		"--add-host=host.docker.internal:host-gateway",
		"-e", "POSTGRES_USER="+pgUser, "-e", "POSTGRES_PASSWORD="+pgPass, "-e", "POSTGRES_DB="+pgDB,
		"-p", "127.0.0.1::5432", "postgres:18").CombinedOutput()
	if err != nil {
		t.Fatalf("start postgres:18: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	out, err = exec.Command("docker", "port", name, "5432/tcp").Output()
	if err != nil {
		t.Fatalf("docker port: %v", err)
	}
	addr := strings.TrimSpace(strings.Split(string(out), "\n")[0])
	// The entrypoint restarts the server once after initdb, so wait for
	// the real one: ready inside, and reachable over TCP from here.
	deadline := time.Now().Add(60 * time.Second)
	for {
		err := exec.Command("docker", "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", pgUser).Run()
		if err == nil {
			d := backend.NewDialer(backend.DialerConfig{})
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			c, derr := d.Dial(ctx, addr, pgUser, pgPass, pgDB)
			cancel()
			if derr == nil {
				_ = c.Close()
				return pg18{name: name, addr: addr}
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("postgres:18 never came up")
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// startProxyOn runs a proxy in front of primary, with no TLS to it.
func startProxyOn(t *testing.T, primary, mode string, maxSize int) int {
	t.Helper()
	cfg := &config.Config{Listen: "0.0.0.0:0", Primary: primary,
		Users: []config.User{{Name: pgUser, Password: pgPass}}, Pool: config.Pool{Mode: mode}}
	mgr := backend.NewManager(cfg.Primary, map[string]string{pgUser: pgPass}, backend.NewDialer(backend.DialerConfig{}),
		backend.PoolConfig{MaxSize: maxSize, AcquireTimeout: 5 * time.Second, IdleTimeout: time.Minute})
	t.Cleanup(mgr.Close)
	srv, err := proxy.New(proxy.Config{ListenAddr: cfg.Listen, Users: cfg, Manager: mgr,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := srv.Listen()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return addr.(*net.TCPAddr).Port
}

// psql 18 logs in through pgpilot with its default protocol settings and
// when it asks for 3.2 or the latest version.
func TestProto32_Libpq18(t *testing.T) {
	requireCluster(t)
	pg := startPG18(t)
	port := startProxy(t, config.ModeSession, 2)
	for _, extra := range []string{"", " max_protocol_version=latest", " max_protocol_version=3.2"} {
		dsn := fmt.Sprintf("host=host.docker.internal port=%d user=%s password=%s dbname=%s sslmode=disable%s",
			port, pgUser, pgPass, pgDB, extra)
		out, err := exec.Command("docker", "exec", pg.name, "psql", dsn, "-Atc", "SELECT 'ok'").CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != "ok" {
			t.Errorf("psql 18 with%q: %v %s", extra, err, out)
		}
	}
}

// The release race of TestCancel_NextClientOnTheBackendIsClean, against
// Postgres 18.
func TestProto32_CancelRacePG18(t *testing.T) {
	pg := startPG18(t)
	port := startProxyOn(t, pg.addr, config.ModeTransaction, 1)
	a := connectCancelling(t, port)
	checkClean(t, a)
	b := connectCancelling(t, port)
	checkClean(t, b)
	timeOut(t, a, "SELECT pg_sleep(30)")
	checkClean(t, b)

	aPg := a.PgConn()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var cancels atomic.Int64
	loop := func(f func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					f()
				}
			}
		}()
	}
	loop(func() { _, _ = a.Exec(context.Background(), "SELECT 1") })
	loop(func() { _ = aPg.CancelRequest(context.Background()); cancels.Add(1) })
	deadline := time.Now().Add(5 * time.Second)
	n := 0
	for ; time.Now().Before(deadline); n++ {
		if _, err := b.Exec(context.Background(), "SELECT pg_sleep(0.001)"); err != nil {
			t.Errorf("b's query %d: %v", n, err)
			break
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("PG18: b ran %d sleeps while a sent %d cancels", n, cancels.Load())
}
