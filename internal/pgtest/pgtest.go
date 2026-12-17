// Package pgtest runs a small fake Postgres server for tests of pgpilot's
// backend connections. It answers SSLRequest however it's told to, runs TLS
// after S, authenticates with SCRAM-SHA-256 and answers every simple query
// with one canned row. It records how each connection came in, so a test can
// check that it was encrypted, and every CancelRequest it gets.
package pgtest

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/scram"
)

const (
	sslRequestCode    = 80877103
	cancelRequestCode = 80877102
	scramMechanism    = "SCRAM-SHA-256"
)

// Every connection gets this pid and secret key in BackendKeyData.
const (
	PID       = 1
	SecretKey = 2
)

// Cancel describes one CancelRequest the server got.
type Cancel struct {
	// TLS is set when it came over TLS.
	TLS bool
	// PID and Key are what it carried.
	PID, Key uint32
}

// Options configures a Server.
type Options struct {
	// SSLAnswer is the byte sent back for an SSLRequest. Zero means 'S' when
	// TLS is set and 'N' when it isn't.
	SSLAnswer byte
	// Extra is written in the same write as SSLAnswer, as a broken server or
	// someone in the middle would.
	Extra []byte
	// LateExtra is written a moment after SSLAnswer, once the client has had
	// time to start its handshake. The server then runs the handshake as
	// usual.
	LateExtra []byte
	// TLS is the server config for connections that get 'S'.
	TLS *tls.Config
	// RequireTLS turns away a startup packet that arrives in cleartext.
	RequireTLS bool
	// Password is the SCRAM password every user has.
	Password string
	// Mechanisms is what AuthenticationSASL offers. Empty means
	// SCRAM-SHA-256.
	Mechanisms []string
	// Row is the row every query returns. Empty means a primary's answer to
	// the health query: not in recovery, LSN 0/0, no lag.
	Row []string
}

// Conn describes one connection that got as far as a startup packet.
type Conn struct {
	// TLS is set when the startup packet came over TLS.
	TLS bool
	// Version is the negotiated TLS version.
	Version uint16
	// ServerName is the SNI name the client sent.
	ServerName string
	// ClientCert is the subject of the client cert, if one was presented.
	ClientCert string
	// User is the user in the startup packet.
	User string
	// Authenticated is set once SCRAM succeeded.
	Authenticated bool
}

// Server is a fake Postgres server listening on loopback.
type Server struct {
	ln   net.Listener
	opts Options
	wg   sync.WaitGroup

	mu      sync.Mutex
	conns   []*Conn
	cancels []Cancel
	queries []string
	open    []net.Conn
}

// Start runs a Server until the test ends.
func Start(t testing.TB, opts Options) *Server {
	t.Helper()
	if opts.SSLAnswer == 0 {
		opts.SSLAnswer = 'N'
		if opts.TLS != nil {
			opts.SSLAnswer = 'S'
		}
	}
	if len(opts.Mechanisms) == 0 {
		opts.Mechanisms = []string{scramMechanism}
	}
	if len(opts.Row) == 0 {
		opts.Row = []string{"f", "0/0", "0"}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{ln: ln, opts: opts}
	s.wg.Add(1)
	go s.accept()
	t.Cleanup(s.Close)
	return s
}

// Addr returns the "host:port" the server listens on.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Port returns the port the server listens on.
func (s *Server) Port() string {
	_, port, _ := net.SplitHostPort(s.Addr())
	return port
}

// Conns returns a copy of what's known about each connection so far.
func (s *Server) Conns() []Conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Conn, len(s.conns))
	for i, c := range s.conns {
		out[i] = *c
	}
	return out
}

// Cancels returns the CancelRequests the server has got so far.
func (s *Server) Cancels() []Cancel {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Cancel(nil), s.cancels...)
}

// Queries returns the simple queries the server has got so far.
func (s *Server) Queries() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.queries...)
}

// Close stops the server and drops every connection.
func (s *Server) Close() {
	_ = s.ln.Close()
	s.mu.Lock()
	for _, c := range s.open {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.open = append(s.open, c)
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() { _ = c.Close() }()
			_ = c.SetDeadline(time.Now().Add(30 * time.Second))
			_ = s.serve(c)
		}()
	}
}

// serve runs one connection. It reads startup packets by hand, without any
// buffering, so nothing sent after an SSLRequest is read early.
func (s *Server) serve(raw net.Conn) error {
	conn := raw
	info := &Conn{}
	for {
		code, body, err := readStartup(conn)
		if err != nil {
			return err
		}
		if code == cancelRequestCode && len(body) == 8 {
			// Like Postgres: take it, answer nothing and hang up.
			s.mu.Lock()
			s.cancels = append(s.cancels, Cancel{TLS: info.TLS,
				PID: binary.BigEndian.Uint32(body[0:4]), Key: binary.BigEndian.Uint32(body[4:8])})
			s.mu.Unlock()
			return nil
		}
		if code != sslRequestCode {
			return s.session(conn, info, body)
		}
		if info.TLS {
			return fmt.Errorf("SSLRequest inside TLS")
		}
		answer := append([]byte{s.opts.SSLAnswer}, s.opts.Extra...)
		if _, err := conn.Write(answer); err != nil {
			return err
		}
		if len(s.opts.LateExtra) > 0 {
			// Wait for the client's ClientHello, so the bytes land after
			// its one-byte read, then carry on with a real handshake. If the
			// client fails, it's the bytes that did it.
			time.Sleep(50 * time.Millisecond)
			if _, err := conn.Write(s.opts.LateExtra); err != nil {
				return err
			}
		}
		if s.opts.SSLAnswer != 'S' {
			if s.opts.SSLAnswer == 'N' {
				continue
			}
			return nil
		}
		tc := tls.Server(raw, s.opts.TLS)
		if err := tc.Handshake(); err != nil {
			return err
		}
		st := tc.ConnectionState()
		info.TLS, info.Version, info.ServerName = true, st.Version, st.ServerName
		if len(st.PeerCertificates) > 0 {
			info.ClientCert = st.PeerCertificates[0].Subject.CommonName
		}
		conn = tc
	}
}

// readStartup reads one length-prefixed startup packet and returns its code
// and the rest of it.
func readStartup(r io.Reader) (uint32, []byte, error) {
	var head [8]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(head[:4])
	if n < 8 || n > 10000 {
		return 0, nil, fmt.Errorf("bad startup length %d", n)
	}
	body := make([]byte, n-8)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	return binary.BigEndian.Uint32(head[4:]), body, nil
}

// session handles a startup packet, SCRAM and then simple queries.
func (s *Server) session(conn net.Conn, info *Conn, params []byte) error {
	fields := strings.Split(string(params), "\x00")
	for i := 0; i+1 < len(fields); i += 2 {
		if fields[i] == "user" {
			info.User = fields[i+1]
		}
	}
	s.mu.Lock()
	s.conns = append(s.conns, info)
	s.mu.Unlock()

	be := pgproto3.NewBackend(conn, conn)
	if s.opts.RequireTLS && !info.TLS {
		be.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28000", Message: "pgtest: TLS required"})
		return be.Flush()
	}
	if err := s.scram(be, info); err != nil {
		return err
	}
	for {
		msg, err := be.Receive()
		if err != nil {
			return err
		}
		switch m := msg.(type) {
		case *pgproto3.Query:
			s.mu.Lock()
			s.queries = append(s.queries, m.String)
			s.mu.Unlock()
			if strings.Contains(m.String, "pg_sleep") {
				// Long enough for a test to cancel it. Cancels don't stop it.
				time.Sleep(300 * time.Millisecond)
			}
			switch {
			case strings.TrimSpace(m.String) == ";":
				be.Send(&pgproto3.EmptyQueryResponse{})
			case strings.Contains(m.String, "pg_prepared_statements"):
				// The pool's ping, counting statements made with SQL PREPARE.
				be.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("count"), DataTypeOID: 20, DataTypeSize: 8, TypeModifier: -1}}})
				be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("0")}})
				be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
			default:
				fields := make([]pgproto3.FieldDescription, len(s.opts.Row))
				values := make([][]byte, len(s.opts.Row))
				for i, v := range s.opts.Row {
					fields[i] = pgproto3.FieldDescription{Name: []byte(fmt.Sprintf("c%d", i)), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1}
					values[i] = []byte(v)
				}
				be.Send(&pgproto3.RowDescription{Fields: fields})
				be.Send(&pgproto3.DataRow{Values: values})
				be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
			}
			be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if err := be.Flush(); err != nil {
				return err
			}
		case *pgproto3.Terminate:
			return nil
		default:
			return fmt.Errorf("pgtest: unexpected %T", msg)
		}
	}
}

// scram runs the exchange and, once the client is in, marks info
// authenticated before sending the startup's end, so a test that reads
// Conns as soon as its dial returns sees it.
func (s *Server) scram(be *pgproto3.Backend, info *Conn) error {
	srv, err := scram.NewServer(s.opts.Password, false)
	if err != nil {
		return err
	}
	be.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: s.opts.Mechanisms})
	if err := be.Flush(); err != nil {
		return err
	}
	if err := be.SetAuthType(pgproto3.AuthTypeSASL); err != nil {
		return err
	}
	msg, err := be.Receive()
	if err != nil {
		return err
	}
	first, ok := msg.(*pgproto3.SASLInitialResponse)
	if !ok {
		return fmt.Errorf("want SASLInitialResponse, got %T", msg)
	}
	serverFirst, err := srv.HandleClientFirst(string(first.Data))
	if err != nil {
		return err
	}
	be.Send(&pgproto3.AuthenticationSASLContinue{Data: []byte(serverFirst)})
	if err := be.Flush(); err != nil {
		return err
	}
	if err := be.SetAuthType(pgproto3.AuthTypeSASLContinue); err != nil {
		return err
	}
	if msg, err = be.Receive(); err != nil {
		return err
	}
	final, ok := msg.(*pgproto3.SASLResponse)
	if !ok {
		return fmt.Errorf("want SASLResponse, got %T", msg)
	}
	serverFinal, err := srv.HandleClientFinal(string(final.Data))
	if err != nil {
		return err
	}
	s.mu.Lock()
	info.Authenticated = true
	s.mu.Unlock()
	be.Send(&pgproto3.AuthenticationSASLFinal{Data: []byte(serverFinal)})
	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.ParameterStatus{Name: "server_version", Value: "16.0"})
	be.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	be.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	be.Send(&pgproto3.BackendKeyData{ProcessID: PID, SecretKey: SecretKey})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	return be.Flush()
}
