// Package backend opens and authenticates pgpilot's own connections to a
// PostgreSQL backend, over TLS when backend_tls asks for it and with
// SCRAM-SHA-256, leaving them ready to relay client traffic. The connections
// are what the pool manages. Every one of them is opened by a Dialer.
package backend

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/scram"
	"github.com/sachhg/pgpilot/internal/tlsconf"
)

// protocolVersion3 is the PostgreSQL 3.0 protocol version.
const protocolVersion3 = 196608

const (
	scramMechanism     = "SCRAM-SHA-256"
	scramPlusMechanism = "SCRAM-SHA-256-PLUS"
)

// Conn is an authenticated backend connection, quiescent at ReadyForQuery. It
// implements pool.Conn.
type Conn struct {
	raw    net.Conn
	params map[string]string
	pid    uint32
	key    uint32

	// tlsSrc and tlsGen say which backend_tls settings this connection was
	// dialed under, so Stale can tell when a reload changed them.
	tlsSrc *tlsconf.Client
	tlsGen uint64

	// trusted is set when the server let this connection in without a
	// password exchange although pgpilot had a password, which only
	// backend_auth.allow_trust permits. allowTrust is the dialer's current
	// setting, so Stale can retire the connection once it's turned off.
	trusted    bool
	allowTrust *atomic.Bool
	stmts      Statements
	// noDO is set once the server turned out to have no PL/pgSQL, which the
	// statement resets need. Those fall back to DISCARD ALL from then on.
	noDO bool
}

// Statements returns the prepared statements pgpilot has created on this
// connection. Reset and DiscardAll clear it along with the server's copy.
func (c *Conn) Statements() *Statements { return &c.stmts }

// Close closes the underlying connection.
func (c *Conn) Close() error { return c.raw.Close() }

// NetConn returns the connection for byte-level relaying: the TLS connection
// when the backend runs TLS, so reads and writes carry plain protocol bytes
// either way. The backend is quiescent at ReadyForQuery when Dial returns, so
// no protocol bytes are buffered ahead.
func (c *Conn) NetConn() net.Conn { return c.raw }

// Params returns the ParameterStatus values the backend reported during startup.
func (c *Conn) Params() map[string]string { return c.params }

// authenticate sends the startup packet and runs authentication through to
// ReadyForQuery. It only accepts AuthenticationOk once the server has proved
// it knows the password: when SCRAM started, the server signature in
// SASLFinal has to check out first. Without that, under backend_tls prefer or
// require, anything in the path could answer AuthenticationOk and stand in
// for the database. A server that skips authentication altogether (trust in
// pg_hba.conf) is refused too, when there's a password to check it with,
// unless allowTrust is set.
func (c *Conn) authenticate(user, password, database string, allowTrust bool) error {
	fe := pgproto3.NewFrontend(c.raw, c.raw)
	fe.Send(&pgproto3.StartupMessage{
		ProtocolVersion: protocolVersion3,
		Parameters:      map[string]string{"user": user, "database": database},
	})
	if err := fe.Flush(); err != nil {
		return fmt.Errorf("backend: send startup: %w", err)
	}

	const (
		authNone      = iota // no authentication request yet
		authSent             // SASLInitialResponse sent
		authContinued        // SASLResponse sent
		authVerified         // server signature checked
		authOk               // AuthenticationOk accepted
	)
	state := authNone
	var sc *scram.Client
	for {
		msg, err := fe.Receive()
		if err != nil {
			return fmt.Errorf("backend: receive during startup: %w", err)
		}
		switch m := msg.(type) {
		case *pgproto3.AuthenticationSASL:
			if state != authNone {
				return fmt.Errorf("backend: unexpected second SASL request")
			}
			if !slices.Contains(m.AuthMechanisms, scramMechanism) {
				if slices.Contains(m.AuthMechanisms, scramPlusMechanism) {
					return fmt.Errorf("backend: server only offers %s, which needs channel binding, and pgpilot doesn't do channel binding to backends yet; allow %s for this role", scramPlusMechanism, scramMechanism)
				}
				return fmt.Errorf("backend: server offered unsupported SASL mechanisms %v", m.AuthMechanisms)
			}
			sc, err = scram.NewClient(password)
			if err != nil {
				return err
			}
			fe.Send(&pgproto3.SASLInitialResponse{AuthMechanism: scramMechanism, Data: []byte(sc.FirstMessage())})
			if err := fe.Flush(); err != nil {
				return err
			}
			state = authSent
		case *pgproto3.AuthenticationSASLContinue:
			if state != authSent {
				return fmt.Errorf("backend: unexpected SASL continue")
			}
			final, err := sc.HandleServerFirst(string(m.Data))
			if err != nil {
				return err
			}
			fe.Send(&pgproto3.SASLResponse{Data: []byte(final)})
			if err := fe.Flush(); err != nil {
				return err
			}
			state = authContinued
		case *pgproto3.AuthenticationSASLFinal:
			if state != authContinued {
				return fmt.Errorf("backend: unexpected SASL final")
			}
			if err := sc.HandleServerFinal(string(m.Data)); err != nil {
				return err
			}
			state = authVerified
		case *pgproto3.AuthenticationOk:
			switch {
			case state == authVerified:
			case state == authNone && password == "":
				// No password to check the server with.
			case state == authNone && allowTrust:
				c.trusted = true
			case state == authNone:
				return fmt.Errorf("backend: server let %q in without asking for a password (trust auth?); refusing, since anything in the path could do the same. Set backend_auth.allow_trust if the server really uses trust", user)
			default:
				return fmt.Errorf("backend: server sent AuthenticationOk before finishing SCRAM, so it never proved it knows the password; refusing the connection")
			}
			state = authOk
		case *pgproto3.ParameterStatus:
			c.params[m.Name] = m.Value
		case *pgproto3.BackendKeyData:
			c.pid, c.key = m.ProcessID, m.SecretKey
		case *pgproto3.ReadyForQuery:
			if state != authOk {
				return fmt.Errorf("backend: ReadyForQuery before AuthenticationOk")
			}
			return nil
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("backend: server rejected connection: %s %s", m.Code, m.Message)
		case *pgproto3.NoticeResponse:
			// ignore
		default:
			return fmt.Errorf("backend: unexpected message %T during startup", msg)
		}
	}
}

// Reset returns the connection to a clean state for reuse by another client: it
// rolls back any open transaction and discards session state (prepared
// statements, temp tables, LISTEN registrations, session GUCs), reading to
// ReadyForQuery. Callers should reuse the connection only when Reset succeeds.
//
// ROLLBACK and DISCARD ALL are sent as separate simple queries: combined into
// one multi-statement query they would run inside an implicit transaction block,
// which DISCARD ALL forbids.
func (c *Conn) Reset(ctx context.Context) error {
	fe, restore := c.frontend(ctx)
	defer restore()
	c.stmts.Clear()
	if err := runSimple(fe, "ROLLBACK"); err != nil {
		return fmt.Errorf("backend: reset rollback: %w", err)
	}
	if err := runSimple(fe, "DISCARD ALL"); err != nil {
		return fmt.Errorf("backend: reset discard: %w", err)
	}
	return nil
}

// DiscardAll clears session state (prepared statements, temp tables, LISTEN
// registrations, session GUCs, advisory locks) with a single DISCARD ALL. It is
// used to clean a connection between transactions in transaction pooling, where
// the connection is known to be idle (no open transaction to roll back first).
func (c *Conn) DiscardAll(ctx context.Context) error {
	fe, restore := c.frontend(ctx)
	defer restore()
	c.stmts.Clear()
	if err := runSimple(fe, "DISCARD ALL"); err != nil {
		return fmt.Errorf("backend: discard all: %w", err)
	}
	return nil
}

// plantedCount counts statements made with SQL PREPARE under one of
// pgpilot's names. Only a client working around pgpilot can make one (a DO
// block or a function can run PREPARE where pgpilot can't see it), and if it
// did, the connection's cache can't be trusted.
const plantedCount = "SELECT pg_catalog.count(*) FROM pg_catalog.pg_prepared_statements " +
	"WHERE from_sql AND pg_catalog.left(name, 8) OPERATOR(pg_catalog.=) '" + StatementPrefix + "'"

// deallocateWhere deallocates every prepared statement that cond picks out of
// pg_prepared_statements.
func deallocateWhere(cond string) string {
	return "DO $pgpilot$DECLARE r record; BEGIN " +
		"FOR r IN SELECT name FROM pg_catalog.pg_prepared_statements WHERE " + cond + " " +
		"LOOP EXECUTE pg_catalog.format('DEALLOCATE %I', r.name); END LOOP; END$pgpilot$"
}

// discardKeepingStatements is DISCARD ALL without DEALLOCATE ALL and DISCARD
// PLANS, which are the parts that drop prepared statements and their plans.
// In their place it deallocates every statement that isn't one of pgpilot's
// shared ones: anything made with SQL PREPARE (from_sql), which a client can
// hide from detection inside a DO block or a function, and any other
// protocol-level name, which covers a session's private pgpilot_p statements.
// It starts by counting planted statements, so the cache can be cleared if
// there were any. As one simple query it runs in an implicit transaction
// block, which every part of it allows (DISCARD ALL itself doesn't).
// Everything is schema-qualified, so a search_path can't redirect it.
var discardKeepingStatements = plantedCount + "; " +
	"CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL; UNLISTEN *; " +
	"SELECT pg_catalog.pg_advisory_unlock_all(); DISCARD TEMP; DISCARD SEQUENCES; " +
	deallocateWhere("from_sql OR name OPERATOR(pg_catalog.!~) '^"+StatementPrefix+"[0-9]+$'")

// DiscardKeepingStatements clears session state like DiscardAll but leaves the
// shared prepared statements pgpilot created, and their plans, in place for
// the next client. Transaction pooling uses it between transactions when it
// routes named statements: those statements are pgpilot's, not the client's,
// and were parsed outside any transaction on a clean connection, so they're
// safe to share.
func (c *Conn) DiscardKeepingStatements(ctx context.Context) error {
	return c.resetStatements(ctx, discardKeepingStatements)
}

func (c *Conn) resetStatements(ctx context.Context, sql string) error {
	fe, restore := c.frontend(ctx)
	defer restore()
	if !c.noDO {
		row, err := runSimpleRow(fe, sql)
		if err == nil {
			if len(row) > 0 && row[0] != "0" {
				c.stmts.Clear() // someone planted a statement under one of our names
			}
			return nil
		}
		if !isNoPlpgsql(err) {
			c.stmts.Clear()
			return fmt.Errorf("backend: reset statements: %w", err)
		}
		c.noDO = true
	}
	// No PL/pgSQL, so no way to pick statements out: drop them all.
	c.stmts.Clear()
	if err := runSimple(fe, "DISCARD ALL"); err != nil {
		return fmt.Errorf("backend: discard all: %w", err)
	}
	return nil
}

// isNoPlpgsql reports whether err says the server has no PL/pgSQL.
func isNoPlpgsql(err error) bool {
	var se *ServerError
	return errors.As(err, &se) && se.Code == "42704" && strings.Contains(se.Message, "plpgsql")
}

// pingSQL is the pool's check on a connection it's about to hand out again.
// Besides showing the connection is alive, it counts statements made with SQL
// PREPARE. A session that returned the connection cleanly never leaves one:
// a visible PREPARE pins the session, and a pinned connection is reset with
// DISCARD ALL. So one that's there was hidden from pgpilot, in a DO block, a
// function or a trigger, and it may sit under one of pgpilot's statement
// names, waiting for the next session to run it. Like any simple query it
// drops the unnamed statement and keeps named ones.
const pingSQL = "SELECT pg_catalog.count(*) FROM pg_catalog.pg_prepared_statements WHERE from_sql"

// ErrHiddenStatements is Ping's error for a connection that holds statements
// made with SQL PREPARE behind pgpilot's back. The pool discards it.
var ErrHiddenStatements = errors.New("backend: connection holds statements made with SQL PREPARE")

// Ping checks the connection is alive and at a clean ReadyForQuery state, and
// that nothing hidden from pgpilot prepared statements on it (see pingSQL).
// It's one round trip, and it works on a hot standby. It is the pool's health
// check: any error discards the connection.
func (c *Conn) Ping(ctx context.Context) error {
	fe, restore := c.frontend(ctx)
	defer restore()
	row, err := runSimpleRow(fe, pingSQL)
	if err != nil {
		return fmt.Errorf("backend: ping: %w", err)
	}
	if len(row) != 1 {
		return fmt.Errorf("backend: ping: unexpected reply %q", row)
	}
	if row[0] != "0" {
		return ErrHiddenStatements
	}
	return nil
}

// QueryRow runs a simple query and returns the first row's column values as
// strings (a NULL value becomes ""). It is used by the health poller.
func (c *Conn) QueryRow(ctx context.Context, sql string) ([]string, error) {
	fe, restore := c.frontend(ctx)
	defer restore()
	fe.Send(&pgproto3.Query{String: sql})
	if err := fe.Flush(); err != nil {
		return nil, fmt.Errorf("backend: query flush: %w", err)
	}
	var row []string
	for {
		msg, err := fe.Receive()
		if err != nil {
			return nil, fmt.Errorf("backend: query receive: %w", err)
		}
		switch m := msg.(type) {
		case *pgproto3.DataRow:
			if row == nil {
				row = make([]string, len(m.Values))
				for i, v := range m.Values {
					if v != nil {
						row[i] = string(v)
					}
				}
			}
		case *pgproto3.ReadyForQuery:
			return row, nil
		case *pgproto3.ErrorResponse:
			return nil, fmt.Errorf("backend: query error: %s %s", m.Code, m.Message)
		}
	}
}

// frontend returns a pgproto3 Frontend over the connection, applying ctx's
// deadline for the duration; restore clears it.
func (c *Conn) frontend(ctx context.Context) (fe *pgproto3.Frontend, restore func()) {
	fe = pgproto3.NewFrontend(c.raw, c.raw)
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.raw.SetDeadline(deadline)
		return fe, func() { _ = c.raw.SetDeadline(time.Time{}) }
	}
	return fe, func() {}
}

// runSimple sends one simple query and reads until ReadyForQuery, returning an
// error only on ErrorResponse (notices and command tags are ignored).
func runSimple(fe *pgproto3.Frontend, sql string) error {
	_, err := runSimpleRow(fe, sql)
	return err
}

// ServerError is an ErrorResponse from the backend.
type ServerError struct{ Code, Message string }

func (e *ServerError) Error() string { return e.Code + " " + e.Message }

// runSimpleRow runs a simple query to ReadyForQuery and returns the first row
// any of its statements returned, and the first error.
func runSimpleRow(fe *pgproto3.Frontend, sql string) (row []string, err error) {
	fe.Send(&pgproto3.Query{String: sql})
	if err := fe.Flush(); err != nil {
		return nil, err
	}
	for {
		msg, rerr := fe.Receive()
		if rerr != nil {
			return nil, rerr
		}
		switch m := msg.(type) {
		case *pgproto3.DataRow:
			if row == nil {
				row = make([]string, len(m.Values))
				for i, v := range m.Values {
					row[i] = string(v)
				}
			}
		case *pgproto3.ErrorResponse:
			if err == nil {
				err = &ServerError{Code: m.Code, Message: m.Message}
			}
		case *pgproto3.ReadyForQuery:
			return row, err
		}
	}
}
