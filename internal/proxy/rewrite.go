package proxy

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgproto3"
	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/pgtree"
	"github.com/sachhg/pgpilot/internal/protocol"
)

// noneName is a statement name pgpilot never creates. A Close of it does
// nothing, and a Bind or Describe of it fails the way a missing statement
// does.
const noneName = backend.StatementPrefix + "none"

// namedStmt is a named prepared statement as a client parsed it.
type namedStmt struct {
	sql    string
	oids   []uint32
	key    backend.StatementKey
	class  classify.Class
	breaks bool
	fx     *effects // what running it does to prepared statements, if anything
}

// unnamedStmt is the unnamed prepared statement as the client last parsed it.
// Pooled backends don't keep it: a connection that goes back to the pool is
// pinged with a simple query on its next acquire, and a simple query drops the
// unnamed statement. So routing keeps the Parse and replays it in front of any
// batch that uses the statement on a backend that doesn't have it.
type unnamedStmt struct {
	parse  []byte // the client's Parse message, replayed as is
	sql    string
	class  classify.Class
	breaks bool
	fx     *effects
	// on is the connection that has the statement right now, nil once that
	// connection goes back to the pool.
	on *backend.Conn
}

// sessionStmts is a session's prepared statements as its client sees them,
// by the client's names. Which backend has them under which name is up to
// each connection's backend.Statements, except for private statements: the
// ones parsed inside a transaction or a pinned session, which only this
// session may use, and only while it holds the connection. The relay
// goroutine of a stream or a pinned session updates it while requests are
// built, so it locks.
type sessionStmts struct {
	mu      sync.Mutex
	named   map[string]*namedStmt
	unnamed *unnamedStmt
	// private maps statements to their private names on privateOn.
	private   map[*namedStmt]string
	privateOn *backend.Conn
}

func (ss *sessionStmts) get(name string) *namedStmt {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.named[name]
}

// put sets name to st, or forgets it when st is nil.
func (ss *sessionStmts) put(name string, st *namedStmt) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if st == nil {
		delete(ss.named, name)
		return
	}
	if ss.named == nil {
		ss.named = make(map[string]*namedStmt)
	}
	ss.named[name] = st
}

// undoParse forgets name if it still means st: its Parse didn't go through.
func (ss *sessionStmts) undoParse(name string, st *namedStmt) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.named[name] == st {
		delete(ss.named, name)
	}
}

// undoClose brings st back as name if nothing took the name since: its Close
// didn't go through.
func (ss *sessionStmts) undoClose(name string, st *namedStmt) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if _, taken := ss.named[name]; !taken {
		if ss.named == nil {
			ss.named = make(map[string]*namedStmt)
		}
		ss.named[name] = st
	}
}

func (ss *sessionStmts) clearNamed() {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.named = nil
}

func (ss *sessionStmts) getUnnamed() (u *unnamedStmt, on *backend.Conn) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.unnamed == nil {
		return nil, nil
	}
	return ss.unnamed, ss.unnamed.on
}

func (ss *sessionStmts) setUnnamed(u *unnamedStmt) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.unnamed = u
}

// unnamedOn records that conn has u, if u is still the unnamed statement.
func (ss *sessionStmts) unnamedOn(u *unnamedStmt, conn *backend.Conn) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.unnamed == u {
		u.on = conn
	}
}

// getPrivate returns st's private name on conn, if it has one.
func (ss *sessionStmts) getPrivate(st *namedStmt, conn *backend.Conn) (string, bool) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.privateOn != conn {
		return "", false
	}
	name, ok := ss.private[st]
	return name, ok
}

// setPrivate records that conn has st under the private name. A private
// statement left over from another connection is already orphaned there.
func (ss *sessionStmts) setPrivate(st *namedStmt, conn *backend.Conn, name string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.privateOn != conn {
		ss.private, ss.privateOn = nil, conn
	}
	if ss.private == nil {
		ss.private = make(map[*namedStmt]string)
	}
	if old, ok := ss.private[st]; ok && old != name {
		conn.Statements().Orphan(old)
	}
	ss.private[st] = name
}

// dropPrivate forgets st's private name if it's still name.
func (ss *sessionStmts) dropPrivate(st *namedStmt, name string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.private[st] == name {
		delete(ss.private, st)
	}
}

// clearPrivate forgets every private statement on conn, which the server
// dropped.
func (ss *sessionStmts) clearPrivate(conn *backend.Conn) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.privateOn == conn {
		ss.private = nil
	}
}

// left records that the session let go of conn. It loses the unnamed
// statement on its next acquire, and the session's private statements there
// are closed by whoever acquires it next.
func (ss *sessionStmts) left(conn *backend.Conn) {
	if conn == nil {
		return
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.unnamed != nil && ss.unnamed.on == conn {
		ss.unnamed.on = nil
	}
	if ss.privateOn == conn {
		for _, name := range ss.private {
			conn.Statements().Orphan(name)
		}
		ss.private, ss.privateOn = nil, nil
	}
}

// rewriter turns a session's messages into what one backend connection
// needs: client statement names become the connection's own names for the
// same statements, a statement the connection doesn't have yet is parsed
// there first, and every message is recorded on the tracker so the relay
// can match the replies. One rewriter serves one request, or a stream or a
// pinned session for as long as it lasts.
//
// A client's Parse and Close take effect on the session's statements when
// the request is committed, and are undone when the server skips or rejects
// them. A statement is added to the connection's cache only once its
// ParseComplete is seen.
//
// Statements are only shared, through the connection's cache, when they're
// parsed in a known context: the session was idle when the request started
// (no transaction open, not pinned) and nothing in the request has run yet.
// Anything else (a Parse inside a transaction, after an Execute or a Query
// in the same request, or in a pinned session) is parsed for real under a
// private name, so its context can't leak into another session and the
// server gets to refuse it (25P02 in an aborted transaction, say).
type rewriter struct {
	ss    *sessionStmts
	conn  *backend.Conn
	cache *backend.Statements
	tr    *tracker
	named bool // named statements are routed (max_prepared_statements > 0)
	limit int  // max_prepared_statements
	// classify says where a statement may run and whether it leaves session
	// state behind.
	classify func(sql string) (classify.Class, bool)

	// shared is set when the session started this request idle and unpinned.
	// ran is set once something that can change the session's context (an
	// Execute, a Query, a FunctionCall) has gone out.
	shared bool
	ran    bool

	// hoist puts the statements a unit needs at the start of the unit rather
	// than right before the message that needs them. Only a batch built whole
	// can do that. A replay at the start of a unit can't be skipped because of
	// an error earlier in it.
	hoist bool
	out   []byte
	unit  []byte  // hoist: the unit being built
	unitQ []*sent //
	pre   []byte  // hoist: what goes in front of it
	preQ  []*sent //

	// unitKeys are shared statements on conn for the rest of this unit:
	// replayed, or parsed by the client, since the last Sync. If one of them
	// failed or was skipped, so is everything after it in the unit. A replay
	// isn't trusted past its unit: if it failed, the next unit replays again
	// and the client sees why.
	unitKeys map[backend.StatementKey]string
	// unitPrivate are private replays in this unit, the same way.
	unitPrivate map[*namedStmt]string
	// parsedBy are the client's own Parses in this rewriter, by statement.
	// A later Bind of one counts on it whatever unit it's in: if the Parse
	// failed, the client's statement doesn't exist and the server says so.
	parsedBy map[*namedStmt]string
	// closedKeys are statements the client closed here. Parsing one again
	// gets a real Parse: a client that closes and re-prepares wants it fresh.
	closedKeys map[backend.StatementKey]bool
	used       map[backend.StatementKey]bool // statements this request relies on
	fresh      int                           // new shared statements this request adds

	// unnamedSet is set once the unnamed statement is accounted for here:
	// parsed, replayed, closed or dropped by a simple query. curUnnamed is
	// the one parsed here, if any.
	unnamedSet bool
	curUnnamed *unnamedStmt
	// portalFx are the effects of the statements portals were bound from.
	// portalWrap are the client statements a portal's statement names, parsed
	// under the client's names before its Bind and closed after its Execute.
	portalFx   map[string]*effects
	portalWrap map[string][]around

	// overlay holds the client's Parses (and Closes, as nil) not committed to
	// the session yet.
	overlay map[string]*namedStmt
}

func (s *session) newRewriter(st *routeState, conn *backend.Conn, hoist bool) *rewriter {
	return &rewriter{
		ss:       st.stmts,
		conn:     conn,
		cache:    conn.Statements(),
		tr:       newTracker(),
		named:    st.limit > 0,
		limit:    st.limit,
		classify: classifySQL,
		shared:   st.status != protocol.StatusInTx && st.status != protocol.StatusInFailedTx,
		hoist:    hoist,
	}
}

// shareable says whether a statement parsed at this point may be shared.
func (rw *rewriter) shareable() bool { return rw.shared && !rw.ran }

// lookup returns what name means to the client at this point of the request.
func (rw *rewriter) lookup(name string) *namedStmt {
	if st, ok := rw.overlay[name]; ok {
		return st
	}
	return rw.ss.get(name)
}

func (rw *rewriter) set(name string, st *namedStmt) {
	if rw.overlay == nil {
		rw.overlay = make(map[string]*namedStmt)
	}
	rw.overlay[name] = st
}

// commit applies the client's Parses and Closes in the request built so far
// to the session. It runs once the request is bound for its backend and
// before any reply is read.
func (rw *rewriter) commit() {
	for name, st := range rw.overlay {
		rw.ss.put(name, st)
	}
	rw.overlay = nil
}

// send adds a client message (or a stand-in for one) in its place in the
// request.
func (rw *rewriter) send(b []byte, m *sent) {
	if rw.hoist {
		rw.unit = append(rw.unit, b...)
		if m != nil {
			rw.unitQ = append(rw.unitQ, m)
		}
		return
	}
	rw.out = append(rw.out, b...)
	if m != nil {
		rw.tr.push(m)
	}
}

// inject adds a message of pgpilot's own that a later message in the unit
// relies on: at the start of the unit when hoisting, otherwise right here.
func (rw *rewriter) inject(b []byte, m *sent) {
	if rw.hoist {
		rw.pre = append(rw.pre, b...)
		rw.preQ = append(rw.preQ, m)
		return
	}
	rw.out = append(rw.out, b...)
	rw.tr.push(m)
}

// endUnit closes a unit after its Sync.
func (rw *rewriter) endUnit() {
	if rw.hoist {
		rw.out = append(append(rw.out, rw.pre...), rw.unit...)
		rw.tr.push(append(rw.preQ, rw.unitQ...)...)
		rw.pre, rw.unit, rw.preQ, rw.unitQ = nil, nil, nil, nil
	}
	clear(rw.unitKeys)
	clear(rw.unitPrivate)
}

// finish returns the bytes built so far, ready to send. On a connection that
// was just acquired, and so isn't in a transaction, it first closes the
// least recently used statements that put it over the limit, so nothing a
// transaction's open portal came from goes away.
func (rw *rewriter) finish(idle bool) []byte {
	if rw.hoist && (len(rw.unit) > 0 || len(rw.pre) > 0) {
		// A request that doesn't end in Sync (a Flush batch, or one that
		// pins): close what's open.
		rw.endUnit()
	}
	out := rw.out
	rw.out = nil
	if idle && rw.named {
		evicted := rw.cache.Evict(max(rw.limit-rw.fresh, 0), func(k backend.StatementKey) bool { return rw.used[k] })
		if len(evicted) > 0 {
			var pre []byte
			ms := make([]*sent, 0, len(evicted))
			for _, name := range evicted {
				pre = encode(pre, &pgproto3.Close{ObjectType: 'S', Name: name})
				ms = append(ms, &sent{typ: protocol.MsgClose, injected: true})
			}
			rw.tr.pushFront(ms...)
			out = append(pre, out...)
		}
	}
	return out
}

// msg rewrites one whole client message.
func (rw *rewriter) msg(msgType byte, full []byte) {
	switch msgType {
	case protocol.MsgParse:
		rw.parse(full)
	case protocol.MsgBind:
		rw.bind(full)
	case protocol.MsgDescribe:
		rw.describe(full)
	case protocol.MsgClose:
		rw.close(full)
	case protocol.MsgExecute:
		rw.execute(full)
	case protocol.MsgFunctionCall:
		rw.send(full, &sent{typ: msgType})
		rw.ran = true
	case protocol.MsgSync:
		for portal := range rw.portalWrap {
			rw.closeWrapped(portal) // bound but never executed
		}
		rw.send(full, &sent{typ: msgType})
		rw.endUnit()
	case protocol.MsgQuery:
		rw.query(full)
	case msgCopyDone, msgCopyFail:
		rw.send(full, &sent{typ: msgType}) // marks the end of COPY data
	default:
		rw.send(full, nil) // Flush, CopyData: nothing answers them
	}
}

func (rw *rewriter) parse(full []byte) {
	m, ok := decodeParse(full)
	if !ok {
		rw.send(full, &sent{typ: protocol.MsgParse})
		return
	}
	var fx *effects
	if rw.named {
		if e := queryEffects(m.Query); len(e.reserved) > 0 {
			// The statement names one of pgpilot's own. It runs as an error
			// instead, and that's what gets replayed too.
			m.Query = refusal(e.reserved[0])
			full = encode(nil, m)
		} else if e.any() {
			fx = &e
		}
	}
	if m.Name == "" {
		class, breaks := rw.classify(m.Query)
		u := &unnamedStmt{parse: full, sql: m.Query, class: class, breaks: breaks, fx: fx}
		rw.unnamedSet, rw.curUnnamed = true, u
		conn, ss := rw.conn, rw.ss
		rw.send(full, &sent{
			typ:  protocol.MsgParse,
			done: func() { ss.setUnnamed(u); ss.unnamedOn(u, conn) },
			failed: func(skipped bool) {
				if !skipped {
					ss.setUnnamed(nil) // the server dropped it before parsing
				}
			},
		})
		return
	}
	if !rw.named {
		rw.send(full, &sent{typ: protocol.MsgParse})
		return
	}

	class, breaks := rw.classify(m.Query)
	st := &namedStmt{sql: m.Query, oids: m.ParameterOIDs, key: backend.KeyFor(m.Query, m.ParameterOIDs), class: class, breaks: breaks, fx: fx}
	cache, ss, conn, name := rw.cache, rw.ss, rw.conn, m.Name

	if prev := rw.lookup(name); prev != nil {
		// The client reused a name it hasn't closed. Its Parse goes out under
		// the server's name for the statement it already has, so the server
		// refuses it with the error the client would get without pgpilot.
		server := rw.resolve(prev)
		rw.send(encode(nil, &pgproto3.Parse{Name: server, Query: m.Query, ParameterOIDs: m.ParameterOIDs}), &sent{
			typ: protocol.MsgParse, server: server, client: name,
			// It went through, so the server didn't have prev under that
			// name after all. Whatever it holds now isn't what the cache
			// says: forget it and close it. The client's name means the new
			// statement, which is parsed again wherever it's needed.
			done: func() {
				cache.Drop(prev.key, server)
				ss.dropPrivate(prev, server)
				ss.put(name, st)
			},
		})
		return
	}

	rw.set(name, st)
	undo := func(bool) { ss.undoParse(name, st) }
	if rw.parsedBy == nil {
		rw.parsedBy = make(map[*namedStmt]string)
	}
	if !rw.shareable() {
		// Parsed for real, under a name only this session uses while it
		// holds the connection.
		server := rw.cache.NewPrivateName()
		rw.parsedBy[st] = server
		rw.send(encode(nil, &pgproto3.Parse{Name: server, Query: m.Query, ParameterOIDs: m.ParameterOIDs}), &sent{
			typ:    protocol.MsgParse,
			done:   func() { ss.setPrivate(st, conn, server) },
			failed: undo,
		})
		return
	}
	if server, ok := rw.present(st.key); ok && !rw.closedKeys[st.key] {
		// Already there: answer the client without parsing it again. A Close
		// of a name that doesn't exist completes without doing anything, at
		// exactly this point in the reply stream.
		rw.parsedBy[st] = server
		rw.send(encode(nil, &pgproto3.Close{ObjectType: 'S', Name: noneName}), &sent{typ: protocol.MsgClose, standIn: true, failed: undo})
		return
	}
	server := rw.newName()
	rw.unitKeys[st.key] = server
	rw.parsedBy[st] = server
	rw.send(encode(nil, &pgproto3.Parse{Name: server, Query: m.Query, ParameterOIDs: m.ParameterOIDs}), &sent{
		typ:    protocol.MsgParse,
		done:   func() { cache.Add(st.key, server) },
		failed: undo,
	})
}

func (rw *rewriter) bind(full []byte) {
	// Bind: destination portal, then statement name.
	portal, next, ok := cstringAt(full, 5)
	if !ok {
		rw.send(full, &sent{typ: protocol.MsgBind})
		return
	}
	stmt, _, ok := cstringAt(full, next)
	if !ok {
		rw.send(full, &sent{typ: protocol.MsgBind})
		return
	}
	if stmt == "" {
		rw.needUnnamed()
		rw.notePortal(portal, rw.unnamedFx())
		rw.send(full, &sent{typ: protocol.MsgBind})
		return
	}
	m := &sent{typ: protocol.MsgBind}
	server, st := rw.statement(stmt, m)
	if st != nil {
		rw.notePortal(portal, st.fx)
	} else {
		rw.notePortal(portal, nil)
	}
	rw.send(renameAt(full, next, stmt, server), m)
}

// notePortal records what running portal will do to prepared statements,
// and parses the client statements it names under the client's names, ahead
// of the Bind about to go out: Postgres looks an EXECUTE's statement up as
// early as the Bind, to describe the portal.
func (rw *rewriter) notePortal(portal string, fx *effects) {
	rw.closeWrapped(portal)
	if fx == nil {
		delete(rw.portalFx, portal)
		return
	}
	if rw.portalFx == nil {
		rw.portalFx = make(map[string]*effects)
	}
	rw.portalFx[portal] = fx
	var wrapped []around
	for _, name := range fx.names {
		if st := rw.lookup(name); st != nil {
			wrapped = append(wrapped, around{name, st})
			// Not quiet: if it fails, so would the client's statement.
			rw.send(encode(nil, &pgproto3.Parse{Name: name, Query: st.sql, ParameterOIDs: st.oids}), &sent{typ: protocol.MsgParse, injected: true})
		}
	}
	if len(wrapped) > 0 {
		if rw.portalWrap == nil {
			rw.portalWrap = make(map[string][]around)
		}
		rw.portalWrap[portal] = wrapped
	}
}

// closeWrapped closes the client-named statements parsed for portal.
func (rw *rewriter) closeWrapped(portal string) {
	cache := rw.cache
	for _, a := range rw.portalWrap[portal] {
		name := a.name
		rw.send(encode(nil, &pgproto3.Close{ObjectType: 'S', Name: name}), &sent{
			typ: protocol.MsgClose, injected: true, quiet: true,
			// Skipped after an error: the name may still be on the server.
			failed: func(bool) { cache.Orphan(name) },
		})
	}
	delete(rw.portalWrap, portal)
}

// bindHead handles a Bind too big to buffer, from its names: it returns what
// has to go out first and the name to send in its place.
func (rw *rewriter) bindHead(portal, stmt string) (prefix []byte, server string) {
	server = stmt
	m := &sent{typ: protocol.MsgBind}
	if stmt == "" {
		rw.needUnnamed()
		rw.notePortal(portal, rw.unnamedFx())
	} else {
		var st *namedStmt
		server, st = rw.statement(stmt, m)
		if st != nil {
			rw.notePortal(portal, st.fx)
		} else {
			rw.notePortal(portal, nil)
		}
	}
	rw.send(nil, m)
	return rw.take(), server
}

func (rw *rewriter) describe(full []byte) {
	if len(full) < 6 {
		rw.send(full, &sent{typ: protocol.MsgDescribe})
		return
	}
	isStmt := full[5] == 'S'
	name, _, ok := cstringAt(full, 6)
	switch {
	case !ok || !isStmt:
		rw.send(full, &sent{typ: protocol.MsgDescribe, stmt: isStmt})
	case name == "":
		rw.needUnnamed()
		rw.send(full, &sent{typ: protocol.MsgDescribe, stmt: true})
	default:
		m := &sent{typ: protocol.MsgDescribe, stmt: true}
		server, _ := rw.statement(name, m)
		rw.send(renameAt(full, 6, name, server), m)
	}
}

func (rw *rewriter) close(full []byte) {
	if len(full) < 6 || full[5] != 'S' {
		rw.send(full, &sent{typ: protocol.MsgClose})
		return
	}
	name, _, ok := cstringAt(full, 6)
	switch {
	case !ok:
		rw.send(full, &sent{typ: protocol.MsgClose})
	case name == "":
		rw.unnamedSet, rw.curUnnamed = true, nil
		ss := rw.ss
		rw.send(full, &sent{typ: protocol.MsgClose, done: func() { ss.setUnnamed(nil) }})
	case !rw.named:
		rw.send(full, &sent{typ: protocol.MsgClose})
	default:
		st := rw.lookup(name)
		if st == nil {
			// Nothing to close. Postgres says fine to that, and so does a
			// Close of a name that's never been used.
			rw.send(encode(nil, &pgproto3.Close{ObjectType: 'S', Name: noneName}), &sent{typ: protocol.MsgClose})
			return
		}
		// The client is done with it, but the connection keeps it for the
		// next session that wants the same statement.
		rw.set(name, nil)
		if rw.closedKeys == nil {
			rw.closedKeys = make(map[backend.StatementKey]bool)
		}
		rw.closedKeys[st.key] = true
		ss := rw.ss
		rw.send(encode(nil, &pgproto3.Close{ObjectType: 'S', Name: noneName}), &sent{
			typ:    protocol.MsgClose,
			failed: func(bool) { ss.undoClose(name, st) },
		})
	}
}

// execute sends an Execute. When its portal runs a statement that acts on
// prepared statements, it takes care of that the way query does.
func (rw *rewriter) execute(full []byte) {
	portal, _, ok := cstringAt(full, 5)
	var fx *effects
	if ok {
		fx = rw.portalFx[portal]
	}
	rw.ran = true
	m := &sent{typ: protocol.MsgExecute}
	if fx != nil {
		rw.applyEffects(fx, m)
	}
	rw.send(full, m)
	if ok {
		rw.closeWrapped(portal)
	}
}

// around is a client statement that a query names (EXECUTE, DEALLOCATE),
// which has to exist under the client's name on the server while it runs.
type around struct {
	name string
	st   *namedStmt
}

// applyEffects gets a request ready for a statement with effects fx, which
// m runs: it forgets everything if fx drops every statement, and arranges for
// the session to forget what fx deallocates once m succeeds.
func (rw *rewriter) applyEffects(fx *effects, m *sent) {
	if fx.dropsAll {
		// The server loses them whether or not the session's are gone, so
		// forget them now. Names are never reused, so this is always safe.
		rw.dropAll()
	}
	ss, cache, conn := rw.ss, rw.cache, rw.conn
	m.done = func() {
		if fx.dropsAll {
			ss.clearNamed()
			cache.Clear() // again: Parses before it may have added to it
			ss.clearPrivate(conn)
		}
		for _, name := range fx.deallocated {
			ss.put(name, nil)
		}
	}
	if fx.dropsAll {
		m.failed = func(bool) { cache.Clear() }
	}
}

// dropAll forgets every statement on conn.
func (rw *rewriter) dropAll() {
	rw.cache.Clear()
	rw.ss.clearPrivate(rw.conn)
	clear(rw.unitKeys)
	clear(rw.unitPrivate)
	clear(rw.parsedBy)
}

// unnamedFx returns the effects of the unnamed statement a Bind would use.
func (rw *rewriter) unnamedFx() *effects {
	if rw.curUnnamed != nil {
		return rw.curUnnamed.fx
	}
	if rw.unnamedSet {
		return nil
	}
	if u, _ := rw.ss.getUnnamed(); u != nil {
		return u.fx
	}
	return nil
}

// statement returns the name a client's statement goes by on conn,
// replaying it there first if needed, and fills in m so an error about it
// reads right and a stale statement gets dropped. A name the session doesn't
// know goes out as it is, so the server answers it the way it would answer
// the client, unless it could be mistaken for one of pgpilot's own.
func (rw *rewriter) statement(client string, m *sent) (string, *namedStmt) {
	if !rw.named {
		return client, nil
	}
	if st := rw.lookup(client); st != nil {
		server := rw.resolve(st)
		m.server, m.client = server, client
		cache, ss := rw.cache, rw.ss
		m.stale = func() {
			cache.Drop(st.key, server)
			ss.dropPrivate(st, server)
		}
		return server, st
	}
	if strings.HasPrefix(client, backend.StatementPrefix) {
		m.server, m.client = noneName, client
		return noneName, nil
	}
	return client, nil
}

// present returns conn's shared name for statement k if this request can
// count on conn having it at this point.
func (rw *rewriter) present(k backend.StatementKey) (string, bool) {
	if rw.used == nil {
		rw.used = make(map[backend.StatementKey]bool)
	}
	rw.used[k] = true
	if name, ok := rw.unitKeys[k]; ok {
		return name, true
	}
	return rw.cache.Lookup(k)
}

// resolve returns conn's name for st, replaying st there if conn doesn't
// have it.
func (rw *rewriter) resolve(st *namedStmt) string {
	if name, ok := rw.parsedBy[st]; ok {
		return name
	}
	if name, ok := rw.unitPrivate[st]; ok {
		return name
	}
	if name, ok := rw.ss.getPrivate(st, rw.conn); ok {
		return name
	}
	// A shared statement is fine to use in any context: Postgres parses it
	// again if the search_path changed since, or the tables did.
	if name, ok := rw.present(st.key); ok {
		return name
	}
	parse := encode(nil, &pgproto3.Parse{Name: "", Query: st.sql, ParameterOIDs: st.oids})
	if !rw.shareable() {
		name := rw.cache.NewPrivateName()
		ss, conn := rw.ss, rw.conn
		rw.inject(renameAt(parse, 5, "", name), &sent{
			typ:      protocol.MsgParse,
			injected: true,
			done:     func() { ss.setPrivate(st, conn, name) },
		})
		if rw.unitPrivate == nil {
			rw.unitPrivate = make(map[*namedStmt]string)
		}
		rw.unitPrivate[st] = name
		return name
	}
	name := rw.newName()
	cache, k := rw.cache, st.key
	rw.inject(renameAt(parse, 5, "", name), &sent{
		typ:      protocol.MsgParse,
		injected: true,
		done:     func() { cache.Add(k, name) },
	})
	rw.unitKeys[k] = name
	return name
}

// newName returns a new shared name on conn.
func (rw *rewriter) newName() string {
	if rw.unitKeys == nil {
		rw.unitKeys = make(map[backend.StatementKey]string)
	}
	rw.fresh++
	return rw.cache.NewName()
}

// needUnnamed replays the session's unnamed statement ahead of a Bind or
// Describe that uses it, if conn doesn't have it.
func (rw *rewriter) needUnnamed() {
	if rw.unnamedSet {
		return
	}
	rw.unnamedSet = true
	u, on := rw.ss.getUnnamed()
	if u == nil || on == rw.conn {
		return
	}
	ss, conn := rw.ss, rw.conn
	rw.inject(u.parse, &sent{typ: protocol.MsgParse, injected: true, done: func() { ss.unnamedOn(u, conn) }})
}

// query handles a simple query. It drops the unnamed statement, as the server
// does. DEALLOCATE ALL and DISCARD ALL drop every statement on the backend,
// and the session's too once they succeed. A statement the query names with
// EXECUTE or DEALLOCATE gets parsed under the client's name around the query
// and closed after it, so the query finds it and nothing is left behind. A
// query that names one of pgpilot's own statements is refused.
func (rw *rewriter) query(full []byte) {
	rw.unnamedSet, rw.curUnnamed = true, nil
	rw.ss.setUnnamed(nil)
	defer func() { rw.ran = true }()
	if !rw.named {
		rw.send(full, &sent{typ: protocol.MsgQuery})
		return
	}
	fx := queryEffects(queryString(full))
	if len(fx.reserved) > 0 {
		rw.send(encode(nil, &pgproto3.Query{String: refusal(fx.reserved[0])}), &sent{typ: protocol.MsgQuery})
		return
	}
	if !fx.any() {
		rw.send(full, &sent{typ: protocol.MsgQuery})
		return
	}
	m := &sent{typ: protocol.MsgQuery}
	rw.applyEffects(&fx, m)
	var wrapped []around
	for _, name := range fx.names {
		if st := rw.lookup(name); st != nil {
			wrapped = append(wrapped, around{name, st})
		}
	}
	quiet := func(b []byte, typ byte) { rw.send(b, &sent{typ: typ, injected: true, quiet: true}) }
	for _, a := range wrapped {
		quiet(encode(nil, &pgproto3.Parse{Name: a.name, Query: a.st.sql, ParameterOIDs: a.st.oids}), protocol.MsgParse)
		quiet(encode(nil, &pgproto3.Sync{}), protocol.MsgSync)
	}
	rw.send(full, m)
	for _, a := range wrapped {
		quiet(encode(nil, &pgproto3.Close{ObjectType: 'S', Name: a.name}), protocol.MsgClose)
		quiet(encode(nil, &pgproto3.Sync{}), protocol.MsgSync)
	}
}

// take returns what's been built so far without finishing the request, for a
// stream that forwards as it goes.
func (rw *rewriter) take() []byte {
	out := rw.out
	rw.out = nil
	return out
}

// forward reads one client message from r and writes it to dst, rewritten.
// full is the message as the client sent it, or nil when it was too big to
// buffer and went through as a stream. A Terminate is the caller's to handle.
func (rw *rewriter) forward(dst io.Writer, r *bufio.Reader) (msgType byte, full []byte, err error) {
	hdr, err := r.Peek(5)
	if err != nil {
		return 0, nil, err
	}
	msgType = hdr[0]
	n, err := nextBodyLen(r)
	if err != nil {
		return 0, nil, err
	}
	if n <= maxBufferedMessage {
		if _, full, err = readMessage(r); err != nil {
			return 0, nil, err
		}
		rw.msg(msgType, full)
		out := rw.take()
		rw.commit()
		_, err = dst.Write(out)
		return msgType, full, err
	}
	if msgType == protocol.MsgBind {
		return msgType, nil, rw.forwardBigBind(dst, r, n)
	}
	switch msgType {
	case protocol.MsgParse, protocol.MsgDescribe, protocol.MsgExecute, protocol.MsgClose,
		protocol.MsgSync, protocol.MsgQuery, protocol.MsgFunctionCall:
		rw.send(nil, &sent{typ: msgType})
	}
	_, err = io.CopyN(dst, r, int64(5+n))
	return msgType, nil, err
}

// forwardBigBind streams a Bind too big to buffer, renaming its statement on
// the way.
func (rw *rewriter) forwardBigBind(dst io.Writer, r *bufio.Reader, n int) error {
	if _, err := r.Discard(5); err != nil {
		return err
	}
	portal, err := readCString(r)
	if err != nil {
		return err
	}
	stmt, err := readCString(r)
	if err != nil {
		return err
	}
	rest := n - len(portal) - 1 - len(stmt) - 1
	if rest < 0 {
		return fmt.Errorf("proxy: malformed Bind")
	}
	prefix, server := rw.bindHead(portal, stmt)
	rw.commit()
	head := make([]byte, 5, 5+len(portal)+len(server)+2)
	head[0] = protocol.MsgBind
	// The client's length fit in 32 bits, and a name grows it by a few bytes.
	binary.BigEndian.PutUint32(head[1:5], uint32(4+len(portal)+1+len(server)+1+rest)) //nolint:gosec // G115: see above
	head = append(append(append(append(head, portal...), 0), server...), 0)
	if _, err := dst.Write(append(prefix, head...)); err != nil {
		return err
	}
	_, err = io.CopyN(dst, r, int64(rest))
	return err
}

// readCString reads a NUL-terminated string of at most 64 KiB.
func readCString(r *bufio.Reader) (string, error) {
	var b []byte
	for {
		chunk, err := r.ReadSlice(0)
		b = append(b, chunk...)
		if err == nil {
			return string(b[:len(b)-1]), nil
		}
		if err != bufio.ErrBufferFull || len(b) > 64<<10 {
			return "", fmt.Errorf("proxy: reading a name: %w", err)
		}
	}
}

// effects is what a statement does to prepared statements.
type effects struct {
	dropsAll    bool     // DEALLOCATE ALL or DISCARD ALL
	names       []string // statements it names with EXECUTE or DEALLOCATE
	deallocated []string // statements it deallocates
	// reserved are names it uses (EXECUTE, DEALLOCATE, PREPARE) that look
	// like pgpilot's own. Those are off limits.
	reserved []reservedUse
}

// reservedUse is a statement naming one of pgpilot's own names.
type reservedUse struct {
	name    string
	prepare bool // PREPARE, rather than EXECUTE or DEALLOCATE
}

func (fx *effects) any() bool { return fx.dropsAll || len(fx.names) > 0 || len(fx.reserved) > 0 }

// queryEffects finds what sql does to prepared statements. Most statements
// can't do anything to them, so it only parses the ones that mention a
// keyword that could.
func queryEffects(sql string) (fx effects) {
	if !mentionsAny(sql, "deallocate", "discard", "execute", "prepare") {
		return fx
	}
	result, err := pg.Parse(sql)
	if err != nil {
		return fx
	}
	name := func(n string, prepare bool) bool {
		if strings.HasPrefix(n, backend.StatementPrefix) {
			fx.reserved = append(fx.reserved, reservedUse{n, prepare})
			return false
		}
		return true
	}
	for _, raw := range result.Stmts {
		pgtree.Walk(raw.Stmt, func(n *pg.Node) {
			switch {
			case n.GetDeallocateStmt() != nil:
				d := n.GetDeallocateStmt()
				if d.GetIsall() || d.GetName() == "" {
					fx.dropsAll = true
					return
				}
				if name(d.GetName(), false) {
					fx.names = append(fx.names, d.GetName())
					fx.deallocated = append(fx.deallocated, d.GetName())
				}
			case n.GetDiscardStmt() != nil:
				if n.GetDiscardStmt().GetTarget() == pg.DiscardMode_DISCARD_ALL {
					fx.dropsAll = true
				}
			case n.GetExecuteStmt() != nil:
				if name(n.GetExecuteStmt().GetName(), false) {
					fx.names = append(fx.names, n.GetExecuteStmt().GetName())
				}
			case n.GetPrepareStmt() != nil:
				name(n.GetPrepareStmt().GetName(), true)
			}
		})
	}
	return fx
}

// mentionsAny reports whether s contains any of words, which are lower case,
// ignoring case.
func mentionsAny(s string, words ...string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i] | 0x20 // lower case for letters
		for _, w := range words {
			if c == w[0] && len(s)-i >= len(w) && strings.EqualFold(s[i:i+len(w)], w) {
				return true
			}
		}
	}
	return false
}

// refusal is SQL that fails the way a statement naming one of pgpilot's own
// statements should. As far as the client knows there's no such statement,
// and it can't make one with that name either: pgpilot reserves the prefix.
func refusal(r reservedUse) string {
	code, msg := "26000", `prepared statement "`+r.name+`" does not exist`
	if r.prepare {
		code, msg = "42939", `prepared statement names starting with "`+backend.StatementPrefix+`" are reserved`
	}
	if strings.Contains(msg, "$pgpilot$") {
		msg = "prepared statement does not exist" // keeps the dollar quoting intact
	}
	msg = strings.ReplaceAll(msg, "'", "''")
	return "DO $pgpilot$BEGIN RAISE EXCEPTION USING ERRCODE = '" + code + "', MESSAGE = '" + msg + "'; END$pgpilot$"
}

// decodeParse decodes a whole Parse message.
func decodeParse(full []byte) (*pgproto3.Parse, bool) {
	if len(full) < 5 {
		return nil, false
	}
	msg, err := protocol.DecodeFrontend(full[0], full[5:])
	if err != nil {
		return nil, false
	}
	m, ok := msg.(*pgproto3.Parse)
	return m, ok
}

// encode appends a frontend message to buf.
func encode(buf []byte, m pgproto3.FrontendMessage) []byte {
	out, err := m.Encode(buf)
	if err != nil {
		panic(fmt.Sprintf("proxy: encode %T: %v", m, err)) // only for names and SQL that came off the wire
	}
	return out
}

// cstringAt returns the NUL-terminated string starting at off in a message,
// and the offset just past it.
func cstringAt(full []byte, off int) (s string, next int, ok bool) {
	if off > len(full) {
		return "", 0, false
	}
	i := bytes.IndexByte(full[off:], 0)
	if i < 0 {
		return "", 0, false
	}
	return string(full[off : off+i]), off + i + 1, true
}

// renameAt replaces the string old, which starts at off in a message, with
// name, fixing up the length.
func renameAt(full []byte, off int, old, name string) []byte {
	if old == name {
		return full
	}
	out := make([]byte, 0, len(full)-len(old)+len(name))
	out = append(out, full[:off]...)
	out = append(out, name...)
	out = append(out, full[off+len(old):]...)
	binary.BigEndian.PutUint32(out[1:5], uint32(len(out)-1)) //nolint:gosec // G115: a buffered message, at most maxBufferedMessage plus a name
	return out
}
