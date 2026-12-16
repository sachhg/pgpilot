package proxy

import (
	"context"
	"sync"
	"time"

	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/detect"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/protocol"
)

// routeState is one session's routing state, carried from request to request.
type routeState struct {
	user, database string

	// txPooling is set in transaction-pooling mode without replicas: every
	// request goes to the primary, nothing is fenced or counted as a routing
	// decision, and a backend is cleared with DISCARD ALL before it goes back
	// to the pool between transactions.
	txPooling bool

	// held is the backend the session is on right now, nil between
	// transactions. heldAddr is its address.
	held     *backend.Conn
	heldAddr string

	// wroteThisTx is set once a write runs on the primary in the current
	// transaction, so its commit advances the fence.
	wroteThisTx bool
	// fence is the WAL position a read must not land behind.
	fence uint64

	// unnamed is the session's unnamed prepared statement, nil when it has
	// none.
	unnamed *unnamedStmt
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
	// on is the connection that has the statement right now, nil once that
	// connection goes back to the pool.
	on *backend.Conn
}

// release returns the held backend to its pool between transactions. A
// connection released here never ran a session-state statement (those pin), so
// it needs no reset.
func (st *routeState) release(s *session) {
	s.manager.ReleaseAt(st.user, st.database, st.heldAddr, st.held)
	st.drop()
}

// discard closes the held backend after a failure.
func (st *routeState) discard(s *session) {
	s.manager.DiscardAt(st.user, st.database, st.heldAddr, st.held)
	st.drop()
}

// drop forgets the held backend once it's been released, discarded or handed
// off.
func (st *routeState) drop() {
	if st.unnamed != nil && st.unnamed.on == st.held {
		st.unnamed.on = nil
	}
	st.held = nil
}

// replay returns the bytes to send for b. If b uses the unnamed statement from
// an earlier batch and the backend it's about to run on doesn't have it (any
// freshly acquired one, or a held one it was never parsed on), the client's
// Parse goes in front, and swallow tells the relay to drop its ParseComplete.
func (st *routeState) replay(b *batch) (payload []byte, swallow bool) {
	u := st.unnamed
	if !b.usesPrior || u == nil || (st.held != nil && u.on == st.held) {
		return b.raw, false
	}
	payload = make([]byte, 0, len(u.parse)+len(b.raw))
	payload = append(append(payload, u.parse...), b.raw...)
	return payload, true
}

// noteUnnamed updates the unnamed statement once b has run without the session
// pinning.
func (st *routeState) noteUnnamed(b *batch) {
	switch {
	case b.lastParse != nil:
		last := len(b.sqls) - 1
		st.unnamed = &unnamedStmt{
			parse: b.lastParse, sql: b.sqls[last],
			class: b.classes[last], breaks: b.breaks[last],
			on: st.held,
		}
	case b.closed:
		st.unnamed = nil
	case b.usesPrior && st.unnamed != nil:
		st.unnamed.on = st.held // replayed onto it, or it was already there
	}
}

// work is one routed request: a simple query or an extended-protocol batch.
type work struct {
	payload []byte         // bytes to send the backend
	class   classify.Class // where it may run
	sql     string         // what the routing policy fingerprints
	replies int            // ReadyForQuery messages the reply ends with
	// swallowParse drops the ParseComplete of a replayed Parse.
	swallowParse bool
	// breaks is set when the request leaves session state behind, so the
	// session pins to its backend once it's done.
	breaks bool
	// writes is set when the request runs a write, so its commit advances the
	// fence.
	writes bool
}

// serveRouting relays in routing mode. Outside a transaction, each simple query
// and each extended-protocol batch is classified and sent to the primary
// (writes) or an eligible replica (reads), while an explicit transaction stays
// on one backend until it ends. After a write commits on the primary, the
// session's LSN fence advances, and a later read only goes to a replica that
// has replayed at or past it.
//
// An extended-protocol batch is everything up to and including Sync, routed as
// a unit by the statements its unnamed Parse messages carry. A batch that names
// a prepared statement or portal, or uses something else routing can't follow,
// pins the session to the primary as before. So does a statement that leaves
// session state behind (a session GUC, a temp table, a prepared statement,
// LISTEN).
func (s *session) serveRouting(ctx context.Context, user, database string) error {
	return s.serveRoutes(ctx, &routeState{user: user, database: database})
}

// serveTransaction relays in transaction-pooling mode, with no replicas to
// route to. It runs the same loop as routing with everything sent to the
// primary: a backend is acquired for a transaction (a simple query or an
// extended-protocol batch outside one) and goes back to the pool, cleared with
// DISCARD ALL, once the transaction ends. A session that uses something
// transaction pooling can't share safely is pinned to its backend for the rest
// of its life: a prepared statement, temp table, LISTEN or session GUC, or an
// extended-protocol batch that names a statement or portal.
func (s *session) serveTransaction(ctx context.Context, user, database string, initial *backend.Conn) error {
	st := &routeState{user: user, database: database, txPooling: true, held: initial, heldAddr: s.cfg.Primary}
	return s.serveRoutes(ctx, st)
}

// serveRoutes is the per-request loop behind serveRouting and serveTransaction.
func (s *session) serveRoutes(ctx context.Context, st *routeState) error {
	terminated := false
	watchDone := make(chan struct{})
	var watcher sync.WaitGroup
	watcher.Add(1)
	go func() {
		defer watcher.Done()
		select {
		case <-ctx.Done():
			_ = s.client.Close()
		case <-watchDone:
		}
	}()
	defer func() {
		close(watchDone)
		watcher.Wait()
		switch {
		case st.held == nil:
		case terminated && st.txPooling:
			// A clean exit mid-transaction: roll back, reset and reuse it.
			s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, true)
			st.drop()
		default:
			st.discard(s)
		}
	}()

	for {
		msgType, full, err := readMessage(s.in)
		if err != nil {
			return nil
		}
		if msgType == protocol.MsgTerminate {
			terminated = true
			return nil
		}
		if msgType == protocol.MsgQuery {
			// The server drops the unnamed statement on every simple query.
			st.unnamed = nil
			sql := queryString(full)
			class, breaks := classifySQL(sql)
			w := work{payload: full, class: class, sql: sql, replies: 1, breaks: breaks, writes: class == classify.Write}
			if done, err := s.dispatch(ctx, st, w); done {
				return err
			}
			continue
		}

		b, err := readBatch(s.in, msgType, full)
		if err != nil {
			return nil // client gone, or it terminated mid-batch
		}
		if b.unroutable != "" {
			return s.pinExtended(ctx, st, b)
		}
		if b.flush {
			if done, err := s.streamBatch(ctx, st, b); done {
				return err
			}
			continue
		}
		takePipelined(s.in, b)
		if done, err := s.dispatch(ctx, st, s.batchWork(st, b)); done {
			return err
		}
		st.noteUnnamed(b)
	}
}

// classifySQL returns where a statement may run and whether it leaves session
// state behind, from one parse. Session state means the session has to pin to
// its backend, and pinning only ever happens on the primary, so a statement
// that leaves state is routed as a write even when it only reads (SELECT
// set_config(..., false), say). An unparseable statement is both.
func classifySQL(sql string) (classify.Class, bool) {
	result, err := pg.Parse(sql)
	if err != nil {
		return classify.Write, true
	}
	if _, breaks := detect.Statements(result.Stmts); breaks {
		return classify.Write, true
	}
	return classify.Statements(result.Stmts), false
}

// classifyBatch classifies b as a whole, filling in b.classes and b.breaks for
// any Parse not classified yet. The batch is a write if anything in it is: a
// write Parse, a Bind of an earlier unnamed statement that was a write, or a
// reference routing can't resolve (the unnamed statement or portal from before
// the batch, when it doesn't know one).
func (st *routeState) classifyBatch(b *batch) (class classify.Class, breaks bool) {
	for i := len(b.classes); i < len(b.sqls); i++ {
		c, br := classifySQL(b.sqls[i])
		b.classes = append(b.classes, c)
		b.breaks = append(b.breaks, br)
	}
	class = classify.Read
	for i := range b.classes {
		if b.classes[i] == classify.Write {
			class = classify.Write
		}
		breaks = breaks || b.breaks[i]
	}
	if b.usesPrior {
		if u := st.unnamed; u != nil {
			if u.class == classify.Write {
				class = classify.Write
			}
			breaks = breaks || u.breaks
		} else {
			class = classify.Write
		}
	}
	if b.usesPortal {
		class = classify.Write
	}
	return class, breaks
}

// batchWork turns a routable batch into a request.
func (s *session) batchWork(st *routeState, b *batch) work {
	class, breaks := st.classifyBatch(b)
	payload, swallow := st.replay(b)
	sql := ""
	switch {
	case len(b.sqls) > 0:
		sql = b.sqls[0]
	case st.unnamed != nil:
		sql = st.unnamed.sql
	}
	return work{
		payload:      payload,
		class:        class,
		sql:          sql,
		replies:      b.syncs,
		swallowParse: swallow,
		breaks:       breaks,
		writes:       class == classify.Write && b.executes,
	}
}

// pinExtended is the fallback for an extended-protocol batch routing can't
// handle: one that names a prepared statement or portal, sends a FunctionCall
// or an unexpected message, or is too big to buffer. It pins the session to the
// primary, or to the backend an open transaction already holds, and hands off
// to the continuous relay for the rest of the session, which is what pgpilot
// did with every extended-protocol session before batches were routed.
//
// Named statements land here only until they're tracked per session; keep
// this the one place they're handled so that work can replace it.
func (s *session) pinExtended(ctx context.Context, st *routeState, b *batch) error {
	if st.held == nil {
		conn, err := s.manager.AcquireAt(ctx, st.user, st.database, s.cfg.Primary)
		if err != nil {
			return s.reject("53300", "could not acquire a backend connection")
		}
		st.held, st.heldAddr = conn, s.cfg.Primary
	}
	if !st.txPooling {
		s.metrics.RoutingDecision(targetLabel(st.heldAddr, s.cfg.Primary), metrics.ReasonExtended)
	}
	s.log.Debug("pinning session to its backend", "reason", b.unroutable, "backend", st.heldAddr)
	payload, swallow := st.replay(b)
	if _, err := st.held.NetConn().Write(payload); err != nil {
		st.discard(s)
		return nil
	}
	clean := s.relayPooled(ctx, st.held, swallow)
	s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
	st.drop()
	return nil
}

// dispatch sends one request to its backend and relays the reply. A request
// that starts a transaction picks its backend: a read fails over across
// eligible replicas and then the primary, so a backend that dies before it
// answers never reaches the client as an error, and a write goes to the
// primary. Inside a transaction it goes to the backend already held. Once the
// reply is relayed it pins the session if the request left state behind,
// keeps the backend for an open transaction, or advances the fence after a
// committed write and releases the backend.
//
// done reports that the session is over: it pinned and has finished relaying,
// or a backend failed. err is set only when the client was rejected.
func (s *session) dispatch(ctx context.Context, st *routeState, w work) (done bool, err error) {
	primary := s.cfg.Primary

	// A read that the policy places on a replica owes exactly one Release,
	// paired with this Choose, so its in-flight count and latency estimate
	// stay accurate. routedAddr is empty for writes, in-transaction requests,
	// and reads that fall back to the primary (no Choose happened).
	var routedAddr, routedFP string
	newlyHeld := false
	sent := false
	if st.held == nil {
		newlyHeld = true
		if w.class == classify.Read && !st.txPooling {
			fp := ""
			if s.policy.NeedsFingerprint() {
				fp = classify.Fingerprint(w.sql)
			}
			var ok bool
			st.held, st.heldAddr, routedAddr, routedFP, ok = s.dispatchRead(ctx, st.user, st.database, w.payload, st.fence, fp)
			if !ok {
				return true, s.reject("53300", "could not acquire a backend connection")
			}
			sent = true // dispatchRead already wrote the request
		} else {
			conn, err := s.manager.AcquireAt(ctx, st.user, st.database, primary)
			if err != nil {
				return true, s.reject("53300", "could not acquire a backend connection")
			}
			st.held, st.heldAddr = conn, primary
		}
	}
	if w.writes && st.heldAddr == primary {
		st.wroteThisTx = true
	}
	if !st.txPooling {
		s.recordDecision(newlyHeld, w.class, st.heldAddr, primary, routedAddr != "")
	}

	start := time.Now()
	if !sent {
		if _, err := st.held.NetConn().Write(w.payload); err != nil {
			st.discard(s)
			return true, nil
		}
	}
	status, copyIn, err := relayResponses(s.client, st.held.NetConn(), w.replies, w.swallowParse)
	elapsed := time.Since(start)
	if routedAddr != "" {
		// The read has run to ReadyForQuery; release it whatever the outcome.
		s.policy.Release(routedAddr, routedFP, elapsed)
	}
	if !st.txPooling {
		s.metrics.ObserveQueryLatency(targetLabel(st.heldAddr, primary), elapsed.Seconds())
	}
	if err != nil {
		st.discard(s)
		return true, nil
	}
	if copyIn {
		// COPY FROM STDIN: the backend now waits on data only the client can
		// send, so pin and relay continuously.
		s.log.Debug("pinning session to its backend", "reason", "COPY", "backend", st.heldAddr)
		clean := s.relayPooled(ctx, st.held, false)
		s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
		st.drop()
		return true, nil
	}
	return s.settle(ctx, st, status, w.breaks), nil
}

// settle decides what happens to the held backend once a request's reply has
// been relayed, and reports whether the session is over (because it pinned).
func (s *session) settle(ctx context.Context, st *routeState, status protocol.TxStatus, breaks bool) (done bool) {
	if breaks {
		s.log.Debug("pinning session to its backend", "backend", st.heldAddr)
		clean := s.relayPooled(ctx, st.held, false)
		s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
		st.drop()
		return true
	}
	if status != protocol.StatusIdle {
		return false // still in a transaction: keep the backend pinned
	}
	if st.txPooling {
		s.releaseBetweenTransactions(st.user, st.database, st.held)
		st.drop()
		return false
	}
	if st.heldAddr == s.cfg.Primary && st.wroteThisTx {
		if lsn, err := s.primaryLSN(ctx, st.held); err == nil && lsn > st.fence {
			st.fence = lsn
			s.log.Debug("advanced write fence", "lsn", lsn)
		}
	}
	st.wroteThisTx = false
	st.release(s)
	return false
}
