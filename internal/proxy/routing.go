package proxy

import (
	"context"
	"errors"
	"math"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/classify"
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
	// fenceStale is set when reading the primary's WAL position failed after
	// a write. Until a read succeeds, strict reads can't trust fence.
	fenceStale bool

	// terminated is set when the client sent Terminate, a clean exit.
	terminated bool

	// stmts are the session's prepared statements, by the client's names.
	stmts *sessionStmts
	// limit is max_prepared_statements: how many statements each backend
	// connection keeps. 0 means named statements aren't routed at all.
	limit int
	// status is the transaction status the session's last request ended in.
	// Only a session that's idle shares prepared statements with others.
	status protocol.TxStatus
	// ctxChanged is set once the current transaction ran something that can
	// change name resolution (SET LOCAL, say). Until it ends, the session
	// uses private statements only, parsed in its own context.
	ctxChanged bool
}

// readFence is the fence reads are checked against: the real one, or one no
// replica can meet while it's stale, which sends strict reads to the primary.
func (st *routeState) readFence() uint64 {
	if st.fenceStale {
		return math.MaxUint64
	}
	return st.fence
}

// hold makes conn, at addr, the session's backend, and records it for
// cancel requests.
func (st *routeState) hold(s *session, conn *backend.Conn, addr string) {
	st.held, st.heldAddr = conn, addr
	s.cancel.hold(addr, conn)
}

// release returns the held backend to its pool between transactions. A
// connection released here never ran a session-state statement (those pin), so
// it needs no reset. One a cancel request might still reach is closed instead.
func (st *routeState) release(s *session) {
	st.stmts.left(st.held) // before another session can acquire it
	if s.cancel.letGo() {
		s.manager.ReleaseAt(st.user, st.database, st.heldAddr, st.held)
	} else {
		s.manager.DiscardAt(st.user, st.database, st.heldAddr, st.held)
	}
	st.drop()
}

// discard closes the held backend after a failure.
func (st *routeState) discard(s *session) {
	s.cancel.forget()
	s.manager.DiscardAt(st.user, st.database, st.heldAddr, st.held)
	st.drop()
}

// drop forgets the held backend once it's been released, discarded or handed
// off. Anything that releases it should call st.stmts.left first, so the
// session's private statements are queued for closing before another session
// can get the connection.
func (st *routeState) drop() {
	st.stmts.left(st.held)
	st.held = nil
}

// work is one routed request: a simple query or an extended-protocol batch.
type work struct {
	// build rewrites the request for the connection it's about to run on.
	// idle says the connection was just acquired, so it isn't in a
	// transaction. It can run more than once when a read fails over.
	build func(conn *backend.Conn, idle bool) *rewriter
	class classify.Class // where it may run
	sql   string         // what the routing policy fingerprints
	// breaks is set when the request leaves session state behind, so the
	// session pins to its backend once it's done.
	breaks bool
	// writes is set when the request runs a write, so its commit advances the
	// fence.
	writes bool
	// setsCtx is sqlInfo's, for the request as a whole.
	setsCtx bool
}

// serveRouting relays in routing mode. Outside a transaction, each simple query
// and each extended-protocol batch is classified and sent to the primary
// (writes) or an eligible replica (reads), while an explicit transaction stays
// on one backend until it ends. After a write commits on the primary, the
// session's LSN fence advances, and a later read only goes to a replica that
// has replayed at or past it.
//
// An extended-protocol batch is everything up to and including Sync, routed as
// a unit by the statements it parses, binds and describes, named or not. A
// batch that uses something routing can't follow pins the session to the
// primary as before. So does a statement that leaves session state behind (a
// session GUC, a temp table, a SQL-level PREPARE, LISTEN).
func (s *session) serveRouting(ctx context.Context, user, database string) error {
	return s.serveRoutes(ctx, s.newRouteState(user, database))
}

func (s *session) newRouteState(user, database string) *routeState {
	return &routeState{user: user, database: database, stmts: &sessionStmts{}, limit: s.cfg.Pool.PreparedStatementLimit()}
}

// serveTransaction relays in transaction-pooling mode, with no replicas to
// route to. It runs the same loop as routing with everything sent to the
// primary: a backend is acquired for a transaction (a simple query or an
// extended-protocol batch outside one) and goes back to the pool, cleared with
// DISCARD ALL, once the transaction ends. A session that uses something
// transaction pooling can't share safely is pinned to its backend for the rest
// of its life: a SQL-level prepared statement, temp table, LISTEN or session
// GUC. Protocol-level named statements are pgpilot's to recreate, so they
// don't pin.
func (s *session) serveTransaction(ctx context.Context, user, database string, initial *backend.Conn) error {
	st := s.newRouteState(user, database)
	st.txPooling = true
	st.hold(s, initial, s.cfg.Primary)
	return s.serveRoutes(ctx, st)
}

// serveRoutes is the per-request loop behind serveRouting and serveTransaction.
func (s *session) serveRoutes(ctx context.Context, st *routeState) error {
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
		case st.terminated && st.txPooling:
			// A clean exit mid-transaction: roll back, reset and reuse it.
			st.stmts.left(st.held)
			s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, true)
			st.drop()
		default:
			st.discard(s)
		}
	}()

	for {
		n, err := nextBodyLen(s.in)
		if err != nil {
			return nil
		}
		if n > maxBufferedMessage {
			// Too big to buffer and inspect: pin and let the relay stream it.
			// The relay still renames the statement a big Bind uses and
			// replays it if the pinned backend doesn't have it.
			return s.pinExtended(ctx, st, &batch{unroutable: "message too large to buffer"})
		}
		msgType, full, err := readMessage(s.in)
		if err != nil {
			return nil
		}
		if msgType == protocol.MsgTerminate {
			st.terminated = true
			return nil
		}
		if msgType == protocol.MsgQuery {
			// The server drops the unnamed statement on every simple query.
			st.stmts.setUnnamed(nil)
			sql := queryString(full)
			info := analyzeSQL(sql)
			w := work{class: info.class, sql: sql, breaks: info.breaks, writes: info.class == classify.Write,
				setsCtx: info.setsCtx,
				build: func(conn *backend.Conn, idle bool) *rewriter {
					rw := s.newRewriter(st, conn, false)
					rw.query(full)
					rw.payload = rw.finish(idle)
					return rw
				}}
			if done, err := s.dispatch(ctx, st, w); done {
				return err
			}
			continue
		}

		b, err := readBatch(s.in, msgType, full, st.limit > 0)
		if errors.Is(err, errClientTerminated) {
			st.terminated = true // nothing of the batch was sent yet
			return nil
		}
		if err != nil {
			return nil
		}
		if b.unroutable != "" {
			return s.pinExtended(ctx, st, b)
		}
		if b.flush && len(b.raw) == 5 {
			continue // a lone Flush: nothing is pending, so there's nothing to do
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
	}
}

// classifyBatch classifies b as a whole, filling in b.infos for any Parse not
// looked at yet. The batch is a write if anything in it is: a write Parse, a
// Bind of an earlier statement that was a write, or a reference routing can't
// resolve (a statement or portal from before the batch that it doesn't know).
func (st *routeState) classifyBatch(b *batch) sqlInfo {
	for i := len(b.infos); i < len(b.sqls); i++ {
		b.infos = append(b.infos, analyzeSQL(b.sqls[i]))
	}
	info := sqlInfo{class: classify.Read}
	for _, one := range b.infos {
		info = info.or(one)
	}
	for _, name := range b.refs {
		switch ns := st.stmts.get(name); {
		case ns != nil:
			info = info.or(ns.info)
		case !slices.Contains(b.parsedNames, name):
			info.class = classify.Write
		}
	}
	if b.usesPrior {
		if u, _ := st.stmts.getUnnamed(); u != nil {
			info = info.or(u.info)
		} else {
			info.class = classify.Write
		}
	}
	if b.usesPortal {
		info.class = classify.Write
	}
	return info
}

// batchWork turns a routable batch into a request.
func (s *session) batchWork(st *routeState, b *batch) work {
	info := st.classifyBatch(b)
	sql := ""
	if len(b.sqls) > 0 {
		sql = b.sqls[0]
	} else if len(b.refs) > 0 {
		if ns := st.stmts.get(b.refs[0]); ns != nil {
			sql = ns.sql
		}
	} else if u, _ := st.stmts.getUnnamed(); u != nil {
		sql = u.sql
	}
	return work{
		class:   info.class,
		sql:     sql,
		breaks:  info.breaks,
		setsCtx: info.setsCtx,
		writes:  info.class == classify.Write && b.executes,
		build: func(conn *backend.Conn, idle bool) *rewriter {
			rw := s.newRewriter(st, conn, true)
			rw.classify = b.classifier()
			rw.ctxLater = info.setsCtx
			eachMessage(b.raw, rw.msg)
			rw.payload = rw.finish(idle)
			return rw
		},
	}
}

// pinExtended is the fallback for an extended-protocol batch routing can't
// handle: one that sends a FunctionCall or an unexpected message, or is too
// big to buffer, and with max_prepared_statements at 0, one that names a
// statement or portal. It pins the session to the primary, or to the backend
// an open transaction already holds, and hands off to the continuous relay
// for the rest of the session, which is what pgpilot did with every
// extended-protocol session before batches were routed.
func (s *session) pinExtended(ctx context.Context, st *routeState, b *batch) error {
	fresh := st.held == nil
	if fresh {
		conn, err := s.manager.AcquireAt(ctx, st.user, st.database, s.cfg.Primary)
		if err != nil {
			return s.reject("53300", "could not acquire a backend connection")
		}
		st.hold(s, conn, s.cfg.Primary)
	}
	if !st.txPooling {
		s.metrics.RoutingDecision(targetLabel(st.heldAddr, s.cfg.Primary), metrics.ReasonExtended)
	}
	s.log.Debug("pinning session to its backend", "reason", b.unroutable, "backend", st.heldAddr)
	rw := s.newRewriter(st, st.held, false)
	rw.noShared = true // pinning: the session's context is its own from here
	eachMessage(b.raw, rw.msg)
	// A fresh connection gets the usual eviction, which also closes what
	// earlier sessions left behind (orphans, client names a skipped Close
	// missed) before this one can reach them.
	pending := rw.finish(fresh)
	rw.commit()
	s.pin(ctx, st, rw, pending)
	return nil
}

// pin keeps the session on its held backend for the rest of its life,
// relaying continuously through rw, then resets the backend and returns it
// to the pool, or discards it if the session didn't end cleanly. Statement
// names are still rewritten, since the session's statements live under
// pgpilot's names on the backend.
func (s *session) pin(ctx context.Context, st *routeState, rw *rewriter, pending []segment) {
	// The continuous relay doesn't track when the backend is idle, so every
	// cancel goes through from here on, one at a time.
	s.cancel.busy()
	// From here messages go out as they arrive, and nothing is shared: the
	// session pinned because it changed its connection's state.
	rw.hoist, rw.shared, rw.noShared, rw.used = false, false, true, nil
	clean := s.relayRewritten(ctx, st.held, rw, pending, nil)
	st.stmts.left(st.held)
	s.finishBackendAt(st.user, st.database, st.heldAddr, st.held, clean)
	st.drop()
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
	var rw *rewriter
	var rest []segment
	newlyHeld := false
	if st.held == nil {
		newlyHeld = true
		if w.class == classify.Read && !st.txPooling {
			fp := ""
			if s.policy.NeedsFingerprint() {
				fp = classify.Fingerprint(w.sql)
			}
			var ok bool
			st.held, st.heldAddr, routedAddr, routedFP, rw, ok = s.dispatchRead(ctx, st.user, st.database, w.build, st.readFence(), fp)
			if !ok {
				return true, s.reject("53300", "could not acquire a backend connection")
			}
			rest = afterHead(rw.payload) // dispatchRead sent the head
		} else {
			conn, err := s.manager.AcquireAt(ctx, st.user, st.database, primary)
			if err != nil {
				return true, s.reject("53300", "could not acquire a backend connection")
			}
			st.hold(s, conn, primary)
		}
	}
	if rw == nil {
		rw = w.build(st.held, newlyHeld)
		rest = rw.payload
	}
	rw.payload = nil
	rw.commit()
	s.cancel.busy() // before the rest of the request goes out
	if w.writes && st.heldAddr == primary {
		st.wroteThisTx = true
	}
	if !st.txPooling {
		s.recordDecision(newlyHeld, w.class, st.heldAddr, primary, routedAddr != "")
	}

	start := time.Now()
	info, err := s.exchange(ctx, st.held.NetConn(), rest, rw.tr)
	elapsed := time.Since(start)
	if routedAddr != "" {
		// The read has run to ReadyForQuery; release it whatever the outcome.
		s.policy.Release(routedAddr, routedFP, elapsed)
	}
	if !st.txPooling {
		s.metrics.ObserveQueryLatency(targetLabel(st.heldAddr, primary), elapsed.Seconds())
	}
	st.ctxChanged = st.ctxChanged || w.setsCtx
	if err != nil {
		st.discard(s)
		return true, nil
	}
	if info.copyIn {
		// COPY FROM STDIN: the backend now waits on data only the client can
		// send, so pin and relay continuously.
		s.log.Debug("pinning session to its backend", "reason", "COPY", "backend", st.heldAddr)
		s.pin(ctx, st, rw, nil)
		return true, nil
	}
	return s.settle(ctx, st, info.status, w.breaks, rw), nil
}

// exchange sends rest of a request to conn from a goroutine while it relays
// the replies, so a request bigger than the socket buffers can't deadlock: a
// backend busy sending replies stops reading until they're read. Cancelling
// ctx unblocks both directions, and then the connection must be discarded.
func (s *session) exchange(ctx context.Context, conn net.Conn, rest []segment, tr *tracker) (replyInfo, error) {
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	var wrote chan error
	if len(rest) > 0 {
		wrote = make(chan error, 1)
		go func() {
			wrote <- writeSegments(conn, rest)
		}()
	}
	info, err := relayResponses(s.client, conn, tr, false)
	// Nothing the writer still waits on gets answered now: the relay failed,
	// or the backend went into COPY, which only the continuous relay can see
	// through. A request held at a gate stops there.
	tr.abort()
	if wrote != nil {
		if err != nil {
			_ = conn.SetWriteDeadline(time.Now()) // the backend isn't reading any more
		}
		if werr := <-wrote; err == nil {
			err = werr
		}
	}
	if !stop() && err == nil {
		err = ctx.Err() // the deadline is set on conn now
	}
	return info, err
}

// settle decides what happens to the held backend once a request's reply has
// been relayed, and reports whether the session is over (because it pinned).
func (s *session) settle(ctx context.Context, st *routeState, status protocol.TxStatus, breaks bool, rw *rewriter) (done bool) {
	// The request's last ReadyForQuery is in, so the backend is idle.
	s.cancel.idle()
	st.status = status
	if status == protocol.StatusIdle {
		st.ctxChanged = false
	}
	if breaks {
		s.log.Debug("pinning session to its backend", "backend", st.heldAddr)
		s.pin(ctx, st, rw, nil)
		return true
	}
	if status != protocol.StatusIdle {
		return false // still in a transaction: keep the backend pinned
	}
	// The client has its ReadyForQuery, so the request is over and a cancel
	// from here on has nothing of its to stop. Shut cancels out before the
	// fence query and the release, which ask letGo again and get the same
	// answer.
	s.cancel.letGo()
	if st.txPooling {
		st.stmts.left(st.held)
		s.releaseBetweenTransactions(st.user, st.database, st.held, st.limit > 0)
		st.drop()
		return false
	}
	if st.heldAddr == s.cfg.Primary && (st.wroteThisTx || st.fenceStale) {
		st.wroteThisTx = false
		lsn, err := s.primaryLSN(ctx, st.held)
		if err != nil {
			// The fence can't be trusted now, so strict reads go to the primary
			// until it can be read again. The failed query may have left the
			// connection partway through a reply, so it can't be reused.
			s.log.Warn("could not read the primary's WAL position", "error", err)
			st.fenceStale = true
			st.discard(s)
			return false
		}
		st.fenceStale = false
		if lsn > st.fence {
			st.fence = lsn
			s.log.Debug("advanced write fence", "lsn", lsn)
		}
	}
	st.wroteThisTx = false
	st.release(s)
	return false
}
