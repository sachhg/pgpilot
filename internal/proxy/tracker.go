package proxy

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/protocol"
)

// sent is one message pgpilot sent a backend that the backend will answer.
// The tracker keeps them in send order, so each reply can be matched to the
// message it answers.
type sent struct {
	typ  byte // the frontend message type
	stmt bool // a Describe of a statement, which answers ParameterDescription first

	// injected marks a message pgpilot added on its own (a replayed Parse, an
	// eviction Close, a Sync of its own): the reply that completes it never
	// reaches the client. An error from it still does, unless quiet is set.
	injected bool
	quiet    bool
	// standIn marks a Close pgpilot sent in place of a client's Parse of a
	// statement the backend already has: its CloseComplete goes to the client
	// as ParseComplete.
	standIn bool

	// done runs when the message completes. failed runs when it doesn't:
	// skipped is true when the server skipped it after an earlier error, false
	// when it failed itself. Both may be nil.
	done   func()
	failed func(skipped bool)

	// server and client are the statement name this message carries and the
	// client's name for it, when they differ. An error answering the message
	// that names server gets client instead.
	server, client string
	// stale runs when the server answers the message with an error that says
	// the statement it named is gone (26000) or out of date (0A000), so the
	// connection's cache stops handing it out.
	stale func(code string)

	// shape, on a Describe, gets the result column types the server
	// described: none for NoData, nil if the description couldn't be read.
	shape func([]uint32)
	// gate is the gate a Describe's shape check holds, released with
	// gateAborted if the relay ends before the check is answered.
	gate *gate
	// errorAs replaces a syntax error answering the message: the refusal
	// sent at a gate.
	errorAs *pgproto3.ErrorResponse

	erred bool // a simple Query or FunctionCall that has seen an error
}

// verdict says what the relay does with one backend message.
type verdict int

const (
	forward   verdict = iota
	drop              // answers an injected message
	parseDone         // a stand-in's CloseComplete, sent as ParseComplete
	errorBody         // an ErrorResponse: the relay reads it and calls failure
	rowDesc           // a RowDescription someone wants: the relay reads it and calls described
)

// tracker matches a backend's replies to the messages pgpilot sent it. Every
// sent message is pushed before it's written, and every reply that completes
// one pops it, so the relay knows which replies to drop or change and what to
// commit once a message has run. After an error in an extended-protocol unit
// the server skips everything up to the next Sync; the ReadyForQuery that
// ends the unit pops what was skipped.
//
// The relay reads replies on one goroutine while a stream or a pinned session
// can push from another, so it locks. Callbacks run without the lock held.
type tracker struct {
	mu       sync.Mutex
	q        []*sent
	skipping bool
	// copying is set while the backend is in COPY FROM STDIN and the client
	// hasn't sent CopyDone or CopyFail yet. The server ignores a Sync then.
	copying bool
}

func newTracker() *tracker { return &tracker{} }

// push records a message about to be written to the backend.
func (t *tracker) push(m ...*sent) {
	var calls []func()
	t.mu.Lock()
	defer func() {
		t.mu.Unlock()
		for _, f := range calls {
			f()
		}
	}()
	for _, one := range m {
		if one.gate != nil && t.skipping && !t.syncQueued() {
			// The server is skipping to the next Sync, which comes after
			// this: the check won't be answered, so don't wait for it.
			calls = append(calls, skipCheck(one))
		}
		if t.copying {
			switch one.typ {
			case protocol.MsgSync:
				continue // ignored during COPY, so nothing answers it
			case msgCopyDone, msgCopyFail:
				t.copying = false
				continue
			}
		}
		t.q = append(t.q, one)
	}
}

// syncQueued reports whether a Sync is waiting for its reply.
func (t *tracker) syncQueued() bool {
	for _, m := range t.q {
		if m.typ == protocol.MsgSync {
			return true
		}
	}
	return false
}

// skipCheck returns what tells a shape check's gate that the server will
// skip it, and makes sure it's told only once.
func skipCheck(m *sent) func() {
	f := m.failed
	m.failed = nil
	if f == nil {
		return func() {}
	}
	return func() { f(true) }
}

// pushFront records messages that go out ahead of everything pushed so far.
// Only valid before any of it was written.
func (t *tracker) pushFront(m ...*sent) {
	t.mu.Lock()
	t.q = append(append([]*sent(nil), m...), t.q...)
	t.mu.Unlock()
}

// idle reports whether every message sent has been answered.
func (t *tracker) idle() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.q) == 0
}

// reply accounts for one backend message and says what to do with it.
func (t *tracker) reply(msgType byte) (verdict, error) {
	var calls []func()
	t.mu.Lock()
	v, err := t.replyLocked(msgType, &calls)
	t.mu.Unlock()
	for _, f := range calls {
		f()
	}
	return v, err
}

func (t *tracker) replyLocked(msgType byte, calls *[]func()) (verdict, error) {
	// CopyDone and CopyFail mark the end of COPY data. Outside a COPY the
	// server ignores them, and nothing answers them.
	for len(t.q) > 0 && (t.q[0].typ == msgCopyDone || t.q[0].typ == msgCopyFail) {
		t.q = t.q[1:]
	}
	if msgType == protocol.MsgErrorResponse {
		return errorBody, nil
	}
	if isAsyncMessage(msgType) || len(t.q) == 0 {
		return forward, nil
	}
	front := t.q[0]
	expect := func(types ...byte) error {
		for _, ty := range types {
			if front.typ == ty {
				return nil
			}
		}
		return fmt.Errorf("proxy: backend sent %q while %q was pending", msgType, front.typ)
	}
	switch msgType {
	case protocol.MsgParseComplete:
		if err := expect(protocol.MsgParse); err != nil {
			return forward, err
		}
		t.complete(calls)
		if front.injected {
			return drop, nil
		}
	case msgBindComplete:
		if err := expect(protocol.MsgBind); err != nil {
			return forward, err
		}
		t.complete(calls)
	case msgCloseComplete:
		if err := expect(protocol.MsgClose); err != nil {
			return forward, err
		}
		t.complete(calls)
		switch {
		case front.injected:
			return drop, nil
		case front.standIn:
			return parseDone, nil
		}
	case msgParameterDescription:
		if err := expect(protocol.MsgDescribe); err != nil {
			return forward, err
		}
		if front.injected {
			return drop, nil
		}
	case protocol.MsgRowDescription:
		// Also part of a simple query's reply, which ends at ReadyForQuery.
		if front.typ == protocol.MsgDescribe {
			if front.shape != nil {
				return rowDesc, nil
			}
			t.complete(calls)
			if front.injected {
				return drop, nil
			}
		}
	case msgNoData:
		if err := expect(protocol.MsgDescribe); err != nil {
			return forward, err
		}
		t.complete(calls)
		if f := front.shape; f != nil {
			*calls = append(*calls, func() { f([]uint32{}) })
		}
		if front.injected {
			return drop, nil
		}
	case protocol.MsgCommandComplete, msgEmptyQueryResponse:
		if front.typ == protocol.MsgExecute {
			t.complete(calls)
		}
	case msgPortalSuspended:
		if err := expect(protocol.MsgExecute); err != nil {
			return forward, err
		}
		t.complete(calls)
	case protocol.MsgReadyForQuery:
		return t.ready(calls)
	case protocol.MsgCopyInResponse:
		t.startCopy()
	}
	return forward, nil
}

// described completes the Describe a RowDescription answers, given the
// column types in it, and says what to do with the message.
func (t *tracker) described(types []uint32) verdict {
	var calls []func()
	t.mu.Lock()
	front := t.q[0] // replyLocked checked it's a Describe with a shape
	t.complete(&calls)
	t.mu.Unlock()
	for _, f := range calls {
		f()
	}
	front.shape(types)
	if front.injected {
		return drop
	}
	return forward
}

// abort releases every gate still waiting on a check, once the relay has
// ended and nothing more will be answered.
func (t *tracker) abort() {
	t.mu.Lock()
	var gates []*gate
	for _, m := range t.q {
		if m.gate != nil {
			gates = append(gates, m.gate)
		}
	}
	t.mu.Unlock()
	for _, g := range gates {
		g.resolve(gateAborted)
	}
}

// startCopy runs when the backend goes into COPY FROM STDIN. Until the
// client's CopyDone or CopyFail the server ignores Sync, so a Sync the client
// already sent in that stretch gets no reply.
func (t *tracker) startCopy() {
	kept := t.q[:1:1]
	for i, m := range t.q[1:] {
		if m.typ == msgCopyDone || m.typ == msgCopyFail {
			t.q = append(kept, t.q[i+2:]...)
			return
		}
		if m.typ != protocol.MsgSync {
			kept = append(kept, m)
		}
	}
	t.q = kept
	t.copying = true
}

// complete pops the front message as done.
func (t *tracker) complete(calls *[]func()) {
	front := t.q[0]
	t.q = t.q[1:]
	if front.done != nil {
		*calls = append(*calls, front.done)
	}
}

// ready handles ReadyForQuery, which answers a Sync, a simple Query or a
// FunctionCall. After an error in an extended unit, everything up to the Sync
// was skipped, simple queries included.
func (t *tracker) ready(calls *[]func()) (verdict, error) {
	if !t.skipping {
		front := t.q[0]
		switch front.typ {
		case protocol.MsgSync, protocol.MsgQuery, protocol.MsgFunctionCall:
		default:
			return forward, fmt.Errorf("proxy: backend sent ReadyForQuery while %q was pending", front.typ)
		}
		t.q = t.q[1:]
		switch {
		case front.erred && front.failed != nil:
			f := front.failed
			*calls = append(*calls, func() { f(false) })
		case !front.erred && front.done != nil:
			*calls = append(*calls, front.done)
		}
		if front.injected {
			return drop, nil
		}
		return forward, nil
	}
	t.skipping = false
	for len(t.q) > 0 {
		m := t.q[0]
		t.q = t.q[1:]
		if m.typ == protocol.MsgSync {
			if m.injected {
				return drop, nil
			}
			return forward, nil
		}
		if m.failed != nil {
			f := m.failed
			*calls = append(*calls, func() { f(true) })
		}
	}
	return forward, fmt.Errorf("proxy: backend sent ReadyForQuery with no Sync pending")
}

// failure accounts for an ErrorResponse, given its body, or nil when it was
// too big to read. It returns the body to send the client, with the
// statement name put back to the client's if the error is about the
// statement this message named, and whether to drop it instead.
func (t *tracker) failure(body []byte) (out []byte, dropIt bool) {
	var calls []func()
	t.mu.Lock()
	out, dropIt = t.failureLocked(body, &calls)
	t.mu.Unlock()
	for _, f := range calls {
		f()
	}
	return out, dropIt
}

func (t *tracker) failureLocked(body []byte, calls *[]func()) ([]byte, bool) {
	for len(t.q) > 0 && (t.q[0].typ == msgCopyDone || t.q[0].typ == msgCopyFail) {
		t.q = t.q[1:]
	}
	if len(t.q) == 0 {
		return body, false // a FATAL on its way out, or out of step
	}
	front := t.q[0]
	switch front.typ {
	case protocol.MsgQuery, protocol.MsgFunctionCall:
		front.erred = true // its ReadyForQuery still follows
	case protocol.MsgSync:
		// The implicit commit at Sync failed; ReadyForQuery follows.
	default:
		t.q = t.q[1:]
		if front.failed != nil {
			f := front.failed
			*calls = append(*calls, func() { f(false) })
		}
		t.skipping = true
		// Shape checks in the rest of the unit won't be answered, and the
		// requests held at their gates have to go on to the Sync.
		for _, m := range t.q {
			if m.typ == protocol.MsgSync {
				break
			}
			if m.gate != nil {
				*calls = append(*calls, skipCheck(m))
			}
		}
	}
	if front.quiet {
		return body, true
	}
	if body == nil || (front.server == "" && front.stale == nil && front.errorAs == nil) {
		return body, false
	}
	var e pgproto3.ErrorResponse
	if err := e.Decode(body); err != nil {
		return body, false
	}
	if front.errorAs != nil {
		if e.Code != "42601" {
			return body, false // an aborted transaction, say: that comes first
		}
		out, err := front.errorAs.Encode(nil)
		if err != nil {
			return body, false
		}
		return out[5:], false
	}
	switch e.Code {
	case "26000", "0A000":
		// 26000: the statement isn't there. 0A000: "cached plan must not
		// change result type", the table changed under it. Either way the
		// client will prepare it again, and that has to be a real Parse.
		if f := front.stale; f != nil {
			code := e.Code
			*calls = append(*calls, func() { f(code) })
		}
	case "42P05", "08P01":
		// A duplicate name, or the wrong number of parameters for it.
	default:
		return body, false
	}
	if front.server == "" || front.server == front.client {
		return body, false
	}
	from, to := `"`+front.server+`"`, `"`+front.client+`"`
	if !strings.Contains(e.Message, from) {
		return body, false
	}
	e.Message = strings.ReplaceAll(e.Message, from, to)
	out, err := e.Encode(nil)
	if err != nil {
		return body, false
	}
	return out[5:], false
}

// Message types the tracker reads that protocol doesn't name.
const (
	msgCopyDone = 'c' // frontend
	msgCopyFail = 'f' // frontend

	msgBindComplete         = '2'
	msgCloseComplete        = '3'
	msgParameterDescription = 't'
	msgNoData               = 'n'
	msgEmptyQueryResponse   = 'I'
	msgPortalSuspended      = 's'
)

// maxErrorBody bounds an ErrorResponse the relay buffers to rename statements
// in. Anything bigger streams through as is.
const maxErrorBody = 64 << 10

// maxRowDesc bounds a RowDescription the relay buffers to read column types
// from. Postgres allows at most 1664 columns, so it's never reached.
const maxRowDesc = 1 << 20

// rowTypes returns the column type OIDs in a RowDescription body.
func rowTypes(body []byte) []uint32 {
	if len(body) < 2 {
		return nil
	}
	n := int(binary.BigEndian.Uint16(body))
	types := make([]uint32, 0, n)
	off := 2
	for range n {
		end := bytes.IndexByte(body[off:], 0)
		if end < 0 {
			return nil
		}
		off += end + 1
		// table OID, column number, type OID, size, modifier, format
		if len(body) < off+18 {
			return nil
		}
		types = append(types, binary.BigEndian.Uint32(body[off+6:off+10]))
		off += 18
	}
	return types
}

// replyInfo sums up a relayed reply.
type replyInfo struct {
	status protocol.TxStatus // from the last ReadyForQuery
	// copyIn is set when the relay stopped at a CopyInResponse or
	// CopyBothResponse.
	copyIn bool
	// errored is set when any ErrorResponse went by.
	errored bool
}

// relayResponses forwards backend messages from src to dst through tr. It
// stops at a ReadyForQuery once tr has nothing left pending, or, with copyIn
// set, right after a CopyInResponse or CopyBothResponse: the backend is then
// waiting on client data, and only a continuous relay can carry that. With
// continuous set it does neither and runs until src fails. Large bodies are
// streamed, not buffered.
func relayResponses(dst io.Writer, src io.Reader, tr *tracker, continuous bool) (info replyInfo, err error) {
	var header [5]byte
	for {
		if _, err := io.ReadFull(src, header[:]); err != nil {
			return info, err
		}
		length := binary.BigEndian.Uint32(header[1:5])
		if length < 4 {
			return info, fmt.Errorf("proxy: backend message length %d below minimum", length)
		}
		bodyLen := int64(length - 4)
		msgType := header[0]

		v, err := tr.reply(msgType)
		if err != nil {
			return info, err
		}
		if msgType == protocol.MsgErrorResponse {
			info.errored = true
		}
		switch v {
		case drop:
			if _, err := io.CopyN(io.Discard, src, bodyLen); err != nil {
				return info, err
			}
			if msgType == protocol.MsgReadyForQuery && !continuous && tr.idle() {
				return info, nil
			}
			continue
		case parseDone:
			header[0] = protocol.MsgParseComplete
		case errorBody:
			if bodyLen > maxErrorBody {
				if _, dropIt := tr.failure(nil); dropIt {
					if _, err := io.CopyN(io.Discard, src, bodyLen); err != nil {
						return info, err
					}
					continue
				}
				break // stream it as it is
			}
			body := make([]byte, bodyLen)
			if _, err := io.ReadFull(src, body); err != nil {
				return info, err
			}
			body, dropIt := tr.failure(body)
			if dropIt {
				continue
			}
			binary.BigEndian.PutUint32(header[1:5], uint32(len(body)+4)) //nolint:gosec // G115: at most maxErrorBody plus a name
			if _, err := dst.Write(append(header[:], body...)); err != nil {
				return info, err
			}
			continue
		case rowDesc:
			if bodyLen > maxRowDesc {
				if tr.described(nil) == drop {
					if _, err := io.CopyN(io.Discard, src, bodyLen); err != nil {
						return info, err
					}
					continue
				}
				break // stream it as it is
			}
			body := make([]byte, bodyLen)
			if _, err := io.ReadFull(src, body); err != nil {
				return info, err
			}
			if tr.described(rowTypes(body)) == drop {
				continue
			}
			if _, err := dst.Write(append(header[:], body...)); err != nil {
				return info, err
			}
			continue
		}

		if _, err := dst.Write(header[:]); err != nil {
			return info, err
		}
		if msgType == protocol.MsgReadyForQuery {
			if bodyLen < 1 {
				return info, fmt.Errorf("proxy: empty ReadyForQuery")
			}
			var st [1]byte
			if _, err := io.ReadFull(src, st[:]); err != nil {
				return info, err
			}
			if _, err := dst.Write(st[:]); err != nil {
				return info, err
			}
			if bodyLen > 1 {
				if _, err := io.CopyN(dst, src, bodyLen-1); err != nil {
					return info, err
				}
			}
			info.status = protocol.TxStatus(st[0])
			if !continuous && tr.idle() {
				return info, nil
			}
			continue
		}
		if _, err := io.CopyN(dst, src, bodyLen); err != nil {
			return info, err
		}
		if !continuous && (msgType == protocol.MsgCopyInResponse || msgType == protocol.MsgCopyBothResponse) {
			info.copyIn = true
			return info, nil
		}
	}
}

// isAsyncMessage reports whether a backend message type can show up at any
// point, unprompted: a notice, a parameter change, or a notification.
func isAsyncMessage(msgType byte) bool {
	switch msgType {
	case 'N', 'S', 'A': // NoticeResponse, ParameterStatus, NotificationResponse
		return true
	}
	return false
}
