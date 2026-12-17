package proxy

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/backend"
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

	erred bool // a simple Query or FunctionCall that has seen an error
}

// verdict says what the relay does with one backend message.
type verdict int

const (
	forward      verdict = iota
	drop                 // answers an injected message
	parseDone            // a stand-in's CloseComplete, sent as ParseComplete
	errorRenamed         // an error that may name a server-side statement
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
	// names maps each server-side statement name pgpilot used back to the
	// client's name for it, so an error that names one reads right.
	names map[string]string
}

func newTracker() *tracker { return &tracker{} }

// push records a message about to be written to the backend.
func (t *tracker) push(m ...*sent) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, one := range m {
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

// rename records that server is the client's statement client on this backend.
func (t *tracker) rename(server, client string) {
	if server == client {
		return
	}
	t.mu.Lock()
	if t.names == nil || len(t.names) > 4096 {
		t.names = make(map[string]string)
	}
	t.names[server] = client
	t.mu.Unlock()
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
	if isAsyncMessage(msgType) || len(t.q) == 0 {
		if msgType == protocol.MsgErrorResponse {
			return errorRenamed, nil
		}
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
	case protocol.MsgRowDescription:
		// Also part of a simple query's reply, which ends at ReadyForQuery.
		if front.typ == protocol.MsgDescribe {
			t.complete(calls)
		}
	case msgNoData:
		if err := expect(protocol.MsgDescribe); err != nil {
			return forward, err
		}
		t.complete(calls)
	case protocol.MsgCommandComplete, msgEmptyQueryResponse:
		if front.typ == protocol.MsgExecute {
			t.complete(calls)
		}
	case msgPortalSuspended:
		if err := expect(protocol.MsgExecute); err != nil {
			return forward, err
		}
		t.complete(calls)
	case protocol.MsgErrorResponse:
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
		}
		if front.quiet {
			return drop, nil
		}
		return errorRenamed, nil
	case protocol.MsgReadyForQuery:
		return t.ready(calls)
	case protocol.MsgCopyInResponse:
		t.startCopy()
	}
	return forward, nil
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

// renameError rewrites server-side statement names in an ErrorResponse body
// back to the client's names. Most bodies don't mention one and come back as
// they are.
func (t *tracker) renameError(body []byte) []byte {
	if !bytes.Contains(body, []byte(`"`+backend.StatementPrefix)) {
		return body
	}
	var e pgproto3.ErrorResponse
	if err := e.Decode(body); err != nil {
		return body
	}
	t.mu.Lock()
	pairs := make([]string, 0, 2*len(t.names))
	for server, client := range t.names {
		pairs = append(pairs, `"`+server+`"`, `"`+client+`"`)
	}
	t.mu.Unlock()
	r := strings.NewReplacer(pairs...)
	e.Message, e.Detail, e.Hint = r.Replace(e.Message), r.Replace(e.Detail), r.Replace(e.Hint)
	out, err := e.Encode(nil)
	if err != nil {
		return body
	}
	return out[5:]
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
		case errorRenamed:
			if bodyLen <= maxErrorBody {
				body := make([]byte, bodyLen)
				if _, err := io.ReadFull(src, body); err != nil {
					return info, err
				}
				body = tr.renameError(body)
				binary.BigEndian.PutUint32(header[1:5], uint32(len(body)+4)) //nolint:gosec // G115: at most maxErrorBody plus a few names
				if _, err := dst.Write(append(header[:], body...)); err != nil {
					return info, err
				}
				continue
			}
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
