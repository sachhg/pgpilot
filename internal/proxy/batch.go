package proxy

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/protocol"
)

// maxBatchBytes caps how much of one extended-protocol batch routing buffers.
// A bigger batch takes the pinning fallback, which streams instead. It's a
// variable so tests can shrink it.
var maxBatchBytes = 64 << 20

// errClientTerminated means the client sent Terminate partway through a batch.
var errClientTerminated = errors.New("proxy: client terminated mid-batch")

// batch is what routing knows about a run of extended-protocol messages: one or
// more units that each end in Sync, or a run that ends in Flush. Anything
// routing can't follow sets unroutable and goes to the pinning fallback: a
// FunctionCall, a message it doesn't expect, and, when named statements
// aren't routed (max_prepared_statements is 0), any named statement or portal.
type batch struct {
	raw []byte // the messages exactly as the client sent them

	// named is set when named statements and portals are routed.
	named bool

	syncs int  // Sync messages seen; each one gets its own ReadyForQuery
	flush bool // hit a Flush before any Sync: the client wants output now

	sqls    []string // SQL of each Parse, named or not, in order
	classes []classify.Class
	breaks  []bool // whether each Parse's statement leaves session state
	// parsedNames are the named statements the batch parses; refs are the
	// ones it binds or describes, which may come from an earlier batch.
	parsedNames []string
	refs        []string
	// boundPortals are the named portals the batch binds.
	boundPortals []string

	// usesPrior is set when the batch binds or describes the unnamed statement
	// before parsing one, so it relies on a Parse from an earlier batch.
	usesPrior bool
	// usesPortal is set when the batch executes or describes a portal it
	// didn't bind, so it relies on a portal from an earlier batch.
	usesPortal bool
	executes   bool // has an Execute, so it can change data

	parsed bool // an unnamed Parse has been seen
	bound  bool // an unnamed Bind has been seen
	ended  bool // the last message added was Sync or Flush

	unroutable string // why routing can't handle this batch; empty if it can
}

// add records one message (full is the whole frame, header included). It
// doesn't keep the bytes; readBatch does that.
func (b *batch) add(msgType byte, full []byte) {
	b.ended = false
	switch msgType {
	case protocol.MsgSync:
		b.syncs++
		b.ended = true
		return
	case protocol.MsgFlush:
		b.flush = true
		b.ended = true
		return
	case protocol.MsgParse, protocol.MsgBind, protocol.MsgDescribe, protocol.MsgExecute, protocol.MsgClose:
	case protocol.MsgFunctionCall:
		b.unroutable = "function call"
		return
	case protocol.MsgQuery:
		b.unroutable = "simple query inside an extended batch"
		return
	default:
		b.unroutable = fmt.Sprintf("unexpected message type %q", msgType)
		return
	}

	msg, err := protocol.DecodeFrontend(msgType, full[5:])
	if err != nil {
		b.unroutable = fmt.Sprintf("malformed %q message", msgType)
		return
	}
	switch m := msg.(type) {
	case *pgproto3.Parse:
		if m.Name != "" && !b.named {
			b.unroutable = "named prepared statement"
			return
		}
		b.sqls = append(b.sqls, m.Query)
		if m.Name != "" {
			b.parsedNames = append(b.parsedNames, m.Name)
		} else {
			b.parsed = true
		}
	case *pgproto3.Bind:
		if (m.PreparedStatement != "" || m.DestinationPortal != "") && !b.named {
			b.unroutable = "named prepared statement or portal"
			return
		}
		b.noteStatement(m.PreparedStatement)
		if m.DestinationPortal != "" {
			b.boundPortals = append(b.boundPortals, m.DestinationPortal)
		} else {
			b.bound = true
		}
	case *pgproto3.Describe:
		if m.Name != "" && !b.named {
			b.unroutable = "named prepared statement or portal"
			return
		}
		if m.ObjectType == 'S' {
			b.noteStatement(m.Name)
		} else {
			b.notePortal(m.Name)
		}
	case *pgproto3.Execute:
		if m.Portal != "" && !b.named {
			b.unroutable = "named portal"
			return
		}
		b.notePortal(m.Portal)
		b.executes = true
	case *pgproto3.Close:
		if m.Name != "" && !b.named {
			b.unroutable = "close of a named statement or portal"
			return
		}
	}
}

// noteStatement records a Bind or Describe of a statement.
func (b *batch) noteStatement(name string) {
	switch {
	case name != "":
		b.refs = append(b.refs, name)
	case !b.parsed:
		b.usesPrior = true
	}
}

// notePortal records an Execute or Describe of a portal.
func (b *batch) notePortal(name string) {
	switch {
	case name == "" && !b.bound:
		b.usesPortal = true
	case name != "" && !slices.Contains(b.boundPortals, name):
		b.usesPortal = true
	}
}

// readBatch reads one batch from the client, starting from a message the caller
// already read. It stops after Sync, after Flush, or at the first message
// routing can't handle, which stays in the batch for the fallback to forward.
func readBatch(r *bufio.Reader, msgType byte, full []byte, named bool) (*batch, error) {
	b := &batch{named: named}
	b.raw = append(b.raw, full...)
	b.add(msgType, full)
	for !b.ended && b.unroutable == "" {
		n, err := nextBodyLen(r)
		if err != nil {
			return nil, err
		}
		if len(b.raw)+5+n > maxBatchBytes {
			// Leave it unread: the fallback relay streams it.
			b.unroutable = "batch too large to buffer"
			break
		}
		t, m, err := readMessage(r)
		if err != nil {
			return nil, err
		}
		if t == protocol.MsgTerminate {
			return nil, errClientTerminated
		}
		b.raw = append(b.raw, m...)
		b.add(t, m)
	}
	return b, nil
}

// nextBodyLen peeks at the next message's header and returns its body length,
// without consuming anything.
func nextBodyLen(r *bufio.Reader) (int, error) {
	hdr, err := r.Peek(5)
	if err != nil {
		return 0, err
	}
	length := binary.BigEndian.Uint32(hdr[1:5])
	if length < 4 {
		return 0, fmt.Errorf("proxy: message length %d below minimum", length)
	}
	return int(length - 4), nil
}

// takePipelined appends to b each further unit the client has already sent: a
// run of Parse/Bind/Describe/Execute/Close ending in Sync, sitting whole in the
// read buffer, that routing can handle. Those units go to the same backend as
// b, so the responses come back in order without a round trip per unit. A unit
// that hasn't fully arrived, or that routing can't handle, is left for the next
// read.
func takePipelined(r *bufio.Reader, b *batch) {
	for len(b.raw) < maxBatchBytes {
		n := bufferedUnitLen(r)
		if n == 0 {
			return
		}
		buf, err := r.Peek(n)
		if err != nil {
			return
		}
		// Only ever appended to, so b is untouched if the unit is rejected.
		next := *b
		for off := 0; off < n; {
			end := off + 1 + int(binary.BigEndian.Uint32(buf[off+1:off+5]))
			next.raw = append(next.raw, buf[off:end]...)
			next.add(buf[off], buf[off:end])
			off = end
		}
		if next.unroutable != "" {
			return
		}
		if _, err := r.Discard(n); err != nil {
			return
		}
		*b = next
	}
}

// bufferedUnitLen returns the length of the unit at the front of r's buffer, if
// all of it is there: extended-protocol messages up to and including a Sync. It
// returns 0 when there's no complete unit, or when the run holds anything but
// Parse, Bind, Describe, Execute, Close and Sync.
func bufferedUnitLen(r *bufio.Reader) int {
	buf, err := r.Peek(r.Buffered())
	if err != nil {
		return 0
	}
	for off := 0; off+5 <= len(buf); {
		length := binary.BigEndian.Uint32(buf[off+1 : off+5])
		if length < 4 {
			return 0
		}
		end := off + 1 + int(length)
		if end > len(buf) {
			return 0
		}
		switch buf[off] {
		case protocol.MsgParse, protocol.MsgBind, protocol.MsgDescribe, protocol.MsgExecute, protocol.MsgClose:
		case protocol.MsgSync:
			return end
		default:
			return 0
		}
		off = end
	}
	return 0
}

// eachMessage calls fn for every whole message in raw.
func eachMessage(raw []byte, fn func(msgType byte, full []byte)) {
	for off := 0; off+5 <= len(raw); {
		end := off + 1 + int(binary.BigEndian.Uint32(raw[off+1:off+5]))
		if end > len(raw) || end < off+5 {
			return
		}
		fn(raw[off], raw[off:end])
		off = end
	}
}

// classifier hands out b's classification of each Parse in order, so the
// rewriter doesn't parse the SQL a second time.
func (b *batch) classifier() func(sql string) (classify.Class, bool) {
	i := 0
	return func(sql string) (classify.Class, bool) {
		if i < len(b.sqls) && i < len(b.classes) && b.sqls[i] == sql {
			i++
			return b.classes[i-1], b.breaks[i-1]
		}
		return classifySQL(sql)
	}
}
