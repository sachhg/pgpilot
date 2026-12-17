package proxy

import (
	"bufio"
	"bytes"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
)

// wire encodes frontend messages back to back, the way a client sends them.
func wire(t *testing.T, msgs ...pgproto3.FrontendMessage) []byte {
	t.Helper()
	var out []byte
	for _, m := range msgs {
		var err error
		out, err = m.Encode(out)
		if err != nil {
			t.Fatalf("encode %T: %v", m, err)
		}
	}
	return out
}

// unnamedExec is what pgx sends for a query in QueryExecModeExec.
func unnamedExec(sql string) []pgproto3.FrontendMessage {
	return []pgproto3.FrontendMessage{
		&pgproto3.Parse{Query: sql},
		&pgproto3.Bind{},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
	}
}

// readTestBatch reads the first batch out of raw, like serveRouting does,
// with named statements routed.
func readTestBatch(t *testing.T, raw []byte) (*batch, *bufio.Reader) {
	t.Helper()
	return readTestBatchNamed(t, raw, true)
}

func readTestBatchNamed(t *testing.T, raw []byte, named bool) (*batch, *bufio.Reader) {
	t.Helper()
	r := bufio.NewReaderSize(bytes.NewReader(raw), clientReadBuffer)
	msgType, full, err := readMessage(r)
	if err != nil {
		t.Fatalf("read first message: %v", err)
	}
	b, err := readBatch(r, msgType, full, named)
	if err != nil {
		t.Fatalf("readBatch: %v", err)
	}
	return b, r
}

func TestReadBatch_UnnamedExecUpToSync(t *testing.T) {
	msgs := append(unnamedExec("SELECT $1::int"), &pgproto3.Sync{})
	raw := wire(t, msgs...)
	trailing := wire(t, &pgproto3.Query{String: "SELECT 2"})
	b, r := readTestBatch(t, append(append([]byte{}, raw...), trailing...))

	if b.unroutable != "" {
		t.Fatalf("unroutable = %q, want routable", b.unroutable)
	}
	if !bytes.Equal(b.raw, raw) {
		t.Errorf("batch bytes differ from what the client sent")
	}
	if b.syncs != 1 || b.flush {
		t.Errorf("syncs=%d flush=%v, want 1 Sync and no Flush", b.syncs, b.flush)
	}
	if len(b.sqls) != 1 || b.sqls[0] != "SELECT $1::int" {
		t.Errorf("sqls = %q", b.sqls)
	}
	if !b.executes || b.usesPrior || b.usesPortal {
		t.Errorf("executes=%v usesPrior=%v usesPortal=%v", b.executes, b.usesPrior, b.usesPortal)
	}
	// The batch must stop at Sync and leave the next message unread.
	if msgType, _, err := readMessage(r); err != nil || msgType != 'Q' {
		t.Errorf("next message = %q, %v; want the trailing Query", msgType, err)
	}
}

func TestReadBatch_StopsAtFlush(t *testing.T) {
	raw := wire(t, &pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Flush{})
	b, _ := readTestBatch(t, raw)
	if !b.flush || b.syncs != 0 {
		t.Errorf("flush=%v syncs=%d, want a Flush-terminated batch", b.flush, b.syncs)
	}
}

func TestReadBatch_NamedThingsAreUnroutableWhenOff(t *testing.T) {
	cases := []struct {
		name string
		msgs []pgproto3.FrontendMessage
		off  bool // only unroutable with max_prepared_statements at 0
	}{
		{"named Parse", []pgproto3.FrontendMessage{&pgproto3.Parse{Name: "s1", Query: "SELECT 1"}}, true},
		{"Bind of a named statement", []pgproto3.FrontendMessage{&pgproto3.Bind{PreparedStatement: "s1"}}, true},
		{"Bind to a named portal", []pgproto3.FrontendMessage{&pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Bind{DestinationPortal: "p1"}}, true},
		{"Describe of a named statement", []pgproto3.FrontendMessage{&pgproto3.Describe{ObjectType: 'S', Name: "s1"}}, true},
		{"Describe of a named portal", []pgproto3.FrontendMessage{&pgproto3.Describe{ObjectType: 'P', Name: "p1"}}, true},
		{"Execute of a named portal", []pgproto3.FrontendMessage{&pgproto3.Execute{Portal: "p1"}}, true},
		{"Close of a named statement", []pgproto3.FrontendMessage{&pgproto3.Close{ObjectType: 'S', Name: "s1"}}, true},
		{"FunctionCall", []pgproto3.FrontendMessage{&pgproto3.FunctionCall{Function: 1}}, false},
		{"CopyData", []pgproto3.FrontendMessage{&pgproto3.CopyData{Data: []byte("x")}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A Sync follows, but the batch must stop at the unroutable message so
			// the fallback forwards it and relays the rest.
			raw := wire(t, append(tc.msgs, &pgproto3.Sync{})...)
			b, _ := readTestBatchNamed(t, raw, false)
			if b.unroutable == "" {
				t.Fatal("batch is routable, want the pinning fallback")
			}
			if b.syncs != 0 {
				t.Errorf("read past the unroutable message to the Sync")
			}
			b, _ = readTestBatchNamed(t, raw, true)
			if tc.off && (b.unroutable != "" || b.syncs != 1) {
				t.Errorf("with named statements routed: unroutable=%q syncs=%d, want a routable unit", b.unroutable, b.syncs)
			}
			if !tc.off && b.unroutable == "" {
				t.Error("routable with named statements on, want the fallback")
			}
		})
	}
}

func TestReadBatch_NamedReferences(t *testing.T) {
	b, _ := readTestBatch(t, wire(t,
		&pgproto3.Parse{Name: "a", Query: "SELECT 1"},
		&pgproto3.Bind{PreparedStatement: "a", DestinationPortal: "p"},
		&pgproto3.Execute{Portal: "p"},
		&pgproto3.Describe{ObjectType: 'S', Name: "b"},
		&pgproto3.Sync{}))
	if b.unroutable != "" {
		t.Fatalf("unroutable = %q", b.unroutable)
	}
	if len(b.sqls) != 1 || len(b.parsedNames) != 1 || b.parsedNames[0] != "a" {
		t.Errorf("sqls=%q parsedNames=%q", b.sqls, b.parsedNames)
	}
	if len(b.refs) != 2 || b.refs[0] != "a" || b.refs[1] != "b" {
		t.Errorf("refs = %q, want a and b", b.refs)
	}
	if b.usesPortal || b.usesPrior {
		t.Errorf("usesPortal=%v usesPrior=%v, want a self-contained batch", b.usesPortal, b.usesPrior)
	}

	// A named portal from an earlier batch only exists inside a transaction.
	b, _ = readTestBatch(t, wire(t, &pgproto3.Execute{Portal: "p"}, &pgproto3.Sync{}))
	if !b.usesPortal {
		t.Error("Execute of an unbound named portal not flagged usesPortal")
	}
}

func TestReadBatch_UnnamedReferences(t *testing.T) {
	// Bind and Execute with no Parse: the statement came from an earlier batch.
	b, _ := readTestBatch(t, wire(t, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{}))
	if !b.usesPrior || b.usesPortal || len(b.sqls) != 0 {
		t.Errorf("usesPrior=%v usesPortal=%v sqls=%q, want a reference to an earlier Parse", b.usesPrior, b.usesPortal, b.sqls)
	}

	// Parse then Bind in the same batch is self-contained.
	b, _ = readTestBatch(t, wire(t, append(unnamedExec("SELECT 1"), &pgproto3.Sync{})...))
	if b.usesPrior || b.usesPortal {
		t.Errorf("self-contained batch flagged usesPrior=%v usesPortal=%v", b.usesPrior, b.usesPortal)
	}

	// Execute with no Bind relies on a portal from earlier.
	b, _ = readTestBatch(t, wire(t, &pgproto3.Execute{}, &pgproto3.Sync{}))
	if !b.usesPortal {
		t.Error("Execute without Bind not flagged usesPortal")
	}

}

func TestReadBatch_TerminateMidBatch(t *testing.T) {
	r := bufio.NewReader(bytes.NewReader(wire(t, &pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Terminate{})))
	msgType, full, _ := readMessage(r)
	if _, err := readBatch(r, msgType, full, true); !errors.Is(err, errClientTerminated) {
		t.Errorf("readBatch err = %v, want errClientTerminated", err)
	}
}

func TestTakePipelined_GroupsWholeBufferedUnits(t *testing.T) {
	first := wire(t, append(unnamedExec("SELECT 1"), &pgproto3.Sync{})...)
	second := wire(t, append(unnamedExec("SELECT 2"), &pgproto3.Sync{})...)
	third := wire(t, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	all := bytes.Join([][]byte{first, second, third}, nil)

	b, r := readTestBatch(t, all)
	takePipelined(r, b)
	if b.syncs != 3 {
		t.Fatalf("grouped %d units, want 3", b.syncs)
	}
	if !bytes.Equal(b.raw, all) {
		t.Error("grouped bytes differ from what the client sent")
	}
	if len(b.sqls) != 2 {
		t.Errorf("sqls = %q, want both Parses", b.sqls)
	}
	// The third unit's Bind uses the second unit's Parse, which runs first on
	// the same backend, so the group doesn't depend on anything earlier.
	if b.usesPrior {
		t.Error("group flagged usesPrior although a Parse precedes every Bind")
	}
	if r.Buffered() != 0 {
		t.Errorf("%d bytes left in the buffer", r.Buffered())
	}
}

func TestTakePipelined_LeavesWhatItCannotRoute(t *testing.T) {
	first := wire(t, append(unnamedExec("SELECT 1"), &pgproto3.Sync{})...)
	named := wire(t, &pgproto3.Parse{Name: "s1", Query: "SELECT 2"}, &pgproto3.Sync{})
	b, r := readTestBatchNamed(t, append(append([]byte{}, first...), named...), false)
	takePipelined(r, b)
	if b.syncs != 1 || b.unroutable != "" {
		t.Fatalf("syncs=%d unroutable=%q, want only the first unit taken", b.syncs, b.unroutable)
	}
	if r.Buffered() != len(named) {
		t.Errorf("buffered = %d, want the named unit (%d bytes) left unread", r.Buffered(), len(named))
	}
}

func TestTakePipelined_LeavesPartialAndFlushUnits(t *testing.T) {
	first := wire(t, append(unnamedExec("SELECT 1"), &pgproto3.Sync{})...)
	partial := wire(t, unnamedExec("SELECT 2")...) // no Sync yet
	b, r := readTestBatch(t, append(append([]byte{}, first...), partial...))
	takePipelined(r, b)
	if b.syncs != 1 || r.Buffered() != len(partial) {
		t.Errorf("took a unit that hasn't fully arrived (syncs=%d, buffered=%d)", b.syncs, r.Buffered())
	}

	flush := wire(t, &pgproto3.Parse{Query: "SELECT 2"}, &pgproto3.Flush{}, &pgproto3.Sync{})
	b, r = readTestBatch(t, append(append([]byte{}, first...), flush...))
	takePipelined(r, b)
	if b.syncs != 1 || r.Buffered() != len(flush) {
		t.Errorf("took a unit with a Flush in it (syncs=%d, buffered=%d)", b.syncs, r.Buffered())
	}
}

func TestReadBatch_TooLargeLeavesTheRestUnread(t *testing.T) {
	defer func(old int) { maxBatchBytes = old }(maxBatchBytes)
	maxBatchBytes = 64

	big := &pgproto3.Bind{Parameters: [][]byte{bytes.Repeat([]byte("x"), 100)}}
	rest := wire(t, big, &pgproto3.Execute{}, &pgproto3.Sync{})
	b, r := readTestBatch(t, append(wire(t, &pgproto3.Parse{Query: "SELECT $1"}), rest...))
	if b.unroutable == "" {
		t.Fatal("oversized batch is routable")
	}
	// The big message stays in the reader for the fallback to stream.
	if r.Buffered() != len(rest) {
		t.Errorf("buffered = %d, want the unread %d bytes", r.Buffered(), len(rest))
	}
}
