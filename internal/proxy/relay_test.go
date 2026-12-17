package proxy

import (
	"bytes"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sachhg/pgpilot/internal/protocol"
)

// backendWire encodes backend messages back to back.
func backendWire(t *testing.T, msgs ...pgproto3.BackendMessage) []byte {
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

// trackerFor returns a tracker expecting replies to plain client messages of
// the given types, in order.
func trackerFor(types ...byte) *tracker {
	tr := newTracker()
	for _, ty := range types {
		tr.push(&sent{typ: ty, stmt: ty == protocol.MsgDescribe})
	}
	return tr
}

func TestRelayResponses_StopsWhenEverythingIsAnswered(t *testing.T) {
	first := backendWire(t,
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{},
		&pgproto3.DataRow{Values: [][]byte{[]byte("1")}},
		&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
	second := backendWire(t,
		&pgproto3.BindComplete{},
		&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")},
		&pgproto3.ReadyForQuery{TxStatus: 'T'})
	extra := backendWire(t, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	src := bytes.NewReader(bytes.Join([][]byte{first, second, extra}, nil))

	tr := trackerFor('P', 'B', 'E', 'S', 'B', 'E', 'S')
	var dst bytes.Buffer
	info, err := relayResponses(&dst, src, tr, false)
	if err != nil || info.copyIn {
		t.Fatalf("relayResponses: copyIn=%v err=%v", info.copyIn, err)
	}
	if info.status != protocol.StatusInTx {
		t.Errorf("status = %q, want the last ReadyForQuery's T", byte(info.status))
	}
	if info.errored {
		t.Error("errored set without an ErrorResponse")
	}
	if want := append(append([]byte{}, first...), second...); !bytes.Equal(dst.Bytes(), want) {
		t.Errorf("relayed %x\nwant %x", dst.Bytes(), want)
	}
	if src.Len() != len(extra) {
		t.Errorf("read past the second ReadyForQuery")
	}
}

func TestRelayResponses_DropsInjectedReplies(t *testing.T) {
	var done []string
	tr := newTracker()
	tr.push(
		&sent{typ: 'C', injected: true}, // an eviction
		&sent{typ: 'P', injected: true, done: func() { done = append(done, "replay") }}, // a replay
		&sent{typ: 'B'}, &sent{typ: 'E'}, &sent{typ: 'S'})
	notice := backendWire(t, &pgproto3.NoticeResponse{Severity: "NOTICE", Message: "hi"})
	rest := backendWire(t,
		&pgproto3.BindComplete{},
		&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
	in := bytes.Join([][]byte{backendWire(t, &pgproto3.CloseComplete{}), notice, backendWire(t, &pgproto3.ParseComplete{}), rest}, nil)

	var dst bytes.Buffer
	if _, err := relayResponses(&dst, bytes.NewReader(in), tr, false); err != nil {
		t.Fatal(err)
	}
	// The notice is async and passes through; the injected replies are dropped.
	if want := append(append([]byte{}, notice...), rest...); !bytes.Equal(dst.Bytes(), want) {
		t.Errorf("relayed %x\nwant %x", dst.Bytes(), want)
	}
	if len(done) != 1 {
		t.Errorf("replay completions = %v, want one", done)
	}
}

func TestRelayResponses_ErrorSkipsTheRestOfTheUnit(t *testing.T) {
	var events []string
	note := func(what string) func(bool) {
		return func(skipped bool) {
			if skipped {
				events = append(events, what+" skipped")
			} else {
				events = append(events, what+" failed")
			}
		}
	}
	tr := newTracker()
	tr.push(
		&sent{typ: 'P', injected: true, failed: note("replay")},
		&sent{typ: 'B', failed: note("bind")},
		&sent{typ: 'E'},
		&sent{typ: 'S'},
		&sent{typ: 'P', failed: note("next unit")},
		&sent{typ: 'S'})
	// The replayed Parse fails: its error reaches the client, the server skips
	// to the Sync, and the next unit runs normally.
	first := backendWire(t,
		&pgproto3.ErrorResponse{Severity: "ERROR", Code: "42P01", Message: "gone"},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
	second := backendWire(t, &pgproto3.ParseComplete{}, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	var dst bytes.Buffer
	info, err := relayResponses(&dst, bytes.NewReader(append(append([]byte{}, first...), second...)), tr, false)
	if err != nil {
		t.Fatal(err)
	}
	if !info.errored {
		t.Error("errored not set after an ErrorResponse")
	}
	if want := append(append([]byte{}, first...), second...); !bytes.Equal(dst.Bytes(), want) {
		t.Errorf("relayed %x\nwant %x", dst.Bytes(), want)
	}
	if strings.Join(events, ",") != "replay failed,bind skipped" {
		t.Errorf("events = %q", events)
	}
}

func TestRelayResponses_StandInAnswersAsParseComplete(t *testing.T) {
	tr := newTracker()
	tr.push(&sent{typ: 'C', standIn: true}, &sent{typ: 'S'})
	in := backendWire(t, &pgproto3.CloseComplete{}, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	var dst bytes.Buffer
	if _, err := relayResponses(&dst, bytes.NewReader(in), tr, false); err != nil {
		t.Fatal(err)
	}
	want := backendWire(t, &pgproto3.ParseComplete{}, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	if !bytes.Equal(dst.Bytes(), want) {
		t.Errorf("relayed %x\nwant %x", dst.Bytes(), want)
	}
}

// relayError relays one ErrorResponse answering m, then a ReadyForQuery, and
// returns the error the client got.
func relayError(t *testing.T, m *sent, e *pgproto3.ErrorResponse) *pgproto3.ErrorResponse {
	t.Helper()
	tr := newTracker()
	tr.push(m, &sent{typ: protocol.MsgSync})
	e.Severity = "ERROR"
	in := backendWire(t, e, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	var dst bytes.Buffer
	if _, err := relayResponses(&dst, bytes.NewReader(in), tr, false); err != nil {
		t.Fatal(err)
	}
	fe := pgproto3.NewFrontend(bytes.NewReader(dst.Bytes()), nil)
	msg, err := fe.Receive()
	if err != nil {
		t.Fatal(err)
	}
	got, ok := msg.(*pgproto3.ErrorResponse)
	if !ok {
		t.Fatalf("client got %T, want an ErrorResponse", msg)
	}
	if _, err := fe.Receive(); err != nil {
		t.Errorf("ReadyForQuery after the error: %v", err)
	}
	return got
}

func TestRelayResponses_RenamesStatementsInErrors(t *testing.T) {
	e := relayError(t, &sent{typ: protocol.MsgBind, server: "pgpilot_12", client: "stmtcache_abc"},
		&pgproto3.ErrorResponse{Code: "08P01",
			Message: `bind message supplies 1 parameters, but prepared statement "pgpilot_12" requires 2`})
	if !strings.Contains(e.Message, `"stmtcache_abc"`) || strings.Contains(e.Message, "pgpilot_") {
		t.Errorf("error = %q, want the client's statement name", e.Message)
	}
}

func TestRelayResponses_LeavesOtherErrorsAlone(t *testing.T) {
	// A RAISE from user code that happens to quote a pgpilot_ name isn't
	// about the statement, so it reaches the client as written.
	msg := `value "pgpilot_12" is not allowed`
	e := relayError(t, &sent{typ: protocol.MsgBind, server: "pgpilot_12", client: "s1"},
		&pgproto3.ErrorResponse{Code: "P0001", Message: msg})
	if e.Message != msg {
		t.Errorf("error = %q, want it untouched", e.Message)
	}
	// Nor is a statement error about a name this message didn't carry.
	e = relayError(t, &sent{typ: protocol.MsgBind, server: "pgpilot_3", client: "s1"},
		&pgproto3.ErrorResponse{Code: "26000", Message: `prepared statement "pgpilot_4" does not exist`})
	if !strings.Contains(e.Message, "pgpilot_4") {
		t.Errorf("error = %q, want it untouched", e.Message)
	}
}

func TestRelayResponses_StaleStatementIsReported(t *testing.T) {
	for _, code := range []string{"0A000", "26000", "42P01"} {
		stale := ""
		relayError(t, &sent{typ: protocol.MsgBind, server: "pgpilot_1", client: "s1", stale: func(c string) { stale = c }},
			&pgproto3.ErrorResponse{Code: code, Message: "cached plan must not change result type"})
		if want := code != "42P01"; (stale != "") != want || (want && stale != code) {
			t.Errorf("%s: stale got %q, want it called = %v with the code", code, stale, want)
		}
	}
}

func TestRelayResponses_OutOfStepReplyIsAnError(t *testing.T) {
	// A ParseComplete when a Bind was sent means the tracker and the backend
	// disagree; carrying on would hand the client the wrong replies.
	in := backendWire(t, &pgproto3.ParseComplete{}, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	var dst bytes.Buffer
	if _, err := relayResponses(&dst, bytes.NewReader(in), trackerFor('B', 'S'), false); err == nil {
		t.Error("relayResponses accepted a reply that answers nothing sent")
	}
}

func TestRelayResponses_StopsAtCopyIn(t *testing.T) {
	copyIn := backendWire(t,
		&pgproto3.BindComplete{},
		&pgproto3.CopyInResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
	after := backendWire(t, &pgproto3.CommandComplete{CommandTag: []byte("COPY 1")})
	src := bytes.NewReader(append(append([]byte{}, copyIn...), after...))

	var dst bytes.Buffer
	info, err := relayResponses(&dst, src, trackerFor('B', 'E', 'S'), false)
	if err != nil || !info.copyIn {
		t.Fatalf("copyIn=%v err=%v, want a stop at CopyInResponse", info.copyIn, err)
	}
	if !bytes.Equal(dst.Bytes(), copyIn) {
		t.Errorf("relayed %x\nwant everything through the CopyInResponse", dst.Bytes())
	}
	if src.Len() != len(after) {
		t.Error("read past the CopyInResponse")
	}
}
