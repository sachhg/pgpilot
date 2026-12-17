package proxy

import (
	"bytes"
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

func TestRelayResponses_CountsReadyForQuery(t *testing.T) {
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

	var dst bytes.Buffer
	info, err := relayResponses(&dst, src, 2, false)
	if err != nil || info.copyIn {
		t.Fatalf("relayResponses: copyIn=%v err=%v", info.copyIn, err)
	}
	if info.status != protocol.StatusInTx {
		t.Errorf("status = %q, want the last ReadyForQuery's T", byte(info.status))
	}
	if info.parses != 1 || info.errored {
		t.Errorf("parses=%d errored=%v, want 1 and false", info.parses, info.errored)
	}
	if want := append(append([]byte{}, first...), second...); !bytes.Equal(dst.Bytes(), want) {
		t.Errorf("relayed %x\nwant %x", dst.Bytes(), want)
	}
	if src.Len() != len(extra) {
		t.Errorf("read past the second ReadyForQuery")
	}
}

func TestRelayResponses_SwallowsReplayedParseComplete(t *testing.T) {
	notice := backendWire(t, &pgproto3.NoticeResponse{Severity: "NOTICE", Message: "hi"})
	rest := backendWire(t,
		&pgproto3.BindComplete{},
		&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
	in := bytes.Join([][]byte{notice, backendWire(t, &pgproto3.ParseComplete{}), rest}, nil)

	var dst bytes.Buffer
	info, err := relayResponses(&dst, bytes.NewReader(in), 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if info.parses != 0 {
		t.Errorf("parses = %d, want the swallowed one left out", info.parses)
	}
	// The notice is async and passes through; the replayed ParseComplete is dropped.
	if want := append(append([]byte{}, notice...), rest...); !bytes.Equal(dst.Bytes(), want) {
		t.Errorf("relayed %x\nwant %x", dst.Bytes(), want)
	}
}

func TestRelayResponses_KeepsErrorWhenReplayFails(t *testing.T) {
	// If the replayed Parse fails there's no ParseComplete: the error is the
	// first reply and has to reach the client, and nothing later is dropped.
	in := backendWire(t,
		&pgproto3.ErrorResponse{Severity: "ERROR", Code: "42P01", Message: "gone"},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
	var dst bytes.Buffer
	info, err := relayResponses(&dst, bytes.NewReader(in), 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if !info.errored {
		t.Error("errored not set after an ErrorResponse")
	}
	if !bytes.Equal(dst.Bytes(), in) {
		t.Errorf("relayed %x\nwant %x", dst.Bytes(), in)
	}
}

func TestRelayResponses_StopsAtCopyIn(t *testing.T) {
	copyIn := backendWire(t,
		&pgproto3.BindComplete{},
		&pgproto3.CopyInResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
	after := backendWire(t, &pgproto3.CommandComplete{CommandTag: []byte("COPY 1")})
	src := bytes.NewReader(append(append([]byte{}, copyIn...), after...))

	var dst bytes.Buffer
	info, err := relayResponses(&dst, src, 1, false)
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
