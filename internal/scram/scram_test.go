package scram

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

// runExchange drives a full client/server SCRAM exchange and returns any error.
func runExchange(t *testing.T, client *Client, server *Server) error {
	t.Helper()
	clientFirst := client.FirstMessage()
	serverFirst, err := server.HandleClientFirst(clientFirst)
	if err != nil {
		return err
	}
	clientFinal, err := client.HandleServerFirst(serverFirst)
	if err != nil {
		return err
	}
	serverFinal, err := server.HandleClientFinal(clientFinal)
	if err != nil {
		return err
	}
	return client.HandleServerFinal(serverFinal)
}

func TestExchange_Succeeds(t *testing.T) {
	client, err := NewClient("pencil")
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer("pencil", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := runExchange(t, client, server); err != nil {
		t.Fatalf("valid exchange failed: %v", err)
	}
}

func TestExchange_Deterministic(t *testing.T) {
	// Fixed nonces and salt make the exchange reproducible; it must still verify
	// end to end. This locks the message construction and crypto wiring.
	client := &Client{password: "hunter2", clientNonce: "clientNONCEfixed01"}
	server := &Server{
		password:    "hunter2",
		serverNonce: "serverNONCEfixed02",
		salt:        []byte("0123456789abcdef"),
		iterations:  4096,
	}
	if err := runExchange(t, client, server); err != nil {
		t.Fatalf("deterministic exchange failed: %v", err)
	}
}

func TestExchange_WrongPassword(t *testing.T) {
	client, _ := NewClient("wrong-password")
	server, _ := NewServer("real-password", false)
	err := runExchange(t, client, server)
	if !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("err = %v, want ErrAuthFailed", err)
	}
}

func TestClient_RejectsTamperedServerSignature(t *testing.T) {
	client, _ := NewClient("pencil")
	server, _ := NewServer("pencil", false)

	cf := client.FirstMessage()
	sf, _ := server.HandleClientFirst(cf)
	cfin, _ := client.HandleServerFirst(sf)
	sfin, _ := server.HandleClientFinal(cfin)

	tampered := sfin[:len(sfin)-1] + string(flipLastChar(sfin))
	if err := client.HandleServerFinal(tampered); err == nil {
		t.Fatal("client accepted a tampered server signature")
	}
}

func flipLastChar(s string) byte {
	c := s[len(s)-1]
	if c == 'A' {
		return 'B'
	}
	return 'A'
}

func TestClient_ServerError(t *testing.T) {
	client, _ := NewClient("pencil")
	if err := client.HandleServerFinal("e=invalid-proof"); err == nil || !strings.Contains(err.Error(), "invalid-proof") {
		t.Fatalf("err = %v, want a server error carrying the reason", err)
	}
}

func TestServer_RejectsChannelBinding(t *testing.T) {
	server, _ := NewServer("pencil", false)
	if _, err := server.HandleClientFirst("p=tls-server-end-point,,n=,r=abc"); err == nil {
		t.Fatal("server accepted a channel-binding request it cannot satisfy")
	}
}

func TestServer_RejectsMalformedClientFirst(t *testing.T) {
	server, _ := NewServer("pencil", false)
	for _, bad := range []string{"", "n", "n,", "n,,", "n,,x=1"} {
		if _, err := server.HandleClientFirst(bad); err == nil {
			t.Errorf("server accepted malformed client-first %q", bad)
		}
	}
}

func TestClient_RejectsMalformedServerFirst(t *testing.T) {
	client, _ := NewClient("pencil")
	_ = client.FirstMessage()
	for _, bad := range []string{"", "r=only", "s=abc,i=1", "r=x,s=notbase64!!,i=1"} {
		if _, err := client.HandleServerFirst(bad); err == nil {
			t.Errorf("client accepted malformed server-first %q", bad)
		}
	}
}

func TestClient_RejectsServerNonceNotExtendingClientNonce(t *testing.T) {
	client := &Client{password: "pencil", clientNonce: "AAAA"}
	_ = client.FirstMessage()
	// server nonce that does not start with the client nonce
	if _, err := client.HandleServerFirst("r=ZZZZ,s=MDEyMzQ1Njc4OWFiY2RlZg==,i=4096"); err == nil {
		t.Fatal("client accepted a server nonce that does not extend its own")
	}
}

// libpqStyleFinal builds a client-final message the way libpq does over TLS
// against a server that only offers SCRAM-SHA-256: the gs2 flag is "y" and c=
// carries base64("y,,").
func libpqStyleFinal(t *testing.T, password, clientFirstBare, serverFirst string) string {
	t.Helper()
	nonce, salt, iterations, err := parseServerFirst(serverFirst)
	if err != nil {
		t.Fatal(err)
	}
	salted := saltedPassword(password, salt, iterations)
	clientKey := hmacSum(salted, []byte("Client Key"))
	withoutProof := "c=" + base64.StdEncoding.EncodeToString([]byte("y,,")) + ",r=" + nonce
	authMessage := clientFirstBare + "," + serverFirst + "," + withoutProof
	proof := xorBytes(clientKey, hmacSum(sha256Sum(clientKey), []byte(authMessage)))
	return withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
}

func TestServer_AcceptsYFlagFromTLSClients(t *testing.T) {
	server, _ := NewServer("pencil", false)
	bare := "n=,r=clientnonce"
	serverFirst, err := server.HandleClientFirst("y,," + bare)
	if err != nil {
		t.Fatalf("client-first with y flag: %v", err)
	}
	if _, err := server.HandleClientFinal(libpqStyleFinal(t, "pencil", bare, serverFirst)); err != nil {
		t.Fatalf("client-final with c=eSws: %v", err)
	}
}

func TestServer_RejectsMismatchedChannelBindingEcho(t *testing.T) {
	// A client that says "n" in client-first but echoes "y,," in client-final
	// has had its messages tampered with.
	server, _ := NewServer("pencil", false)
	bare := "n=,r=clientnonce"
	serverFirst, err := server.HandleClientFirst("n,," + bare)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.HandleClientFinal(libpqStyleFinal(t, "pencil", bare, serverFirst)); err == nil {
		t.Fatal("server accepted a c= that doesn't match the client-first gs2 header")
	}
}

func TestServer_RejectsUnknownGS2Flag(t *testing.T) {
	server, _ := NewServer("pencil", false)
	if _, err := server.HandleClientFirst("x,,n=,r=abc"); err == nil {
		t.Fatal("server accepted an unknown gs2 flag")
	}
}

// finalFor builds a valid client-final message for the given gs2 header.
func finalFor(t *testing.T, password, header, clientFirstBare, serverFirst string) string {
	t.Helper()
	nonce, salt, iterations, err := parseServerFirst(serverFirst)
	if err != nil {
		t.Fatal(err)
	}
	salted := saltedPassword(password, salt, iterations)
	clientKey := hmacSum(salted, []byte("Client Key"))
	withoutProof := "c=" + base64.StdEncoding.EncodeToString([]byte(header)) + ",r=" + nonce
	authMessage := clientFirstBare + "," + serverFirst + "," + withoutProof
	proof := xorBytes(clientKey, hmacSum(sha256Sum(clientKey), []byte(authMessage)))
	return withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
}

func TestServer_RejectsAuthzid(t *testing.T) {
	// Postgres doesn't support an authorization identity, and neither does
	// pgpilot, whatever the flag.
	for _, header := range []string{"n,a=postgres,", "y,a=postgres,"} {
		server, _ := NewServer("pencil", false)
		bare := "n=,r=clientnonce"
		sf, err := server.HandleClientFirst(header + bare)
		if err != nil {
			continue
		}
		if _, err := server.HandleClientFinal(finalFor(t, "pencil", header, bare, sf)); err == nil {
			t.Errorf("authzid header %q accepted", header)
		}
	}
}

func TestServer_RejectsYFlagWhenPlusWasAdvertised(t *testing.T) {
	// "y" means the client thinks the server has no -PLUS. If the server did
	// advertise it, the offer was tampered with on the way.
	server, _ := NewServer("pencil", true)
	if _, err := server.HandleClientFirst("y,,n=,r=clientnonce"); err == nil {
		t.Fatal("y flag accepted although -PLUS was advertised")
	}
	server, _ = NewServer("pencil", true)
	if _, err := server.HandleClientFirst("n,,n=,r=clientnonce"); err != nil {
		t.Fatalf("n flag with -PLUS advertised: %v", err)
	}
}

func TestServer_YFlagWrongPasswordFails(t *testing.T) {
	server, _ := NewServer("pencil", false)
	bare := "n=,r=clientnonce"
	sf, err := server.HandleClientFirst("y,," + bare)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.HandleClientFinal(finalFor(t, "wrong", "y,,", bare, sf)); err == nil {
		t.Fatal("wrong password accepted")
	}
}

func TestServer_ChannelBindingEchoMustBeExact(t *testing.T) {
	// A c= that isn't exactly base64 of the header the client sent fails the
	// binding check even with a proof computed over it, so the check isn't
	// only backed up by the proof.
	for _, cb := range []string{"eSws=", "eSwsAA==", "biws", "eSw"} {
		server, _ := NewServer("pencil", false)
		bare := "n=,r=clientnonce"
		sf, _ := server.HandleClientFirst("y,," + bare)
		nonce, salt, iterations, _ := parseServerFirst(sf)
		clientKey := hmacSum(saltedPassword("pencil", salt, iterations), []byte("Client Key"))
		withoutProof := "c=" + cb + ",r=" + nonce
		authMessage := bare + "," + sf + "," + withoutProof
		proof := xorBytes(clientKey, hmacSum(sha256Sum(clientKey), []byte(authMessage)))
		_, err := server.HandleClientFinal(withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof))
		if err == nil || err.Error() != "scram: unexpected channel binding" {
			t.Errorf("c=%s: err = %v, want the channel binding error", cb, err)
		}
	}
}

// A server-final that arrives before server-first has nothing to check
// against, and an empty signature mustn't pass for one.
func TestClient_ServerFinalBeforeServerFirst(t *testing.T) {
	client, _ := NewClient("pencil")
	_ = client.FirstMessage()
	if err := client.HandleServerFinal("v="); err == nil {
		t.Fatal("an empty server signature passed before server-first")
	}
}
