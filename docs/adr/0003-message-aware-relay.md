# 3. Message-aware relay: frame and forward raw, decode selectively

Date: 2026-07-21

## Status

Accepted

## Context

In Phase 2 the relay treated a session as an opaque byte stream. Routing
queries (Phase 5) and fencing reads (Phase 7) mean pgpilot has to understand
the PostgreSQL v3 wire protocol. At minimum it needs to know where each message
starts and ends, its type, and the transaction status the backend reports in
ReadyForQuery. Phase 3 adds that. Several choices had real alternatives.

## Decision

**Use `jackc/pgx/v5/pgproto3` for message bodies, not a hand-rolled codec.**
The wire protocol has dozens of message types with fiddly encodings. pgproto3
is the reference Go implementation and already a dependency, so rewriting it
would be all risk and no gain. pgpilot pins pgx **v5.7.1**, the newest release
whose `go` directive stays at 1.22. That keeps the project's "Go 1.22+" floor.

**Frame and forward raw bytes; decode only what we use.** The relay reads each
message's five-byte header (type + length), forwards the message
byte-for-byte, and only decodes the messages it acts on (today that's
ReadyForQuery, for transaction status). The other option was to decode every
message into a struct and re-encode it onto the wire. That makes transparency
depend on pgproto3 encoding and decoding every message bit-exactly, and a
decode bug could corrupt a session. Forwarding raw means pgpilot can't garble a
session it doesn't fully understand, and it can still parse what it needs.

**Stream messages over 64 KiB instead of buffering them.** A wide DataRow or a
big CopyData can reach ~2 GiB. The relay buffers small bodies so it can hand
them to the decoder, but streams larger ones straight through with `io.CopyN`.
Memory stays bounded no matter how big the message is.

**Recover from decoder panics.** This phase requires a fuzz target on the
decoder, and it found right away that pgproto3 *panics* on some truncated
bodies. An empty Query body indexes past the end of the slice. pgpilot decodes
bytes straight off the wire, possibly from a hostile client, so the decoder
wraps every pgproto3 `Decode` in a recover and returns an error. Otherwise a
panic in one connection's goroutine would take down the whole proxy.

## Consequences

- The proxy is now protocol-aware. It frames every message and tracks each
  session's transaction status (`I`/`T`/`E`), logged at debug level. The router
  will use this status to pin a session to one backend for the length of a
  transaction.
- Round-trip tests cover all twelve message types this phase names, and the
  decoder is fuzzed. The panic the fuzzer found is now a regression test.
- Transparency holds. The psql-through-proxy integration test still shows
  byte-identical behavior, SCRAM auth included, which now flows through as
  ordinary framed messages.
- Full per-message decoding in the live path is put off on purpose until the
  phase that needs it (query classification). Today only the messages we
  consume get decoded, so we don't pay for work nothing reads yet.
