# 2. Transparent proxy: refuse TLS and pass startup/auth through untouched

Date: 2026-07-21

## Status

Superseded. [ADR 0004](0004-auth-termination-and-pooling.md) replaced the
auth pass-through, and [ADR 0015](0015-client-tls.md) replaced the TLS refusal.

## Context

Phase 2 is the first time pgpilot sits in the connection path. Before it can
route anything, it has to accept a client the way PostgreSQL would, get that
client authenticated against a backend, and relay the session's bytes. Two
decisions here have real alternatives.

### TLS negotiation

A libpq client (psql with the default `sslmode=prefer`) opens a connection by
sending an `SSLRequest` before any StartupMessage. That's a startup packet whose
version field is the sentinel `80877103`. Some clients also send a
`GSSENCRequest` (`80877104`) first. The server answers with one byte: `S` to
proceed under TLS, or `N` to carry on in cleartext.

Options:

1. **Refuse with `N`** and let the client fall back to cleartext.
2. **Terminate TLS at the proxy**: present a certificate, decrypt, and forward
   cleartext (or re-encrypt) to the backend.
3. **Pass TLS through** to the backend transparently.

### Startup and authentication

PostgreSQL authenticates with SCRAM-SHA-256 by default. It's a multi-message
challenge/response bound to the exact StartupMessage parameters. A proxy that
puts itself in the middle of that exchange has to either implement it or relay
it.

## Decision

**Refuse SSL/GSS with `N` for now, and document it.** The proxy replies `N` to
every `SSLRequest`/`GSSENCRequest` and then reads the client's real
StartupMessage. Staying in cleartext lets later phases parse the protocol
(Phase 3) without solving TLS termination first. This is a deliberate Phase 2
limitation, not where we want to end up. Option 2 (terminate TLS, probably with
SNI and per-backend policy) is the plan, and that's why negotiation is handled
explicitly instead of piped through blindly.

**Pass the startup packet and the whole auth exchange through to the primary
untouched.** The proxy forwards the client's StartupMessage byte-for-byte, then
relays raw bytes both ways, so SCRAM runs directly between client and backend.
The proxy never sees or needs credentials, and it can't corrupt an exchange it
doesn't interpret. Parsing individual messages waits until Phase 3, where we
need it to classify queries and track transaction state.

## Consequences

- Clients have to allow a non-TLS connection to pgpilot. With `sslmode=prefer`
  (the libpq default) the fallback is automatic. `sslmode=require` will fail
  until TLS termination lands. The README calls this out.
- Since auth is end-to-end, pgpilot works with whatever auth method the backend
  is configured for, SCRAM included, without implementing any of it.
- Forwarding is byte-transparent, so `CancelRequest` packets and every startup
  parameter go through unmodified.
- Each session runs two copy goroutines plus a watcher tied to the server's
  context. On shutdown the context is cancelled, both connections close, and
  `Serve` waits for every session to drain. No goroutines leak, and a
  race-enabled shutdown test covers it.
