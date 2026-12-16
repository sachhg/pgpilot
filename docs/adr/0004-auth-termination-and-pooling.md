# 4. Terminate authentication to enable connection pooling

Date: 2026-07-21

## Status

Accepted. Supersedes the connection-handling decision in
[ADR 0002](0002-transparent-proxy-ssl-refusal.md), which passed authentication
through untouched.

## Context

Session and transaction pooling reuse a backend connection across *different*
clients. You can only reuse a backend connection that's already authenticated,
so the pooler has to own the backend's auth instead of the client. That means
the pooler also has to authenticate the client itself. ADR 0002's pass-through
model, where the client authenticates end-to-end with the backend, rules out
reuse: a pooled connection is already past startup and can't replay a new
client's handshake. Pooling forces the change.

## Decision

**pgpilot terminates authentication on both sides, the way pgbouncer does.**

- **Backend side (client role):** pgpilot opens its own connections to the
  primary and authenticates them with **SCRAM-SHA-256** (`internal/scram`
  client, driven by `internal/backend`). The pool holds these connections.
- **Client side (server role):** pgpilot verifies a connecting client with
  **SCRAM-SHA-256** (`internal/scram` server) before handing it a pooled
  backend. (This half gets wired into the proxy in the next step of the phase.)

**Credentials come from a static config file** (`internal/config`, JSON). It's
a list of users with passwords, used both to verify clients and to open backend
connections. This is pgbouncer's "userlist" model. We rejected two
alternatives:

- **`auth_query`** (fetch each user's SCRAM verifier from the backend at
  runtime) is closer to production, but it adds a bootstrap connection,
  verifier caching, and more failure modes. Too much for this project's scope.
- **Cleartext client auth** would skip implementing the SCRAM *server*, but
  it's a weak security posture and wouldn't exercise the interesting half of
  the protocol.

**Pools are keyed by `(user, database)`.** A connection authenticated as one
user against one database can't serve another. Separate pools keep them apart,
which matches how a client's identity maps to a backend session.

**Connections are reset before reuse** with `ROLLBACK` followed by
`DISCARD ALL`, sent as *separate* simple queries. Combined into one
multi-statement query they'd run inside an implicit transaction block, and
`DISCARD ALL` isn't allowed there. DISCARD ALL clears prepared statements, temp
tables, LISTEN registrations, and session GUCs, so a reused connection looks
fresh. If the reset fails, the connection gets thrown away instead of reused.

## Consequences

- The SCRAM-SHA-256 implementation is tested against real PostgreSQL: the
  backend connector authenticates to the primary, and the server rejects wrong
  passwords.
- pgpilot now needs a config file (`-config`), which replaces the `-primary`
  flag. Config hot-reload is a Phase 6 concern.
- Because pgpilot authenticates clients itself, `sslmode=require` still fails
  (TLS termination is still future work, per ADR 0002). Cancel-request handling
  is also deferred, since there's no way yet to map a client's CancelRequest to
  a pooled backend.
- Reset-based reuse assumes a well-behaved client that waits for its final
  ReadyForQuery before disconnecting. If a client disconnects abruptly
  mid-response, the connection is discarded instead of reused.
