# 5. Transaction pooling with pg_query feature detection

Date: 2026-07-23

## Status

Accepted. Extended-protocol pinning superseded by
[ADR 0013](0013-extended-protocol-routing.md), which also extends detection to
set_config, session advisory locks, temp CREATE TABLE AS and WITH HOLD cursors.

## Context

Phase 4b gave pgpilot session pooling, where a client holds one backend for its
whole session. Transaction pooling puts many clients on fewer backends by
returning a backend to the pool between transactions. The catch is that it
breaks any feature whose state lives on the connection across transactions: a
prepared statement, a temporary table, a LISTEN registration, or a
session-level GUC. The phase calls for supporting both modes and refusing
transaction pooling when one of those features shows up.

## Decision

**Two pool modes, picked by `pool.mode` in the config: `session` (default) and
`transaction`.** In transaction mode the proxy acquires a backend for a
transaction and returns it to the pool once the transaction reaches an idle
`ReadyForQuery`. It clears the backend first with a single `DISCARD ALL` so the
next client gets a clean connection.

**Detect state-leaking statements with `pg_query`, never string matching.** The
`internal/detect` package parses each simple-query string with the real
PostgreSQL grammar and flags `PREPARE`, `CREATE TEMP TABLE`, `LISTEN`/`NOTIFY`/
`UNLISTEN`, and session-level `SET`/`RESET`. `SET LOCAL` is transaction-scoped,
so it's allowed. Anything that won't parse is treated as breaking, to be safe.

**Refuse transaction pooling by pinning, not by erroring.** When we detect a
breaking feature, the session is pinned to its current backend for the rest of
its life, and that backend doesn't go back to the pool between transactions.
The feature works correctly. The session just loses transaction-level
multiplexing. That's the graceful way to read "refuse to enter transaction
mode": the client keeps working instead of failing. A pinned backend gets reset
with `DISCARD ALL` when the session finally ends.

**Pin the extended query protocol too.** The extended protocol (Parse/Bind/
Describe/Execute/Sync) spans several messages before a response and often
carries named prepared statements. Instead of tracking that state machine at
transaction granularity, we pin any session that uses it and hand it to the
continuous relay. So transaction multiplexing applies to the simple query
protocol, which covers autocommit statements and explicit `BEGIN`/`COMMIT`
blocks.

**Use `pg_query_go` v6, not v5.** BUILD.md names `pg_query_go/v5`, but its last
release (v5.1.0) won't compile against the macOS 15.4+ SDK. Postgres's bundled
`strchrnul` port collides with the system symbol, which the SDK now declares.
v6.2.2 fixes the build, exposes the same parse API pgpilot needs, and keeps the
module's `go 1.22` floor. We had to deviate here.

## Consequences

- `make itest` checks both modes against real psql: identical results, a
  session GUC and a temp table that persist across statements (so pinning
  works), and several sessions multiplexed across a two-connection pool.
- pg_query is a cgo dependency, so the build now needs a C compiler. CI's
  `ubuntu-latest` and a stock macOS toolchain both have one.
- Detection covers the four features BUILD.md names. Session-level advisory
  locks and `WITH HOLD` cursors aren't detected. A session that relies on them
  in transaction mode, outside an explicit transaction, would lose them between
  transactions. This is a documented limitation for a later pass.
- Cancel-request handling and TLS termination are still deferred (ADRs 0002,
  0004).
