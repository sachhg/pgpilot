# 8. LSN fencing for read-your-writes routing

Date: 2026-07-23

## Status

Accepted. Extended-protocol pinning superseded by
[ADR 0013](0013-extended-protocol-routing.md).

## Context

pgpilot exists to route reads to replicas *without* serving a stale read of the
session's own write. Lag-based routing ("only use a replica when lag is low")
is probabilistic. This phase makes it exact: once a session writes, its later
reads can only go to a replica that has provably replayed that write. It's also
the phase where pgpilot goes from a primary-only pooler to a router.

## Decision

**Route per query, classify with `internal/classify`.** When replicas are
configured, a session no longer holds one backend. Outside a transaction, each
simple query gets classified. Writes go to the primary. Reads go to an eligible
replica, or to the primary if none qualifies. An explicit transaction is pinned
to one backend, and since `BEGIN` classifies as a write, the whole transaction
runs on the primary. A query that leaves session state behind (a session GUC,
temp table, prepared statement, LISTEN) or uses the extended query protocol
pins the session to its backend, reusing the transaction-pooling machinery.

**Advance a session fence after writes.** When a write-classified query commits
on the primary, pgpilot reads `pg_current_wal_lsn()` on that connection and
stores the max as the session's fence. That's the WAL position a later read
can't read behind. Reads never move the fence, so a read that falls back to the
primary doesn't make later reads "sticky" to it.

**Three fencing modes.**

- **strict** (default): a replica can serve a read only once its *replayed*
  LSN is at or past the fence. The registry's polled replay LSN is a safe lower
  bound, since replicas only move forward. If the registry says a replica has
  reached the fence, it really has. The cost is that a read within one poll
  interval of a write may fall back to the primary.
- **bounded**: a replica within `bounded_ms` of replication lag can serve the
  read. You give up strict read-your-writes to use replicas more.
- **relaxed**: any healthy replica can serve the read (lag-only routing).

## Consequences

- The acceptance test proves it. Replication is paused with
  `pg_wal_replay_pause()`, then a session writes and reads. Under strict mode
  the read returns the fresh value: the frozen replicas are behind the fence,
  so the read falls back to the primary. A relaxed read gets the stale value
  from a frozen replica.
- Each write costs one extra `pg_current_wal_lsn()` round-trip. The registry's
  polled LSN decides replica eligibility, not a per-read query, so reads don't
  add a round-trip. A fresher per-read LSN check could be a later refinement.
- Fencing is conservative. An explicit transaction or a bare `SET` also
  advances the fence, even if nothing durable was written. That's safe (never
  stale) and only sends some later reads to the primary. A fence that tracks
  actual data writes precisely is future work.
- Routing only kicks in when replicas are configured. Without them pgpilot is
  the primary-only pooler from earlier phases. When several replicas are
  eligible, it picks the first one for now. The routing policy engine (Phase 8)
  makes that choice smarter.
