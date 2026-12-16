# 7. Replica registry, health polling, and circuit breaking

Date: 2026-07-23

## Status

Accepted.

## Context

Before pgpilot can route a read to a replica, it needs to know which backends
are up, which one is the primary, and how far behind each replica is. This
phase builds three pieces: a background poller that tracks each backend's
recovery state and replication lag, a circuit breaker that pulls a failing
backend out of rotation and probes for recovery, and config reload so the
replica set can change without a restart. The router that uses all this comes
later.

## Decision

**Poll each backend directly with one query.** The poller runs a single
statement against every backend, and it works on both a primary and a standby:

```sql
SELECT pg_is_in_recovery(),
  COALESCE(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()
                ELSE pg_current_wal_lsn() END::text, '0/0'),
  CASE WHEN pg_is_in_recovery()
       THEN EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))
       ELSE 0 END
```

The `CASE` avoids calling `pg_current_wal_lsn()` on a standby (it errors during
recovery) and `pg_last_wal_replay_lsn()` on the primary (it returns NULL
there). Asking each backend for its own view is simpler than reading
`pg_stat_replication` on the primary, and it still works when the primary is
unreachable.

**Lag in both bytes and seconds.** Byte lag is the primary's current WAL
position minus the replica's replayed position. The registry computes it by
parsing each `pg_lsn` into a 64-bit offset. Seconds lag comes from the server:
`now() - pg_last_xact_replay_timestamp()`. They answer different questions.
Bytes tells you how much WAL hasn't been replayed. Seconds tells you how old the
last replayed transaction is. The seconds number has a known quirk: on an idle,
fully caught-up cluster it keeps growing because no new transactions arrive,
even though byte lag is zero. The router will weigh both.

**A per-backend circuit breaker with exponential backoff.** Each consecutive
poll failure bumps a counter. At a threshold the breaker trips and the backend
is marked unhealthy, so the router skips it. While it's failing, the poller
backs off exponentially (with a cap) instead of hammering the backend. One
successful poll closes the breaker.

**Config reload without a restart, limited to the registry.** On `SIGHUP`
pgpilot re-reads the config file and updates the poller's backend set, so you
can add or remove replicas live. Changing the listen address, users, or pool
settings still needs a restart. Live-reloading those is deferred.

## Consequences

- The registry runs in the binary today (you can see it with
  `-log-level debug`). It's a tested library, unit-tested against a fake
  backend and integration-tested against the real primary and two replicas, and
  ready for the routing engine.
- Health polling uses the first configured user's credentials and connects to a
  database with the same name.
- The idle quirk in seconds lag is documented. Consumers should use byte lag for
  "how far behind" and treat seconds lag as a staleness bound.
