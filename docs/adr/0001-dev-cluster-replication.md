# 1. Development cluster uses physical streaming replication

Date: 2026-07-21

## Status

Accepted

## Context

Phase 1 needs a local cluster with the same shape pgpilot routes across: one
primary taking writes and two replicas serving reads. The cluster has to show
real replication lag and a real replayed-LSN position. Later phases (LSN
fencing, lag-based routing, fault injection) mean nothing against a fake or
synchronously consistent backend.

Several of the choices here had real alternatives.

## Decision

**Physical streaming replication, not logical.** The replicas are byte-for-byte
copies of the primary, kept current by streaming WAL. That's what production
read-replica setups use, and it's the only option that gives you a single,
cluster-wide `pg_last_wal_replay_lsn()` for Phase 7 to fence reads against.
Logical replication ships row changes per publication, has no whole-database
replay LSN to fence on, and doesn't replicate DDL. That makes it a bad fit for
read-your-writes routing.

**Official `postgres:16` image with an explicit standby entrypoint, not a
turnkey image.** The replica entrypoint clones the primary with `pg_basebackup
--write-recovery-conf`, then hands off to the stock postgres entrypoint. We
passed on opinionated images (Bitnami, for example) that hide replication
behind environment variables. The project wants every mechanism to be
inspectable and defensible, and replication is the one the rest of the system
leans on hardest.

**Dedicated physical replication slots, one per standby.** A slot makes the
primary keep WAL until that standby has consumed it, so a replica that drops
off for a bit catches up by streaming instead of needing a full reclone. The
alternative, `wal_keep_size`, caps retention by size and silently breaks a
replica that falls far enough behind.

**`trust` auth for replication, scoped to the compose network.** The containers
are only reachable on the isolated `pgnet` bridge and no replication port is
published. Password auth would add ceremony here without making anything safer.
Production would use `scram-sha-256` over TLS with a per-standby credential.

**High host ports (55432–55434).** Lots of machines already run Postgres on
5432 (the author's does), and binding it would make `make up` fail. The proxy
talks to the backends internally. The host mappings are only there for psql and
the smoke test.

## Consequences

- `make up` gives you a real primary plus two streaming standbys. `make smoke`
  checks that a write on the primary gets replayed and served by both replicas.
- The cluster produces genuine replication lag, which Phases 6–10 depend on.
- Never copy `trust` replication auth into a non-local deployment. This ADR
  records that boundary on purpose.
- To re-clone a standby, remove its volume (`make down -v`). The entrypoint
  bootstraps it again on the next `make up`.
