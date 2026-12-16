# 11. Benchmark methodology

Date: 2026-07-31

## Status

Accepted.

## Context

pgpilot claims it routes reads without stale-read violations. That claim needs
numbers. How much does the extra proxy hop cost? How does it compare to
pgbouncer, the standard pooler? How does the read-your-writes machinery behave
under write load? The benchmark has to be reproducible, and it has to be honest
about where pgpilot loses.

## Decision

**Two tools: pgbench and a custom generator.** pgbench (its default TPC-B,
which is write-heavy) is the baseline everyone recognizes. But TPC-B is the
wrong shape for showing what a read router does, and pgbench doesn't report
the fence-fallback rate or real percentiles. So the main tool is a custom Go
load generator (`cmd/loadgen`). It drives a read-heavy mix of point SELECTs and
point UPDATEs, records every transaction's latency for exact p50/p95/p99, and
reads pgpilot's `/metrics` to report what fraction of reads fell back to the
primary.

**The simple query protocol, everywhere.** pgpilot only routes simple queries.
The extended protocol pins a session to the primary by design (ADR 0008), so an
extended-protocol client would end up measuring pgpilot as a primary-only
pooler. The generator forces `QueryExecModeSimpleProtocol`. That also keeps
pgbouncer's transaction pooling away from the server-side prepared statements
it doesn't handle well, so the three targets stay comparable.

**Targets and scenarios.** There are three targets: a direct connection to the
primary, pgbouncer (transaction pooling), and pgpilot in both strict and
relaxed fencing. Each runs two scenarios: read-only (write ratio 0) and
read-heavy mixed (write ratio 0.2). Read-only shows pgpilot sending every read
to a replica. Mixed shows strict fencing pulling reads back to the primary
after a write.

**Honest framing: one machine, shared CPU.** All the backends and the proxy run
on one host, so the primary and both replicas fight over the same cores. This
setup *can't* show the horizontal read scaling you'd get from separate replica
hardware. What it does isolate is proxy overhead and the fencing mechanism. The
README says this plainly and reports the cases where pgpilot loses.

## Consequences

- The headline result is that pgpilot costs throughput. On this hardware it
  runs reads at roughly a third to a half of a direct connection, and below
  pgbouncer. Every query gets parsed and classified, reads take an extra hop,
  and each write costs a `pg_current_wal_lsn()` round-trip to advance the
  fence. That's the price of routing and read-your-writes, and we publish it
  instead of hiding it.
- In the mixed scenario under strict mode, with 20% writes, the fence-fallback
  rate is near 100%. Read-your-writes is doing its job and sending most reads
  to the primary, so pgpilot acts like a slower primary-only pooler there.
  Relaxed mode keeps reads on the replicas, at the cost of staleness.
- Long-lived pgpilot and pgbouncer pools can use up the primary's connection
  slots mid-run, and that silently corrupted an early run. The driver sizes the
  pools, gives pgpilot a short idle timeout, and drains between targets to stay
  under the limit. A real deployment would raise `max_connections`.
- Charts are generated as pure-Go SVG and checked in. There's no plotting
  dependency, and the comparison renders in the README on GitHub.
- Rejected: the extended protocol (it would defeat pgpilot's routing and
  mismeasure it); pgbench alone (no percentiles, no fence-fallback rate, wrong
  workload shape); and an external plotting toolchain (a whole dependency just
  for a picture).
