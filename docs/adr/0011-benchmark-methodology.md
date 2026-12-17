# 11. Benchmark methodology

Date: 2026-07-31

## Status

Accepted. Updated for v0.2.0 (see the last section): the extended protocol
and TLS are measured now, and every cell runs three times.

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

## Update for v0.2.0

Date: 2026-12-16

pgpilot routes the extended protocol now, unnamed and named statements alike
([ADR 0013](0013-extended-protocol-routing.md),
[ADR 0014](0014-named-prepared-statements.md)), so the reason for "simple
protocol everywhere" is gone, and simple-only numbers no longer show what
most drivers send. It also does TLS on both sides
([ADR 0015](0015-client-tls.md), [ADR 0016](0016-backend-tls.md)), which has
a cost worth showing. The suite changes like this:

**Three exec modes per shape.** `cmd/loadgen` takes `-exec-mode`, and each of
the read-only and mixed shapes runs three ways:

- `readonly` and `mixed`: simple protocol, unchanged from v0.1.0, so those two
  stay comparable with the old results.
- `readonly-unnamed` and `mixed-unnamed`: pgx's `exec` mode. Each query is
  Parse, Bind, Describe, Execute, Sync on the unnamed statement, in one round
  trip.
- `readonly-named` and `mixed-named`: pgx's default `cache-statement` mode.
  Each connection prepares a named statement once and then sends only Bind
  and Execute. Through pgpilot that exercises the shared statement cache and
  the replay on a backend that doesn't have the statement yet.

`describe-exec` and `cache-describe` are in the loadgen but not the suite.
describe-exec adds a round trip per query on every target alike, so it mostly
measures the network.

**pgbouncer gets `max_prepared_statements`.** In transaction mode pgbouncer
only handles named statements when `max_prepared_statements` is set (added in
1.21, defaulting to 200 from 1.22). We set it to 200 in the compose file so
the named scenarios are fair, and it matches pgpilot's default
`pool.max_prepared_statements`.

**Backend TLS off in the cleartext scenarios.** The dev cluster serves TLS
now, and both pgpilot (`backend_tls` defaults to `prefer`) and pgbouncer
(`server_tls_sslmode` defaults to `prefer`) would use it. The direct target
connects with `sslmode=disable`, so the cleartext pgpilot instances set
`backend_tls.mode` to `disable` and pgbouncer sets `server_tls_sslmode` to
`disable`. All three hops are cleartext, as in v0.1.0.

**One TLS scenario.** `readonly-named-tls` is `readonly-named` with TLS
everywhere: the client talks to a third pgpilot instance with
`sslmode=verify-full`, and that pgpilot talks to the backends with
`backend_tls.mode` `verify-full`. Its baseline is direct with
`sslmode=verify-full`. Comparing it with `readonly-named` gives the TLS cost
for each. Both hops use the dev cluster's throwaway test CA and cert, which
names `localhost` and `127.0.0.1`. pgbouncer sits this one out: it would need
its own client cert setup, and the question is what TLS costs pgpilot.

**Three runs per cell, medians reported.** Each cell (a scenario and a target)
runs three times. The rounds are interleaved, so round 1 of every cell runs
before round 2 of any, and a slow stretch on the laptop doesn't land on one
target. Each run gets a 2 second warmup first. `cmd/benchreport` reports the
median of the runs for tps and each percentile, the lowest and highest run's
tps, and the errors summed over all runs. pgbench also runs three times per
target and reports the median.

**A routing check.** After the loadgen runs, the suite saves each pgpilot
instance's `pgpilot_routing_decisions_total` to `bench/results/routing.txt`.
If the named or unnamed scenarios had fallen back to pinning, the `pinned` or
`extended` counts there would show it.

The framing doesn't change. It's still Docker on one laptop: the primary,
both replicas, the proxy and the load generator share the same cores, so the
absolute numbers aren't production numbers and read scaling can't show.
Compare targets within one run, not against numbers from another machine or
another day.

Consequences:

- A full run takes about 40 minutes, up from about 5.
- The v0.1.0 numbers came from one run per cell. The v0.2.0 ones are medians
  of three, on the same laptop but a newer macOS, so compare the ratios
  between targets across releases, not the raw tps.
- The "Rejected: the extended protocol" line above no longer holds. It was
  right while pgpilot pinned extended-protocol sessions to the primary.
