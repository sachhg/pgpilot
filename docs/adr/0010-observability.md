# 10. Observability: metrics, logging, and profiling

Date: 2026-07-31

## Status

Accepted.

## Context

pgpilot makes routing decisions the client can't see: which backend served a
read, whether a read fell back to the primary, how loaded each pool is, how far
each replica lags. You need to see those to run it and to explain its behavior.
This phase adds Prometheus metrics, a metrics/pprof endpoint, and per-session
log correlation, without tying the whole codebase to a metrics library.

## Decision

**A private registry, not the global default.** `internal/metrics` builds its
own `prometheus.Registry` and registers the Go runtime and process collectors
on it. Nothing touches the global `DefaultRegisterer`. There's no package-level
state, tests scrape their own instance, and two proxies could run in one
process without colliding.

**Two kinds of metric, collected two ways.** Events (sessions opened/closed,
routing decisions, fence fallbacks, query latencies) are counters and
histograms, updated inline where they happen. Current state (backend health and
lag, pool occupancy) is exposed as gauges. A scrape-time `Collector` reads them
fresh from a `StateSource` on every scrape. Pushing gauges on a timer would let
them go stale between ticks and cost a goroutine. Pulling on scrape keeps them
exactly as current as the scrape.

**Labels picked to stay bounded.** Routing decisions carry `target` (primary
or replica) and `reason` (write, read, fence_fallback, pinned, extended). Query
latency carries only `target`. The pg_query fingerprint is deliberately *not* a
label. The scored router keys latency by fingerprint internally, but
fingerprints have unbounded cardinality, and one Prometheus series per query
shape would blow up the registry. Per-shape latency stays inside the router.
The exported histogram aggregates by target.

**A narrow `StateSource` interface keeps the packages apart.** The state
collector depends on two small structs and an interface, not on `registry` or
`backend`. `cmd/pgpilot` supplies the adapter. The metrics package imports
neither, and the collector is tested with a fake source.

**The endpoint is separate and optional.** Metrics and pprof get their own HTTP
server on `observability.metrics_addr`, never the Postgres listener. An empty
address binds nothing, and pprof is a second opt-in on top. The server shuts
down with the process.

**Latency is measured once and used twice.** The proxy was already timing a
routed read from dispatch to ReadyForQuery to feed the router's EWMA. That same
measurement now feeds the query-latency histogram too, and every simple query
gets timed, not only routed reads. Each routing decision is also logged at
debug with the client session id, so you can trace a metric anomaly back to
specific sessions.

## Consequences

- Query latency and routing metrics only populate in routing mode (replicas
  configured). As a plain primary-only pooler, pgpilot still exports sessions,
  pool saturation, backend health, and the Go/process metrics.
- The `reason="fence_fallback"` bucket also counts reads sent to the primary
  because every replica was unhealthy, not just reads held back by the fence.
  Both mean "no replica could serve this read", and that's the signal operators
  actually care about.
- The overhead is negligible. Counter and histogram updates are atomic, and the
  state collector only does work when Prometheus scrapes.
- prometheus/client_golang is pinned to v1.20.5, the newest release that keeps
  the module's `go 1.22` floor. v1.21+ would push it to 1.23, and the current
  latest to 1.25. We did the same thing for pg_query to hold the floor.
- Rejected: the global default registry (hidden state, awkward to test); a
  per-fingerprint latency label (cardinality explosion); and timer-pushed
  gauges (staleness and an extra goroutine, with no upside over
  pull-on-scrape).
