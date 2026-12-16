# 9. Routing policy engine

Date: 2026-07-23

## Status

Accepted.

## Context

Phase 7 got pgpilot routing reads to replicas that have replayed past the
session's fence, but when several replicas qualified it just took the first.
With more than one eligible replica, every read lands on the same backend. The
others sit idle, and the router ignores that replicas differ in load, in speed,
and in how expensive a given query is on each. This phase decides *which*
eligible replica serves a read.

Eligibility (healthy, and fresh enough under the fencing rules) already lives
in the proxy, and it's a correctness question. Picking among the eligible
replicas is a performance question with real alternatives, so it goes behind
an interface.

## Decision

**A `Policy` interface, separate from eligibility.** `internal/router` defines
`Policy.Choose(candidates, fingerprint) addr` over the replicas the proxy has
already decided are eligible. Since eligibility is settled upstream, a policy
never needs a database or the registry. It's plain Go, exercised by unit tests
and a deterministic simulator with no cluster. Every `Choose` is paired with one
`Release(addr, fingerprint, latency)`, so a load-aware policy can track
in-flight work and observed latency. A single policy instance is shared by all
sessions, so it sees the load across the whole proxy.

**Three implementations, from simple to clever.**

- **round-robin**: even rotation. Fair when the candidate set is stable, keeps
  no state, and ignores load and query cost.
- **least-in-flight**: send each read to the eligible replica with the fewest
  outstanding reads. It handles a slow or briefly overloaded replica for free.
  That replica's reads pile up, so it stops getting picked until it drains.
  This is the default. It works well, needs no config, and doesn't parse
  anything per read.
- **scored**: rank candidates by estimated completion time,
  `(inFlight + 1) * ewmaLatency(addr, fingerprint) + lagPenalty * lagSeconds`,
  and take the lowest. Keying the EWMA by pg_query fingerprint is the whole
  idea. The policy can steer an *expensive* query shape away from a replica
  that's already busy with that shape, while still sending it cheap queries. It
  also learns per-replica speed differences, because slower backends build up
  higher averages.

**least-in-flight is the default; scored is opt-in.** The scored policy needs a
pg_query fingerprint for every read, which is a cgo parse, and it only pays off
when replicas or query costs vary. Least-in-flight already copes with slow and
overloaded replicas without that cost, so it's the safe default.
`routing.policy` picks a different one, validated at load time against the
router's own names.

## Consequences

- A deterministic discrete-event simulator compares the policies with no
  database. It uses seeded arrivals, a heavy-tailed shape mix, one replica
  that's 3x slower, and each replica as a single FIFO server. It shows the
  failure it was built to show. Blind round-robin sends a third of all reads to
  the slow replica and its queue blows up (p95 into the seconds).
  Least-in-flight and scored both back off it. Scored is the only one that
  knows heavy shapes are costly on that replica, so it sends it the fewest
  reads and wins the tail. Micro-benchmarks confirm each decision stays under a
  microsecond.
- Scored trades a slightly higher median for a better tail. It piles load onto
  the fast replicas to spare the slow one, so those queue a bit more at p50
  while p95/p99 improve. That's the right trade for a router, but it is a
  trade.
- The EWMA includes queueing time, not just service time, because the proxy
  can only measure latency from dispatch to ReadyForQuery. Under load the
  estimate runs a little hot. That reinforces the right steering, but it isn't
  a clean per-shape cost model. A cost reported by the server would be cleaner,
  and that's future work.
- The scored weights are constants tuned for comparable replicas. A cluster
  with a big staleness budget or very mixed hardware might want them
  configurable. They're exported, so adding that later won't break anything.
- Rejected: random choice (no load awareness); lag-only weighting (blind to
  load and query cost, which is exactly what overloads a replica); and
  power-of-two-choices (a good cheap approximation of least-in-flight, but with
  only a handful of replicas exact least-in-flight is affordable and strictly
  better).
