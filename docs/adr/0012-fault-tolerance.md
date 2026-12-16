# 12. Fault tolerance: read failover and fault injection

Date: 2026-07-31

## Status

Accepted.

## Context

A router sits in the data path, so a backend failure shouldn't turn into a
client failure when there's somewhere else to send the work. Until now, a
routed read that couldn't reach its chosen replica dropped the client, even
when another replica or the primary was healthy. If the connection couldn't be
acquired, the client got a reject. If a pooled connection had been severed, it
got a silent close. This phase lets reads survive a backend failure and builds
the harness that proves it.

## Decision

**Fail a read over before any byte reaches the client.** `dispatchRead`
acquires a backend and writes the query inside a retry loop. If the acquire
fails, or the write fails before the response has started, it excludes that
backend and picks the next eligible replica, then the primary. It only gives up
once every candidate is gone. Nothing has been streamed yet, so the client
never sees the retry. Selection reuses the existing eligibility and policy
logic with an *exclude* set, so failover still respects the fence and the
routing policy.

**The pool already heals a severed idle connection.** On acquire, the pool
health-checks a reused connection. If the check fails, it discards the
connection and dials a fresh one. So a connection that got severed while idle
is fixed by re-dialing the same (reachable) backend, and failover only kicks
in when a backend is actually unreachable.

**Writes and in-transaction statements don't fail over.** A write has to go to
the primary, and a pinned session has to stay on its backend. Neither has a
healthy alternative, so a failure there legitimately drops the client.

**A fault that hits mid-response drops, because it has to.** Once relaying has
started, the client already has part of the answer. pgpilot can't re-run the
query somewhere else, any more than a direct connection could. That's the limit
of what failover can promise, and it's deliberate.

**Inject faults in-process, with no external tool.** `internal/faultproxy` is
a TCP forwarder that can blackhole (refuse new connections, simulating a
backend that's down), sever (drop live connections, simulating a backend cut
mid-query), and add latency. Tests point pgpilot's backends at fault proxies and
toggle faults directly. They use a long health-poll interval so a fault doesn't
immediately flip the registry. That way the tests hit the failover path instead
of plain health avoidance.

## Consequences

- Four invariants are checked end to end: no read is dropped while a healthy
  backend exists; severed connections don't lose reads; strict fencing never
  serves a stale read, even with one replica down and the rest frozen; and
  there's no connection or goroutine leak under churn. Each failover increments
  `read_failovers_total`.
- Leak detection waits for `runtime.NumGoroutine` to settle back to a
  post-startup baseline and for the pool's own in-use count to return to zero.
  We didn't add a goroutine-leak dependency. The connection-count check is the
  exact, deterministic one, and it needs nothing new in go.mod.
- Failover costs nothing on the common path. When the first backend answers,
  the retry loop runs once.
- Rejected: an external fault injector like toxiproxy (a dependency and a
  process to manage, for what a small in-process forwarder already does);
  killing replica containers as the only fault (racy, since the registry may
  notice before the test does and hide the failover path); and a
  goroutine-leak library (the pool's in-use count already proves the property
  that matters).
