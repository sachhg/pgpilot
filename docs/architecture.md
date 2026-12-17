# pgpilot architecture

pgpilot is a transparent PostgreSQL proxy that routes reads to replicas without
serving a stale read of a session's own write. It speaks the PostgreSQL wire
protocol, authenticates each client, pools authenticated backend connections,
and classifies and routes every query. A per-session LSN fence enforces
read-your-writes.

This doc maps the components and follows a request through them. Each design
decision has an [ADR](adr/), indexed in [`docs/adr/README.md`](adr/README.md).

## Components

| Package | Responsibility |
| --- | --- |
| `cmd/pgpilot` | Entry point: load config, build the backend dialer, manager/registry/policy/metrics and client TLS, serve the proxy and the metrics endpoint, reload replicas and both TLS configs on `SIGHUP`. |
| `internal/proxy` | The client-facing server and per-session state machine: startup (SSLRequest, direct TLS, `allow`/`require`, protocol 3.2 negotiated down to 3.0), SCRAM auth, simple-query and extended-batch routing, named statement renaming and replay, fencing, failover, and cancel requests. |
| `internal/protocol` | Wire-message framing and the transaction-status tracker, over `pgproto3`. |
| `internal/scram` | SCRAM-SHA-256, both the server side (verify clients) and the client side (authenticate to backends). |
| `internal/backend` | The `Dialer` that opens every backend connection (TCP, SSLRequest and TLS per `backend_tls`, SCRAM with the server's signature checked) and sends cancel requests the same way, and the `Manager` of per-`(user, database, address)` connection pools. A `Conn` is an authenticated backend connection with its cache of pgpilot's prepared statements and the reset that runs between transactions. |
| `internal/pool` | A bounded, health-checked connection pool with backpressure and idle reaping. |
| `internal/config` | JSON configuration: listen/primary/replicas/users, pool, health, fencing, routing, observability, client and backend TLS. |
| `internal/tlsconf` | Loads TLS material for both sides: the server cert, key and client CA the proxy serves clients with, and the backend CA, client cert and mode the dialer uses. Both pick up `SIGHUP` reloads. |
| `internal/classify` | Read-vs-write classification from the pg_query parse tree, plus query fingerprints. |
| `internal/detect` | Detection of statements that leave session state behind (temp tables, `LISTEN`, `SET` and `set_config`, session advisory locks, `WITH HOLD` cursors, SQL-level `PREPARE`), so the session pins. |
| `internal/pgtree` | Shared helpers for walking pg_query parse trees, used by `classify` and `detect`. |
| `internal/registry` | Background health poller: per-backend role, replication lag, and a circuit breaker. |
| `internal/router` | The routing policy that picks among eligible replicas: round-robin, least-in-flight, or latency-scored. |
| `internal/metrics` | Prometheus instrumentation and the scrape-time state collector. |
| `internal/faultproxy` | Test-only TCP fault injector (blackhole, sever, latency). |
| `internal/pgtest` | Test-only fake Postgres that speaks SSLRequest and TLS and records cancel requests, for tests of anything that dials. |
| `internal/tlsconf/tlstest` | Test-only helper that makes throwaway CAs and certs. |
| `internal/bench` | Benchmark harness: workload runner (simple, unnamed and named statements), statistics, and SVG charts. Driven by `cmd/loadgen` and `cmd/benchreport`. |

## Session lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant P as pgpilot
    participant B as Backend (primary/replica)

    C->>P: SSLRequest
    alt tls.mode allow or require
        P-->>C: 'S'
        C->>P: TLS handshake
        Note over C,P: everything below runs over TLS
    else tls.mode disable
        P-->>C: 'N' (stay in cleartext)
    end
    C->>P: StartupMessage (user, database)
    Note over P: require mode turns away a cleartext<br/>StartupMessage with 28000 here
    P->>C: SCRAM-SHA-256 challenge
    C->>P: SCRAM proof
    P-->>C: AuthenticationOk, ReadyForQuery
    Note over P: Client authenticated; no backend held yet
    loop each simple query or extended batch (up to Sync)
        C->>P: Query, or Parse/Bind/Execute/Sync
        Note over P: classify, choose target, fence check
        P->>B: acquire pooled conn (SSLRequest, TLS, SCRAM), forward query
        B-->>P: rows … ReadyForQuery
        P-->>C: rows … ReadyForQuery
        Note over P: on write commit, advance the fence
    end
    C->>P: Terminate
    Note over P: backend returned to the pool, not closed
```

pgpilot authenticates the client itself and doesn't hold a backend connection
until the first query, so an idle client doesn't tie up a backend. A few
startup variations:

- A PostgreSQL 17 client using `sslnegotiation=direct` skips the SSLRequest
  and opens with the TLS handshake.
- GSSENCRequest gets `N`, and the client carries on with TLS or cleartext.
- A client asking for protocol 3.2 gets NegotiateProtocolVersion with 3.0,
  as Postgres sends, and the session runs at 3.0.
- A CancelRequest as the first packet isn't a session at all (see
  [Cancel requests](#cancel-requests)).
- Everything up to AuthenticationOk has to finish within
  `authentication_timeout` (60s by default).

Rationale:
[ADR 0004](adr/0004-auth-termination-and-pooling.md),
[ADR 0015](adr/0015-client-tls.md).

## Per-query routing

When replicas are configured, each simple query outside a transaction gets
routed on its own, and so does each extended-protocol batch (everything up to a
Sync). An explicit transaction holds one backend until it ends. A session-state
statement pins the session to one backend. Named prepared statements are
renamed per backend connection and prepared again wherever a request lands
without them, so they route like everything else.
[ADR 0013](adr/0013-extended-protocol-routing.md) has the batch rules and
[ADR 0014](adr/0014-named-prepared-statements.md) the named statements.

```mermaid
flowchart TD
    Q[Simple query or<br/>extended batch] --> CL{classify}
    CL -->|write| PRI[Primary]
    CL -->|read| FE{eligible replica?<br/>healthy and past the fence}
    FE -->|yes| POL[Routing policy picks one]
    FE -->|no| PRI
    POL --> ACQ{acquire + send}
    PRI --> ACQ
    ACQ -->|ok| RELAY[Relay response to client]
    ACQ -->|backend unreachable,<br/>read only| FO[Fail over:<br/>next replica, then primary]
    FO --> ACQ
    RELAY --> FENCE{was a write?}
    FENCE -->|yes| ADV[Advance session fence<br/>to primary WAL LSN]
    FENCE -->|no| REL[Release backend to pool]
    ADV --> REL
```

- **Extended batches**: everything up to a Sync is classified from its Parse
  messages and routed as one unit. Batches a client pipelines stay on one
  backend so replies come back in order. A batch that sends Flush before
  Sync goes to the primary, since the rest of it isn't visible yet. If a
  batch lands on a backend that doesn't have the session's unnamed or named
  statement, pgpilot parses it there first and drops the extra
  ParseComplete.
- **Classification** works from the parse tree, never string matching.
  Data-modifying CTEs, row locks, volatile functions, and `EXPLAIN ANALYZE` all
  come out as writes. [ADR 0006](adr/0006-query-classification.md).
- **Fencing** decides when a replica can serve a read. After a write commits,
  the session's fence moves to the primary's WAL position, and a later read only
  goes to a replica that has replayed at or past it. `strict` fences exactly,
  `bounded` allows N ms of lag, and `relaxed` is lag-only.
  [ADR 0008](adr/0008-lsn-fencing.md).
- **The routing policy** picks among eligible replicas by rotation, in-flight
  load, or a latency score keyed by query fingerprint.
  [ADR 0009](adr/0009-routing-policy-engine.md).
- **Failover**: if a read's backend is unreachable, it retries on another
  eligible replica and then the primary, before any byte reaches the client.
  Writes and mid-response faults aren't retried.
  [ADR 0012](adr/0012-fault-tolerance.md).

## Cancel requests

Each session gets a made-up pid and a random secret in BackendKeyData, kept in
a proxy-wide map until the session ends. The session also records the backend
it holds right now (address, real pid, real key): for the whole session in
session mode or once pinned, and for the current transaction or request in
transaction and routing mode. A CancelRequest with a matching key is sent to
that backend through the same `backend.Dialer`, so it follows `backend_tls`,
and nothing is sent when no backend is held.

Each session forwards one cancel at a time, and none when its backend has
nothing running (at ReadyForQuery with nothing sent since). Before a session
gives a backend back to the pool it clears the record and waits for any
cancel still on its way there. Each forward waits for Postgres
to close the cancel connection, which it does once it has signalled the
backend, so a cancel can't land on the next client's query. A forward that
times out (5 seconds) gets its connection closed instead of pooled. That
relies on the backend being Postgres itself. A cancel connection isn't
counted or logged as a session.
[ADR 0017](adr/0017-cancel-requests.md).

## Pooling and health

Backends are pooled per `(user, database, address)`, and every connection is
SCRAM-authenticated. Every backend connection, pooled or the health poller's,
is opened by one `backend.Dialer`, which sends SSLRequest and runs TLS as
`backend_tls.mode` says (default `prefer`, like libpq). A `SIGHUP` swaps the
backend TLS settings for the next connection, and connections dialed under the
old ones are replaced as they come free.
[ADR 0016](adr/0016-backend-tls.md). `pool.mode` is either `session` (a client holds a backend
for its whole session) or `transaction` (a backend goes back to the pool
between transactions). In transaction mode, pg_query detection pins any session
that uses a feature transaction pooling would break. Each backend connection
keeps the prepared statements pgpilot made on it, up to
`pool.max_prepared_statements`. The reset between transactions does what
`DISCARD ALL` does but leaves those in place, and the check on a reused
connection discards one that holds a statement pgpilot didn't make.
[ADR 0005](adr/0005-transaction-pooling-and-feature-detection.md).

A background registry polls each backend for its role and replication lag,
and trips a per-backend circuit breaker when one fails. `SIGHUP` reloads the
replica set live. [ADR 0007](adr/0007-replica-registry-and-health.md).

## Observability

When `observability.metrics_addr` is set, pgpilot serves Prometheus metrics
(sessions, TLS sessions and failures on both sides, routing decisions, fence
fallbacks, read failovers, cancel requests, per-target query latency,
per-backend lag and pool saturation), plus `pprof` if you turn it on.
Every routing decision is logged at debug with a session id.
[ADR 0010](adr/0010-observability.md).

## Deployment

A multi-stage [`Dockerfile`](../Dockerfile) builds pgpilot (with cgo, for
pg_query) into a distroless, non-root image. Pushing a `v*` tag runs
[`release.yml`](../.github/workflows/release.yml), which builds the binaries
natively for linux/amd64, linux/arm64 and darwin/arm64, attaches them with a
`SHA256SUMS` file to a draft GitHub release, and pushes a multi-arch
`ghcr.io/sachhg/pgpilot` image. [`k8s/`](../k8s/) has the Kubernetes manifests: a `Secret` holding
the whole config (it carries user passwords, so it isn't a ConfigMap), a
`Deployment`, and a `Service`. See the [deployment guide](../k8s/README.md).
