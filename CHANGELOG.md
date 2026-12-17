# Changelog

All notable changes to pgpilot are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-16

pgpilot now routes what real drivers send. Extended-protocol traffic, unnamed
and named prepared statements alike, gets the same read/write routing and
fencing as simple queries, so pgx, pgjdbc, psycopg 3 and node-postgres no
longer pin to the primary. pgpilot also talks TLS on both sides, forwards
cancel requests, and ships as release binaries and a container image on
GHCR.

### Upgrading from 0.1.0

- **Trust auth is refused by default.** pgpilot now makes each backend prove
  it knows the password. If `pg_hba.conf` lets the users pgpilot connects as
  in with `trust`, set `"backend_auth": {"allow_trust": true}` before you
  upgrade, or pgpilot can't reach those backends.
- **Backend TLS defaults to `prefer`.** pgpilot sends SSLRequest to every
  backend and uses TLS when the server offers it. Servers with `ssl=off` keep
  working in cleartext. `prefer` doesn't check the cert; set
  `backend_tls.mode` to `verify-full` for that, or to `disable` for 0.1.0's
  behavior.
- **Extended-protocol reads go to replicas now.** In 0.1.0 any session that
  used the extended protocol (pgx's default, pgjdbc, psycopg 3) pinned to the
  primary. Those reads now route to replicas behind the fence like any other
  read, so replica load goes up. `pool.max_prepared_statements: 0` puts named
  statements back on the pinned path.
- **`pgpilot_sessions_opened_total` counts less.** Cancel connections, and
  connections that close before sending a startup packet (a failed TLS
  handshake, a TCP health check), aren't sessions any more. The same goes for
  `pgpilot_sessions_active` and the "session opened" log line. Dashboards that
  alert on session rate may see it drop. A connection that closes without
  sending a byte, like a TCP probe, is logged at debug level only.
- **`authentication_timeout` is new and defaults to 60s,** like Postgres. A
  client that hasn't finished the TLS handshake, StartupMessage and SCRAM by
  then is dropped. 0.1.0 waited forever.
- **The transaction-mode reset changed.** It used to run `DISCARD ALL`. It now
  does everything `DISCARD ALL` does except drop pgpilot's own shared
  statements, which stay on the connection for the next client and show up in
  `pg_prepared_statements` as `pgpilot_<n>`. Anything made with SQL `PREPARE`
  is still dropped. The reset uses PL/pgSQL and falls back to `DISCARD ALL`
  without it. A pooled connection holding a prepared statement pgpilot didn't
  make (a `PREPARE` inside a DO block, say) is now closed instead of reused.
- **Session-state reads pin the session.** A read like
  `SELECT set_config('app.tenant', $1, false)` or `pg_advisory_lock(...)` now
  runs on the primary and pins the session, so the setting can't leak to
  another client. Expect more `pinned` routing decisions if your app does
  this.
- **The container image is published** at `ghcr.io/sachhg/pgpilot` (amd64 and
  arm64), and `k8s/deployment.yaml` pulls `ghcr.io/sachhg/pgpilot:0.2.0`
  instead of a locally built `pgpilot:0.1.0`.
- **`pgpilot -version` prints more,** for example
  `pgpilot 0.2.0 (commit 1a2b3c4, go1.27.1 linux/amd64)`. Scripts that parse
  it may need a tweak.

### Added

- **Extended-protocol routing.** Each batch up to Sync is classified from its
  Parse messages and routed like a simple query: writes to the primary, reads
  to an eligible replica behind the fence, transactions on one backend, and
  read failover before any reply goes back. Pipelined batches stay on one
  backend so replies come back in order. A batch that sends Flush before Sync
  goes to the primary, counted under a new `flush` routing reason. Transaction
  pooling multiplexes these batches too. See
  [ADR 0013](docs/adr/0013-extended-protocol-routing.md).
- **Named prepared statements route.** pgpilot prepares each statement on a
  backend connection under its own name (`pgpilot_<n>`), shares it between
  sessions that use the same SQL and parameter types, and prepares it again on
  whatever connection a request lands on. That covers pgx's default
  cache-statement mode and pgjdbc and psycopg 3 once a query has run five
  times. `pool.max_prepared_statements` (default 200) caps how many each
  connection keeps, dropping the least recently used.
  - Statements parsed inside a transaction, in a pinned session, or in a
    transaction that ran `SET LOCAL` or `set_config` stay private to that
    session.
  - A statement the server reports gone or stale (26000, 0A000) is parsed
    again. If a replayed statement would now return different column types
    than the client was told, the client gets the 0A000 Postgres would send,
    and pgjdbc retries it on its own as it does against Postgres.
  - `DEALLOCATE` and `DISCARD ALL` work over both protocols, SQL can't touch
    pgpilot's `pgpilot_` statements, and errors use the client's statement
    name.

  See [ADR 0014](docs/adr/0014-named-prepared-statements.md).
- **TLS between clients and pgpilot.** A new `tls` section takes `cert_file`,
  `key_file`, `min_version` (`1.2` or `1.3`), an optional `client_ca_file` for
  mutual TLS, and `mode`: `disable`, `allow` (TLS for clients that ask) or
  `require` (cleartext clients get `FATAL 28000` before auth). PostgreSQL 17's
  `sslnegotiation=direct` works too, and the SCRAM server takes the `y,,` gs2
  header libpq sends over TLS. `SIGHUP` reloads the cert, key and CA; a
  reload that would change the mode is turned down and asks for a restart.
  New metrics `pgpilot_client_tls_sessions_total{version}` and
  `pgpilot_client_tls_handshake_failures_total`. See
  [ADR 0015](docs/adr/0015-client-tls.md).
- **TLS from pgpilot to the backends.** A new `backend_tls` section covers the
  primary and every replica. `mode` works like libpq's `sslmode` (`disable`,
  `prefer`, `require`, `verify-ca`, `verify-full`), with `root_cert_file`, an
  optional client cert, `min_version`, and `server_name` to override SNI and
  the name `verify-full` checks. That makes RDS (which forces TLS from
  PostgreSQL 15) and other managed Postgres reachable. Pooled connections,
  health polls and failover redials all go through one dialer. `SIGHUP`
  reloads all of it, mode included, and connections dialed under the old
  settings are replaced as they come free. New metrics
  `pgpilot_backend_connections_total{backend,tls}` and
  `pgpilot_backend_tls_failures_total{backend}`. See
  [ADR 0016](docs/adr/0016-backend-tls.md).
- **`backend_auth.allow_trust`** (off by default) lets pgpilot into a backend
  that uses trust auth. Turning it off on reload retires connections that got
  in on trust.
- **Cancel requests are forwarded.** Ctrl-C in psql, pgx context
  cancellation, and JDBC's `Statement.cancel` and `setQueryTimeout` used to do
  nothing through pgpilot; now the query fails with `57014` as it would on
  Postgres. Each session gets its own random cancel key, and a matching
  CancelRequest goes to whichever backend is running the session's query,
  through the backend dialer so it follows `backend_tls`.
  - A cancel never lands on the next client's query: releasing a connection
    waits for any cancel on its way to it. That needs real Postgres behind
    pgpilot, not another pooler.
  - Each session forwards one cancel at a time and none while its backend is
    idle, forwards time out after 5 seconds, and at most 64 run at once.
  - New metrics `pgpilot_cancel_requests_total`,
    `pgpilot_cancel_requests_forwarded_total`,
    `pgpilot_cancel_requests_dropped_total{reason}` and
    `pgpilot_cancel_forward_errors_total`.

  See [ADR 0017](docs/adr/0017-cancel-requests.md).
- **Protocol 3.2 clients connect.** libpq 18 with `max_protocol_version` set
  to `3.2` or `latest` used to get `FATAL 08P01`. pgpilot now answers
  NegotiateProtocolVersion with 3.0, like Postgres, and the session goes on.
- **Release binaries and a container image.** A `v*` tag builds
  `pgpilot_<version>_<os>_<arch>.tar.gz` for linux/amd64, linux/arm64 and
  darwin/arm64 with a `SHA256SUMS` file, attached to a draft GitHub release,
  and pushes a multi-arch `ghcr.io/sachhg/pgpilot:<version>` and `:latest`.
- `pgpilot -version` prints the commit and Go version. `make build` stamps them
  in from `git describe`; a plain `go build` reports `dev`.
- The benchmark suite covers the extended protocol (unnamed and named
  statements) and a TLS scenario, runs every cell three times, and reports
  medians. v0.2.0 results are in [`bench/results/`](bench/results/).
- CI runs `make smoke` and `make itest` against the docker-compose cluster on
  every push and pull request.

### Changed

- Session-state detection runs on reads as well as writes, and also catches
  `set_config` without a literal `true` for `is_local`, session advisory
  locks, `CREATE TEMP TABLE ... AS`, `SELECT ... INTO TEMP` and `WITH HOLD`
  cursors.
- The transaction-mode reset keeps pgpilot's shared statements, and the pool's
  check on a reused connection discards one that holds a statement pgpilot
  didn't make (details under Upgrading).
- The dev cluster serves TLS from a throwaway test CA, and a `pgpilot_tls`
  role can only connect over TLS. Recreate an existing cluster with
  `make down && make up`.
- `k8s/deployment.yaml` pulls from GHCR and mounts an optional `pgpilot-tls`
  Secret at `/etc/pgpilot-tls` and an optional `pgpilot-backend-ca`
  ConfigMap at `/etc/pgpilot-backend-ca`.
- The Dockerfile takes `VERSION`, `COMMIT` and `GO_VERSION` build args, builds
  with Go 1.27, and sets OCI labels so the GHCR package links back to the
  repo.

### Fixed

- pgpilot only accepts AuthenticationOk from a backend once SCRAM has finished
  and the server's signature checks out. Before, anything in the path could
  skip the end of the exchange.
- A client that connected and went quiet before authenticating no longer
  holds a socket forever or holds up shutdown.
- A second SSLRequest or GSSENCRequest on one connection gets the `0A000`
  error Postgres sends, instead of another `N`.
- COPY FROM STDIN no longer hangs a session in routing or transaction pooling
  mode.
- A setting like `app.tenant` set from a read can't reach another client
  through a pooled connection any more (see the detection change above).
- If reading the primary's WAL position fails after a write, the connection is
  discarded instead of going back to the pool mid-reply, and strict reads go
  to the primary until the position can be read again.
- A pool connection that's discarded, or a slot that frees up, now wakes a
  waiter instead of leaving it to time out.
- Replica healthchecks only pass once the standby is streaming, so `make up`
  hands back a cluster that's replicating. The primary container maps
  `host.docker.internal`, which plain Docker on Linux doesn't define.

## [0.1.0] - 2026-07-31

First tagged release. pgpilot is a transparent PostgreSQL router. It
authenticates clients with SCRAM, pools backend connections, classifies each
query, and routes reads to replicas with read-your-writes LSN fencing and a
selectable policy. Reads fail over when a backend goes away, and Prometheus
metrics are exposed. The release also ships a benchmark suite and Kubernetes
manifests.

### Added

- Repository scaffolding (Phase 0): MIT license, README with the problem
  statement and roadmap, Makefile (`build`, `test`, `lint`, `up`, `down`,
  `bench`), `golangci-lint` v2 config, and a GitHub Actions CI pipeline that
  runs build, `go test -race`, and lint on every push and pull request.
- `cmd/pgpilot` entrypoint skeleton.
- Local development cluster (Phase 1): a `docker-compose.yml` that brings up one
  Postgres 16 primary and two streaming replicas over real physical
  replication, with a seeded test schema. `make up` gives you a working cluster
  and `make smoke` checks replication. Rationale in
  `docs/adr/0001-dev-cluster-replication.md`.
- Transparent proxy (Phase 2): `internal/proxy` accepts client connections,
  refuses SSL/GSS negotiation with `N`, and pipes bytes both ways, with a clean
  shutdown that doesn't leak. Rationale in
  `docs/adr/0002-transparent-proxy-ssl-refusal.md`.
- Protocol codec (Phase 3): `internal/protocol` decodes wire messages with
  `jackc/pgx/v5/pgproto3`, with round-trip tests and a fuzzed decoder that
  doesn't panic, and tracks each session's transaction status from
  ReadyForQuery. Rationale in `docs/adr/0003-message-aware-relay.md`.
- Connection pooling (Phase 4): a bounded, health-checked pool (`internal/pool`)
  with backpressure; SCRAM-SHA-256 auth on both sides (`internal/scram`,
  `internal/backend`); per-`(user, database)` pools; a JSON config
  (`internal/config`); and session or transaction pooling. In transaction mode,
  `pg_query`-based detection (`internal/detect`) pins any session that uses a
  feature transaction pooling would break. Rationale in ADRs 0004 and 0005.
- Query classification (Phase 5): `internal/classify` decides read vs. write
  from the `pg_query` parse tree and handles the cases that trip up naive
  routers. Rationale in `docs/adr/0006-query-classification.md`.
- Replica registry and health (Phase 6): `internal/registry` polls the primary
  and each replica for recovery state and replication lag (bytes and seconds),
  and trips a per-backend circuit breaker with exponential backoff. `SIGHUP`
  reloads the replica set. Rationale in
  `docs/adr/0007-replica-registry-and-health.md`.
- LSN fencing and read/write routing (Phase 7): when replicas are configured,
  pgpilot routes each query (writes to the primary, reads to an eligible
  replica) and enforces read-your-writes with a per-session **LSN fence**.
  After a write commits, the session's fence moves to the primary's current WAL
  position. A later read only goes to a replica that has replayed at or past
  the fence. Otherwise it falls back to the primary. Three modes set the
  trade-off: `strict` (fence exactly), `bounded` (allow up to N ms of
  staleness), and `relaxed` (lag-only). Explicit transactions are pinned to the
  primary. An integration test pauses replication with `pg_wal_replay_pause()`
  and shows that a write followed by a read never sees a stale value under
  strict mode. Rationale in `docs/adr/0008-lsn-fencing.md`.
- Routing policy engine (Phase 8): `internal/router` puts replica selection
  behind a `Policy` interface that picks among the replicas the fence already
  allows. Three policies ship: `round-robin`, `least-in-flight` (the default),
  and `scored`. Scored ranks replicas by estimated completion time, using an
  EWMA of each query shape's latency keyed by pg_query fingerprint, and steers
  expensive shapes away from busy replicas. `routing.policy` picks one. A
  deterministic discrete-event simulator compares the policies on a synthetic
  mixed workload with no database, and an integration test checks that reads
  spread across both replicas. Rationale in
  `docs/adr/0009-routing-policy-engine.md`.
- Observability (Phase 9): `internal/metrics` exposes Prometheus metrics:
  session counts, routing decisions by target and reason, fence fallbacks, a
  per-target query-latency histogram (p50/p95/p99), and scrape-time gauges for
  per-backend health, replication lag, and pool saturation, along with the Go
  runtime and process collectors. When `observability.metrics_addr` is set,
  pgpilot serves them at `/metrics` on a dedicated HTTP server. The
  `net/http/pprof` handlers sit behind an opt-in `pprof` flag. Every routing
  decision is logged at debug with its session id, and there's a Grafana
  dashboard checked in at `grafana/pgpilot-dashboard.json`. Rationale in
  `docs/adr/0010-observability.md`.
- Benchmark suite (Phase 11): a custom read-heavy load generator
  (`cmd/loadgen`, built on `internal/bench`) that reports throughput,
  p50/p95/p99, and the fence-fallback rate from pgpilot's metrics; a pgbouncer
  compose overlay; a driver (`bench/run.sh`, `make bench-suite`) that runs the
  matrix against a direct connection, pgbouncer, and pgpilot (strict and
  relaxed), plus a pgbench TPC-B baseline; and `cmd/benchreport`, which renders
  a results table and pure-Go SVG charts. Reference results from an Apple M3
  Pro are checked in under `bench/results/`. The README publishes them with the
  methodology and the cases where pgpilot loses. Rationale in
  `docs/adr/0011-benchmark-methodology.md`.
- Fault tolerance (Phase 10): when a backend can't be reached before any
  response has been streamed, a routed read now **fails over** to the next
  eligible replica and then the primary, instead of dropping the client. Each
  failover increments `pgpilot_read_failovers_total`. A test-only in-process
  fault injector (`internal/faultproxy`) blackholes, severs, and slows
  backends. The integration suite checks the invariants: no read dropped while
  a healthy backend exists, no read lost to a severed connection, no stale read
  in strict mode under fault, and no connection or goroutine leak. Rationale in
  `docs/adr/0012-fault-tolerance.md`.
- Docs and release (Phase 12): `docs/architecture.md` with a component map and
  Mermaid diagrams of the session lifecycle and per-query routing; an ADR index
  at `docs/adr/README.md`; a multi-stage `Dockerfile` (cgo, distroless nonroot,
  ~60 MB); Kubernetes manifests under `k8s/` (config as a Secret, a hardened
  Deployment, a Service, and a deployment guide); and a scripted demo at
  `docs/demo.sh`, ready to record with asciinema. This is the v0.1.0 release.

### Dependencies

- Added `github.com/prometheus/client_golang` v1.20.5 for the metrics endpoint.
  It's pinned to the newest release that keeps the module's `go 1.22` floor,
  since later versions raise it.
- The benchmark load generator uses `pgxpool` from the `github.com/jackc/pgx/v5`
  module we already require. That adds no new direct dependency and doesn't
  change the pinned pgx version. Its pooling primitive,
  `github.com/jackc/puddle/v2`, comes in indirectly.

- Added `github.com/jackc/pgx/v5` v5.7.1 (pinned to keep the module's `go 1.22`
  floor) for its `pgproto3` wire-protocol codec.
- Promoted `golang.org/x/crypto` to a direct dependency for `pbkdf2`, which the
  SCRAM implementation uses.
- Added `github.com/pganalyze/pg_query_go/v6` v6.2.2 for query feature detection
  and classification. It's v6 rather than the v5 BUILD.md names, because v5 no
  longer builds on recent macOS SDKs. pg_query is cgo, so the build now needs a
  C compiler. `google.golang.org/protobuf` is a direct dependency for the
  reflection-based parse-tree walk.

[Unreleased]: https://github.com/sachhg/pgpilot/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/sachhg/pgpilot/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sachhg/pgpilot/releases/tag/v0.1.0
