# Changelog

All notable changes to pgpilot are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- CI runs `make smoke` and `make itest` against the docker-compose cluster on
  every push and pull request, so the integration suite no longer only runs on
  a laptop.
- Release pipeline (Phase 19): pushing a `v*` tag builds cgo binaries natively
  for linux/amd64, linux/arm64, and darwin/arm64, packages them as
  `pgpilot_<version>_<os>_<arch>.tar.gz` with a `SHA256SUMS` file, and attaches
  them to a draft GitHub release. The same workflow builds the container image
  natively on amd64 and arm64 and pushes a multi-arch
  `ghcr.io/sachhg/pgpilot:<version>` (and `:latest`). Pull requests that touch
  the build run every job but publish nothing.
- `pgpilot -version` now prints the commit and Go version along with the
  version. `make build` stamps them in from `git describe`; a plain
  `go build` reports `dev`.
- Extended-protocol routing (Phase 14): batches that use the unnamed
  statement are routed instead of pinning the session to the primary. Each
  batch up to Sync is classified from its unnamed Parse messages and routed
  like a simple query: writes to the primary, reads to an eligible replica
  behind the fence, transactions held on one backend, read failover before any
  reply is relayed. Pipelined batches stay on one backend, and the session's
  unnamed statement is replayed on a backend that doesn't have it. That covers
  pgx in exec, describe-exec and cache-describe modes, node-postgres, and the
  first executions of a query in pgjdbc and psycopg 3. Named prepared
  statements still pin to the primary, which includes pgx's default
  cache-statement mode and pgjdbc and psycopg 3 once a query has run five
  times; routing those is Phase 15. Transaction pooling now multiplexes these
  batches too. Rationale in `docs/adr/0013-extended-protocol-routing.md`.
- A `flush` routing reason for extended-protocol batches that send Flush before
  Sync. They go to the primary.
- TLS between clients and pgpilot (Phase 17). A new `tls` config section takes
  `cert_file`, `key_file`, an optional `client_ca_file` for mutual TLS,
  `min_version` (`1.2` or `1.3`) and `mode`: `disable` (the old behavior),
  `allow` (TLS for clients that ask, cleartext for the rest) or `require`
  (cleartext clients get `FATAL 28000` before auth). Left out, the mode is
  `require` with a client CA, `allow` with any other TLS setting and
  `disable` with none; `allow` with a client CA is an error. SSLRequest gets
  `S` and a TLS handshake, and PostgreSQL 17's `sslnegotiation=direct` works
  too, with ALPN `postgresql`. GSSENCRequest still gets `N`. Bad cert files
  fail at startup, and `SIGHUP` reloads the cert, key and client CA without a
  restart. A reload that would change the TLS mode is turned down whole and
  asks for a restart. New metrics `pgpilot_client_tls_sessions_total{version}`
  and `pgpilot_client_tls_handshake_failures_total`. The SCRAM server now
  also accepts the gs2 header `y,,`, which libpq sends over TLS when the
  server only offers SCRAM-SHA-256, and still refuses an authzid. Rationale
  in `docs/adr/0015-client-tls.md`.
- `authentication_timeout` (default 60s, like Postgres) bounds the TLS
  handshake, the StartupMessage and SCRAM. A client that stalls is dropped.
  `SIGHUP` applies a new value to the next connection.
- TLS from pgpilot to the backends (Phase 18). A new `backend_tls` section
  covers the primary and every replica: `mode` works like libpq's `sslmode`
  (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`), plus
  `root_cert_file`, an optional client cert (`cert_file`, `key_file`),
  `min_version` and `server_name` to override SNI and the name `verify-full`
  checks. `prefer` and `require` encrypt but don't check the cert, so they
  don't stop a man in the middle; `verify-full` does. That makes RDS (which
  forces TLS from PostgreSQL 15) and other managed Postgres reachable. The
  answer to SSLRequest is read straight off the socket, and extra bytes after
  `S` drop the connection (CVE-2021-23222). Files are checked at startup, and
  `SIGHUP` swaps the settings, mode included. When they changed, connections
  dialed under the old ones are replaced as they come free and the health
  poller redials. `verify-ca` requires `root_cert_file`. Pooled connections,
  health and lag polls and failover redials all go through one dialer, and a
  test fails if anything dials Postgres around it. A backend that only offers
  `SCRAM-SHA-256-PLUS` gets a clear error. New metrics
  `pgpilot_backend_connections_total{backend,tls}` and
  `pgpilot_backend_tls_failures_total{backend}`. Rationale in
  `docs/adr/0016-backend-tls.md`.

- `backend_auth.allow_trust` (off by default) lets pgpilot into a backend
  that uses trust auth. Without it, a backend that asks for no password is
  refused when pgpilot has one for the user. Turning it off on reload retires
  connections that got in on trust.

- Named prepared statements are routed (Phase 15). pgpilot keeps each session's
  statement names and prepares statements on backend connections under its
  own names (`pgpilot_<n>`), shared between sessions that use the same SQL and
  parameter types, and prepares one again on a connection that doesn't have
  it. pgx's default cache-statement mode, and pgjdbc and psycopg 3 past
  `prepareThreshold`, now get read/write routing, fencing and transaction
  pooling instead of pinning to the primary. Statements are only shared when
  they were parsed with no transaction open, in a session that isn't pinned;
  anything parsed inside a transaction or a pinned session is private to that
  session, and so is everything in a transaction that ran `SET LOCAL` or
  `set_config`. Every client Parse is a real Parse, and the newest copy
  replaces the old one in the shared cache. A statement the server reports
  gone or stale (26000, 0A000) is dropped and parsed again, on every
  connection for 0A000. A replay of a
  statement the client saw described is checked first: if its result types
  changed, the client gets the 0A000 Postgres would send, and pgjdbc retries
  it on its own as it does against Postgres. `DEALLOCATE` and `DISCARD ALL`
  work over both protocols, and SQL can't name pgpilot's own `pgpilot_`
  statements. Errors about a statement use the client's name. Rationale in
  `docs/adr/0014-named-prepared-statements.md`.
- `pool.max_prepared_statements` (default 200) caps the statements pgpilot
  keeps on each backend connection, closing the least recently used. 0 turns
  named-statement routing off, and named statements pin the session like
  before.
- Cancel requests are forwarded (Phase 16). Ctrl-C in psql, pgx context
  cancellation and JDBC `Statement.cancel` and `setQueryTimeout` used to do
  nothing through pgpilot; now the query fails with `57014` as it would on
  Postgres. Each session gets a random pid (positive, unique among live
  sessions) and a crypto/rand secret in BackendKeyData, compared in constant
  time. A matching CancelRequest goes to the backend the session holds right
  then, through the backend dialer so it follows `backend_tls`: the session's
  own backend in session mode or once pinned, the one held for the current
  transaction or request in transaction and routing mode (it follows a read
  that fails over), and nothing between them. Releasing a connection waits
  for cancels still on their way to it, so a cancel never lands on the next
  client's query, and a connection whose cancel timed out is closed instead
  of pooled. That relies on the backend being Postgres itself, not a pooler
  in front of it. Each session forwards one cancel at a time, and none while
  its backend is idle, so a cancel flood can't make Postgres fork a process
  per cancel. Forwards time out after 5 seconds and at most 64 run at once.
  Nothing is ever sent back on a cancel connection. New metrics
  `pgpilot_cancel_requests_total`, `pgpilot_cancel_requests_forwarded_total`,
  `pgpilot_cancel_requests_dropped_total{reason}` (`unknown_key`,
  `not_held`, `idle`, `already_in_flight`, `overloaded`) and
  `pgpilot_cancel_forward_errors_total`. Rationale in
  `docs/adr/0017-cancel-requests.md`.
- Clients that ask for protocol 3.2 (libpq 18 with `max_protocol_version`
  set to `3.2` or `latest`) used to get `FATAL 08P01` and couldn't connect.
  pgpilot now answers NegotiateProtocolVersion with 3.0 and any `_pq_.`
  options as unrecognized, like Postgres, and the session goes on at 3.0.

### Changed

- A connection only counts as a session (in `pgpilot_sessions_opened_total`,
  `pgpilot_sessions_active` and the "session opened" log) once its first
  startup packet turns out not to be a CancelRequest. Cancel connections, and
  connections that drop before a startup packet (a failed TLS handshake, a
  TCP health check), aren't sessions. The latter are logged as "connection
  closed before startup".

- pgpilot now sends SSLRequest to every backend by default (`backend_tls`
  `prefer`), so backends that offer TLS get it without a config change.
  Backends with `ssl=off` answer `N` and keep working in cleartext. Set
  `backend_tls.mode` to `disable` for the old behavior.
- The dev cluster serves TLS: the primary makes a throwaway test CA and server
  cert on first start, and a `pgpilot_tls` role can only connect over TLS. The
  integration suite dials the cluster with `verify-full`. Recreate an existing
  cluster with `make down && make up`.
- `k8s/deployment.yaml` mounts an optional `pgpilot-backend-ca` ConfigMap at
  `/etc/pgpilot-backend-ca` for the database's CA bundle.
- Backends that let pgpilot in with `trust` auth (no password exchange) are
  now refused unless `backend_auth.allow_trust` is `true`. If your
  `pg_hba.conf` uses trust for the users pgpilot connects as, set it when you
  upgrade or pgpilot can't reach the backend.
- Transaction mode no longer runs `DISCARD ALL` between transactions. It runs
  everything `DISCARD ALL` does, but deallocates only the statements that
  aren't pgpilot's shared ones (including any SQL `PREPARE`, even one hidden
  in a DO block), so the shared ones can be reused. If a DO block planted
  SQL under one of pgpilot's names, the connection's cache is cleared too.
  The reset is schema-qualified, and on a server without PL/pgSQL it falls
  back to `DISCARD ALL`. With `pool.max_prepared_statements` at 0 it still
  runs `DISCARD ALL`.
- The pool's ping on a reused connection is now a count of statements made
  with SQL `PREPARE` instead of `;`, still one round trip. A connection that
  has any (only something hidden from pgpilot, like a DO block or a trigger,
  leaves one) is discarded instead of handed to the next session.
- A pinned session's relay now rewrites statement names too, so statements a
  session prepared before it pinned keep working.
- The Dockerfile takes `VERSION`, `COMMIT`, and `GO_VERSION` build args, builds
  with Go 1.27 (was 1.22), and sets OCI labels so the GHCR package links back
  to the repo.
- `k8s/deployment.yaml` pulls `ghcr.io/sachhg/pgpilot:0.2.0` instead of a
  locally built `pgpilot:0.1.0`.
- `k8s/deployment.yaml` mounts an optional `pgpilot-tls` Secret at
  `/etc/pgpilot-tls` for the client TLS cert.

### Fixed

- pgpilot only accepts AuthenticationOk from a backend once SCRAM has finished
  and the server's signature checks out. Before, a backend (or anything in
  the path) could skip the end of the exchange and pgpilot carried on.
- A pool connection that's discarded while others wait now wakes a waiter to
  open a new one, instead of leaving it to time out.

- A client that connected and then went quiet before authenticating no longer
  holds up shutdown.
- A second SSLRequest or GSSENCRequest on one connection now gets the
  `0A000` error Postgres sends, instead of another `N`.
- COPY FROM STDIN no longer hangs a session in routing or transaction pooling
  mode. The session pins to its backend once the backend asks for COPY data.
- Session-state detection runs on reads as well as writes, and now also
  catches set_config without a literal true for is_local, session advisory
  locks, CREATE TEMP TABLE ... AS, SELECT ... INTO TEMP and WITH HOLD cursors.
  Such a statement runs on the primary and pins the session, so a setting like
  `app.tenant` can't reach another client through a pooled connection.
- If reading the primary's WAL position fails after a write, the connection is
  discarded instead of going back to the pool mid-reply, and strict reads go
  to the primary until the position can be read again.
- Replica healthchecks now pass only once the standby is streaming from the
  primary, so `make up` hands back a cluster that's actually replicating.
- The primary container maps `host.docker.internal` to the host gateway. The
  integration tests rely on it, and plain Docker on Linux doesn't define it.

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

[Unreleased]: https://github.com/sachhg/pgpilot/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/sachhg/pgpilot/releases/tag/v0.1.0
