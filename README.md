# pgpilot

> A transparent, LSN-fencing PostgreSQL connection router.

[![CI](https://github.com/sachhg/pgpilot/actions/workflows/ci.yml/badge.svg)](https://github.com/sachhg/pgpilot/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## The problem

Read replicas scale reads, but they lag. The moment you route a read to a
replica you risk a *read-your-writes* violation: a user updates their profile,
the next page load lands on a replica that has not yet replayed that write, and
they see stale data. The usual mitigation ("only send reads to a replica when
its lag is low") is probabilistic. It reduces the odds of a stale read; it does
not eliminate them.

## What pgpilot is

pgpilot is a proxy that speaks the PostgreSQL wire protocol, sits between
clients and a primary/replica cluster, and routes each query to the best
backend. Its distinguishing feature is **LSN fencing**: after a write commits,
pgpilot records the primary's WAL position (LSN) as that session's fence, and a
subsequent read is only sent to a replica that has *provably replayed at or past
that LSN*. Otherwise the read falls back to the primary. This delivers
read-your-writes consistency by construction rather than by hoping replication
lag stays low.

### Consistency modes

- **strict**: always fence; a read never observes a value older than this
  session's most recent write.
- **bounded**: allow staleness up to N milliseconds.
- **relaxed**: lag-only routing, no fencing.

## Non-goals

Sharding, query rewriting, multi-master, and a GUI are explicitly out of scope.
The goal is to do one thing (correct, observable read/write routing) well.

## Status

Early development, built in phases (see the roadmap). Not production-ready yet.

pgpilot now **routes**. It authenticates each client with SCRAM-SHA-256, pools
connections, and classifies each query. Writes go to the primary and reads go to
a replica, with a per-session LSN fence enforcing read-your-writes. Reads are
balanced across eligible replicas by a selectable routing policy (round-robin,
least-in-flight, or latency-scored). When a backend is down, pgpilot **fails the
read over** to a healthy one instead of dropping the client.

It exposes Prometheus metrics, per-session structured logs, and an optional
pprof endpoint. There's also a reproducible [benchmark suite](#benchmarks)
comparing it to a direct connection and to pgbouncer.

## Roadmap

| Phase | Focus                                                        | Status |
| ----: | ------------------------------------------------------------ | ------ |
|     0 | Repo hygiene, CI, licensing                                  | done   |
|     1 | Dev cluster: primary + 2 streaming replicas (docker-compose) | done   |
|     2 | Transparent proxy (byte-level passthrough)                   | done   |
|     3 | Protocol codec (typed frontend/backend messages)            | done   |
|     4 | Connection pooling (session + transaction)                  | done   |
|     5 | Query classification (read vs. write via pg_query)          | done   |
|     6 | Replica registry, health polling, circuit breakers          | done   |
|     7 | LSN fencing                                                  | done   |
|     8 | Routing policy engine                                        | done   |
|     9 | Observability (Prometheus, structured logs, pprof)          | done   |
|    10 | Fault-injection harness                                      | done   |
|    11 | Benchmarks vs. direct connection and pgbouncer              | done   |
|    12 | Docs and the v0.1.0 release                                 | done   |

## Documentation

- [Architecture](docs/architecture.md): component map and the request lifecycle,
  with diagrams.
- [Decision records](docs/adr/): every design decision and the alternatives
  rejected, indexed in [`docs/adr/README.md`](docs/adr/README.md).
- [Deploying on Kubernetes](k8s/README.md): manifests and a `Dockerfile`.
- [Guided demo](docs/demo.sh): a scripted, asciinema-ready walkthrough.

## Technology

- Go 1.22+, standard library first
- [`jackc/pgx/v5/pgproto3`](https://github.com/jackc/pgx): wire protocol codec
- [`pganalyze/pg_query_go`](https://github.com/pganalyze/pg_query_go): the real
  Postgres parser, for query classification and feature detection. Uses v6
  rather than v5, which no longer builds on recent macOS SDKs; this makes the
  build require a C compiler (cgo).
- [`prometheus/client_golang`](https://github.com/prometheus/client_golang):
  metrics. Pinned to v1.20.5, the newest release that keeps the module's
  `go 1.22` floor.

## Install

Grab an archive for your platform (linux amd64/arm64, macOS arm64) from the
[releases page](https://github.com/sachhg/pgpilot/releases), check it against
`SHA256SUMS`, and unpack it:

```sh
sha256sum --check --ignore-missing SHA256SUMS   # macOS: shasum -a 256 -c --ignore-missing SHA256SUMS
tar -xzf pgpilot_0.2.0_linux_amd64.tar.gz
./pgpilot -version
```

Or run the container image (amd64 and arm64), mounting your config:

```sh
docker run --rm -p 6432:6432 -v "$PWD/pgpilot.json:/etc/pgpilot/pgpilot.json:ro" \
  ghcr.io/sachhg/pgpilot
```

The config's `listen` address needs to be `0.0.0.0:6432` inside a container.
To build from source instead, see below (needs Go and a C compiler).

## Quick start

```sh
make build   # compile the binary into bin/
make test    # run tests with the race detector
make lint    # run golangci-lint
make up      # bring up the local primary + replica cluster
make smoke   # assert the cluster replicates (run after `make up`)
make itest   # package integration tests, then psql through pgpilot vs. direct, fencing, TLS
make down    # tear the cluster down
```

## Development cluster

`make up` brings up a real replication topology with docker-compose: one
Postgres 16 primary and two streaming replicas (host ports 55432–55434). The
primary uses physical streaming replication with a dedicated slot per standby;
each replica bootstraps with `pg_basebackup`. Design in
[`docs/adr/0001-dev-cluster-replication.md`](docs/adr/0001-dev-cluster-replication.md).

Every node serves TLS with a cert from a throwaway test CA the primary makes
on first start ([`docker/certs/gen-certs.sh`](docker/certs/gen-certs.sh)).
Nothing secret is checked in. To try `verify-full` against the cluster, copy
the CA out with `docker compose exec primary cat /certs/ca.crt > ca.crt`. The
`pgpilot_tls` role (password `pgpilot_tls`) can only connect over TLS, which
the integration tests use to prove pgpilot's backend connections are
encrypted. A cluster made before this needs `make down && make up`.

## Running the proxy

pgpilot reads a JSON config file (see [`pgpilot.example.json`](pgpilot.example.json)):

```json
{
  "listen": "127.0.0.1:6432",
  "primary": "127.0.0.1:55432",
  "replicas": ["127.0.0.1:55433", "127.0.0.1:55434"],
  "users": [{"name": "pgpilot", "password": "pgpilot"}],
  "pool": {"mode": "session", "max_size": 10, "acquire_timeout": "5s", "idle_timeout": "5m"},
  "health": {"interval": "1s", "failure_threshold": 3, "base_backoff": "1s", "max_backoff": "30s"},
  "fencing": {"mode": "strict", "bounded_ms": 100},
  "routing": {"policy": "least-in-flight"},
  "observability": {"metrics_addr": "127.0.0.1:9090", "pprof": true}
}
```

```sh
make up
make build && ./bin/pgpilot -config pgpilot.example.json -log-level debug
psql "host=localhost port=6432 dbname=pgpilot user=pgpilot sslmode=prefer"
```

pgpilot verifies the client with SCRAM-SHA-256, then pools SCRAM-authenticated
connections to the backends, keyed by `(user, database)`. See
[`docs/adr/0004-auth-termination-and-pooling.md`](docs/adr/0004-auth-termination-and-pooling.md).

### TLS

pgpilot can run TLS with clients. Give it a certificate and key in a `tls`
section:

```json
"tls": {
  "mode": "require",
  "cert_file": "/etc/pgpilot/tls/server.crt",
  "key_file": "/etc/pgpilot/tls/server.key",
  "client_ca_file": "/etc/pgpilot/tls/client-ca.crt",
  "min_version": "1.2"
}
```

- `mode` is `disable` (every SSLRequest gets `N`, like before), `allow` (TLS
  for clients that ask, cleartext for the rest) or `require` (a cleartext
  client gets `FATAL 28000` before auth). Left out, it's `require` with a
  `client_ca_file`, `allow` with any other TLS setting, and `disable` with
  none. A TLS setting without `cert_file` is an error, not a quiet `disable`.
- `client_ca_file` is optional. When set, every client has to present a cert
  signed by one of those CAs (mutual TLS), and session resumption is off so
  each connection's cert gets checked. SCRAM still runs on top. It needs
  `require`, since `allow` would let cleartext clients skip it, so `allow`
  with a client CA is a config error.
- `min_version` is `1.2` (default) or `1.3`.
- The cert, key and CA are loaded at startup, so a missing file or a key that
  doesn't match the cert stops pgpilot from starting. `SIGHUP` reloads them,
  so a rotated cert applies to the next connection without a restart. Changing
  the TLS mode (including adding `client_ca_file` without a `mode`, which
  makes it `require`) needs a restart: a reload that would change it is
  turned down whole, replicas included, with an error in the log.
- `authentication_timeout` (top level, default `"60s"` like Postgres) is how
  long a client gets for the TLS handshake, the StartupMessage and SCRAM. A
  client that stalls past it is dropped. `SIGHUP` applies a new value to the
  next connection.

On the client side, the usual libpq `sslmode` values work:

- `prefer` (libpq's default) and `require` encrypt but don't check the cert.
- `verify-ca` checks the cert against `sslrootcert`.
- `verify-full` also checks that the cert names the host you connect to, so
  put that name (DNS name or IP) in the cert's subject alternative names.
- `disable` only works against `allow` or `disable`.

```sh
psql "host=pgpilot.internal port=6432 dbname=pgpilot user=pgpilot sslmode=verify-full sslrootcert=ca.crt"
```

PostgreSQL 17's `sslnegotiation=direct` works too, as long as the client
sends the `postgresql` ALPN protocol (libpq 17 does). A client that asks for
protocol 3.2 (libpq 18 with `max_protocol_version`) is told 3.0 with
NegotiateProtocolVersion, as Postgres does, and carries on. GSS encryption isn't
supported: GSSENCRequest gets `N`, and libpq falls back to TLS or cleartext on
its own. Cancel requests are accepted in cleartext even under `require`,
because pgx and libpq before 17 send them that way, so the cancel key is what
guards them (see [Cancel requests](#cancel-requests)). Design in
[`docs/adr/0015-client-tls.md`](docs/adr/0015-client-tls.md).

### TLS to the backends

pgpilot talks TLS to the primary and replicas too, set by a `backend_tls`
section that covers all of them:

```json
"backend_tls": {
  "mode": "verify-full",
  "root_cert_file": "/etc/pgpilot/backend-ca.pem",
  "cert_file": "",
  "key_file": "",
  "min_version": "1.2",
  "server_name": ""
}
```

- `mode` works like libpq's `sslmode`, with pgpilot as the client:
  - `disable` never asks for TLS.
  - `prefer` (the default, as in libpq) asks for TLS and carries on in
    cleartext if the server says no.
  - `require` insists on TLS.
  - `verify-ca` also checks the cert chains to `root_cert_file`.
  - `verify-full` also checks the cert names the host pgpilot dialed.

  **`prefer` and `require` don't stop a man in the middle.** They encrypt,
  but they don't check who's on the other end, so anyone on the path can
  present their own cert, and under `prefer` they can just refuse TLS. Use
  `verify-full` for anything that leaves a network you trust.
- `root_cert_file` is the CA bundle. `verify-ca` requires it: it checks no
  host name, so against the system pool any publicly trusted cert for any
  domain would pass (PostgreSQL 16 has the same rule for
  `sslrootcert=system`). `verify-full` uses the system pool without it, which
  won't have private CAs or RDS's. Setting it with `prefer` or `require` is an
  error, since they'd ignore it.
- `cert_file` and `key_file` are an optional client cert, for `cert` auth or
  `clientcert=verify-ca` in `pg_hba.conf`. SCRAM still runs on top.
- `min_version` is `1.2` (default) or `1.3`.
- `server_name` overrides the name sent in SNI and the name `verify-full`
  checks, which helps when you dial backends by IP. It applies to every
  backend, so it only fits when one cert covers them all. Left empty, each
  backend is checked against the host in its address.

The files are loaded at startup, so a missing file or a key that doesn't match
its cert stops pgpilot from starting. `SIGHUP` reloads all of it, `mode`
included. When `backend_tls` changed (a rewritten CA file counts), connections
dialed under the old settings are replaced as they come free: idle ones right
away, ones in use when the session hands them back (at the end of the
transaction in transaction pooling, at the end of the session in session
pooling or when the session is pinned). The health poller dials again before
its next poll. Restart if every connection has to move over at once.

pgpilot also makes the backend prove it knows the password: it only accepts
AuthenticationOk once the server's SCRAM signature checks out. A backend that
lets pgpilot in without asking for a password (trust auth) is refused, since
that's what an impostor in the path would do. If your backends really use
trust, set `"backend_auth": {"allow_trust": true}`. Turning it back off on
reload retires the trust connections the same way a `backend_tls` change does.

Upgrading: if `pg_hba.conf` uses trust for the users pgpilot connects as, set
`backend_auth.allow_trust` before you upgrade, or pgpilot will refuse those
backends.

pgpilot reads the server's one-byte answer to SSLRequest straight off the
socket and drops the connection if anything else arrived with it, the fix
libpq made for CVE-2021-23222. Pooled connections, health and lag polls and
failover redials all go through the same dialer, and a test fails if new code
dials Postgres any other way. SCRAM channel binding (`SCRAM-SHA-256-PLUS`) to
the backends isn't supported yet; a backend that only offers it gets a clear
error. Design in [`docs/adr/0016-backend-tls.md`](docs/adr/0016-backend-tls.md).

#### Amazon RDS

RDS for PostgreSQL 15 and later sets `rds.force_ssl=1`, so pgpilot needs TLS
to connect at all. The default `prefer` gets you encryption, but check the
cert too: download the RDS CA bundle and use `verify-full` with the instance
endpoint as the backend address.

```sh
curl -o /etc/pgpilot/rds-global-bundle.pem https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem
```

```json
"primary": "mydb.abc123xyz.us-east-1.rds.amazonaws.com:5432",
"backend_tls": {
  "mode": "verify-full",
  "root_cert_file": "/etc/pgpilot/rds-global-bundle.pem"
}
```

Read replicas have their own endpoints, and the bundle covers them too. The
RDS CAs aren't in the system pool, so `verify-full` without `root_cert_file`
fails with "unknown authority".

### Routing and LSN fencing

When `replicas` are configured, pgpilot **routes** each query: it classifies it
with `pg_query`, sends writes to the primary and reads to a replica, and pins an
explicit transaction to one backend. It enforces **read-your-writes** with a
per-session LSN fence: after a write commits on the primary, the session's fence
advances to the primary's WAL position, and a subsequent read only goes to a
replica that has replayed at or past that fence (else it falls back to the
primary). `fencing.mode` selects the trade-off:

- **`strict`** (default): a replica serves a read only once it has replayed the
  fence.
- **`bounded`**: a replica within `bounded_ms` of lag may serve the read.
- **`relaxed`**: any healthy replica may (lag-only routing).

`make itest` includes an acceptance test that pauses replication with
`pg_wal_replay_pause()` and asserts a write followed by a read never observes a
stale value under strict mode. Design in
[`docs/adr/0008-lsn-fencing.md`](docs/adr/0008-lsn-fencing.md).

The extended query protocol is routed too, for batches that use the unnamed
statement. Everything up to each Sync is routed as one batch under the same
rules, and batches a client pipelines stay on one backend so replies come back
in order. That covers pgx in exec, describe-exec and cache-describe modes,
node-postgres, and the first executions of a query in pgjdbc and psycopg 3. A
batch that sends Flush before Sync goes to the primary, because the rest of it
isn't visible yet. A statement that leaves session state behind (a SET or
set_config, a temp table, a session advisory lock, LISTEN, a WITH HOLD cursor)
pins the session to the primary even when it only reads. Design in
[`docs/adr/0013-extended-protocol-routing.md`](docs/adr/0013-extended-protocol-routing.md).

Named prepared statements route the same way. That's pgx's default
cache-statement mode, and pgjdbc and psycopg 3 once a query has run five times.
pgpilot prepares each statement on a backend connection under a name of its own
(`pgpilot_<n>`), shares it between sessions that use the same SQL, and prepares
it again on whatever connection a request lands on if that one doesn't have it
yet. `pool.max_prepared_statements` (default 200) caps how many it keeps on
each connection, dropping the least recently used. Set it to 0 to make named
statements pin the session to the primary instead. Design in
[`docs/adr/0014-named-prepared-statements.md`](docs/adr/0014-named-prepared-statements.md).

### Routing policies

Fencing decides which replicas *may* serve a read; `routing.policy` decides which
one *does* when more than one qualifies:

- **`round-robin`**: even rotation across eligible replicas.
- **`least-in-flight`** (default): the eligible replica with the fewest reads
  outstanding, so a slow or overloaded replica sheds load until it drains.
- **`scored`**: ranks replicas by estimated completion time,
  `(inFlight + 1) * ewmaLatency(addr, shape) + lagPenalty * lag`, learning each
  query shape's cost per replica (keyed by pg_query fingerprint) so it steers
  expensive shapes away from busy replicas. It costs one fingerprint parse per
  read, which is why it is opt-in.

`go test -run WorkloadComparison -v ./internal/router` runs a deterministic
simulation comparing the policies on a synthetic mixed workload with no database.
Design in
[`docs/adr/0009-routing-policy-engine.md`](docs/adr/0009-routing-policy-engine.md).

### Observability

Set `observability.metrics_addr` to serve Prometheus metrics at `/metrics` (and,
with `"pprof": true`, the `net/http/pprof` handlers) on a dedicated HTTP server.
The exported metrics cover:

- client sessions (opened, closed, active), TLS sessions by version and failed
  TLS handshakes, and pool saturation (idle/in-use connections and waiters per
  backend);
- backend connections opened, by backend and TLS version (`none` for
  cleartext), and backend TLS failures;
- routing decisions by `target` and `reason`, fence fallbacks, and read
  failovers;
- cancel requests received, forwarded, dropped (by reason) and failed;
- query latency as a histogram per target (so p50/p95/p99 come from
  `histogram_quantile`);
- per-backend health and replication lag (bytes and seconds);
- the Go runtime and process (goroutines, memory, CPU, open FDs).

Every routing decision is also logged at debug with its session id. A ready-made
Grafana overview is checked in at
[`grafana/pgpilot-dashboard.json`](grafana/pgpilot-dashboard.json). Design in
[`docs/adr/0010-observability.md`](docs/adr/0010-observability.md).

### Resilience

When a routed read cannot reach its chosen replica (the backend is down, or a
pooled connection was severed), pgpilot **fails the read over** to the next
eligible replica and finally to the primary, rather than dropping the client. The
retry is invisible because it happens before any response byte is streamed;
writes and in-transaction statements have no healthy alternative and are not
retried, and a fault that strikes mid-response drops, as it must. Every failover
increments `pgpilot_read_failovers_total`.

A test-only in-process fault injector (`internal/faultproxy`) blackholes, severs,
or slows a backend, and the integration suite asserts the invariants: no read
dropped while a healthy backend exists, no read lost to a severed connection, no
stale read in strict mode under fault, and no connection or goroutine leak.
Design in
[`docs/adr/0012-fault-tolerance.md`](docs/adr/0012-fault-tolerance.md).

### Health and replication lag

A background poller (`internal/registry`) tracks each backend's role and
replication lag (bytes and seconds) and trips a per-backend circuit breaker with
exponential backoff when a backend stops responding. `SIGHUP` reloads the replica
set (and the TLS settings on both sides) without a restart. See
[`docs/adr/0007-replica-registry-and-health.md`](docs/adr/0007-replica-registry-and-health.md).

### Pool modes

`pool.mode` is `session` (a client holds one backend for its session) or
`transaction` (a backend returns to the pool between transactions), with
`pg_query`-based pinning of sessions that use a feature transaction pooling would
break. Named prepared statements work in transaction mode without pinning, and
stay on a backend between transactions unless `pool.max_prepared_statements` is
0. See
[`docs/adr/0005-transaction-pooling-and-feature-detection.md`](docs/adr/0005-transaction-pooling-and-feature-detection.md).

### Cancel requests

Ctrl-C in psql, pgx context cancellation and JDBC's `Statement.cancel` and
`setQueryTimeout` all work through pgpilot. Each session gets its own random
pid and secret in BackendKeyData, and a CancelRequest carrying them is sent on
to the backend running the session's query, over TLS when `backend_tls` says
so. The query fails with `57014` like it would on Postgres. pgx only sends a
CancelRequest when you set `CancelRequestContextWatcherHandler`; by default it
closes the connection instead.

Which backend gets the cancel depends on the mode. In session mode, and once a
session is pinned, it's the session's own backend. In transaction mode it's
the backend held for the current transaction or request, and between those a
cancel does nothing, the same as a cancel to an idle Postgres. In routing mode
it's whichever primary or replica is running the request, and it follows a
read that fails over.

A cancel never reaches a connection after it has gone back to the pool:
releasing a connection waits for any cancel still on its way to it. That
relies on the backend being Postgres itself, which only closes the cancel
connection once it has signalled the query; a pooler or cloud proxy between
pgpilot and Postgres may not. A cancel sent before pgpilot has handed a
request to a backend (while it waits for a pooled connection, say) is
dropped, so a server-side `statement_timeout` is still worth setting.

Each session forwards one cancel at a time, and none while its backend is
idle, so a client looping on cancels can't make Postgres fork a process for
each one. pgpilot answers nothing on a cancel connection, hit or miss, like
Postgres, and doesn't count it as a session. Design in
[`docs/adr/0017-cancel-requests.md`](docs/adr/0017-cancel-requests.md).

## Benchmarks

A reproducible suite compares pgpilot against a **direct** connection to the
primary and against **pgbouncer** (transaction pooling), using a custom
read-heavy load generator (`cmd/loadgen`) for throughput and true percentiles
plus standard **pgbench** (TPC-B) as a baseline. Bring up the stack and run it:

```sh
make up          # the cluster
make bench-up    # pgbouncer on :6433
make bench-suite # runs the matrix, writes bench/results/
```

Methodology and the rationale are in
[`docs/adr/0011-benchmark-methodology.md`](docs/adr/0011-benchmark-methodology.md);
raw results and charts land in [`bench/results/`](bench/results/).

### Read the caveat first

These are **single-machine** numbers: the primary and both replicas share the
same CPU, so they **cannot** show the horizontal read-scaling win that separate
replica hardware would give. They isolate two things instead: the cost of the
proxy hop and routing, and how the read-your-writes fence behaves under writes.
This is where pgpilot *loses*, published plainly.

### Results

Reference run on an Apple M3 Pro (11 cores, 18 GB), Postgres 16 and
edoburu/pgbouncer 1.24.1 in Docker, 16 connections, 20 s per cell.

**Read-only** (point SELECTs; pgpilot routes every read to a replica):

| target | tps | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| direct | 26,263 | 582µs | 867µs | 1.30ms |
| pgbouncer | 22,874 | 681µs | 955µs | 1.19ms |
| pgpilot (strict) | 11,462 | 1.34ms | 1.92ms | 2.60ms |
| pgpilot (relaxed) | 11,433 | 1.33ms | 1.99ms | 2.69ms |

**Read-heavy mixed** (20% point UPDATEs). The fence-fallback column is the share
of reads pgpilot sent to the primary for read-your-writes:

| target | tps | p50 | p95 | p99 | fence-fallback |
| --- | ---: | ---: | ---: | ---: | ---: |
| direct | 19,566 | 603µs | 2.09ms | 2.93ms | n/a |
| pgbouncer | 16,160 | 792µs | 2.03ms | 2.63ms | n/a |
| pgpilot (strict) | 8,879 | 1.53ms | 3.40ms | 4.74ms | **99.8%** |
| pgpilot (relaxed) | 8,850 | 1.54ms | 3.43ms | 4.62ms | n/a |

**pgbench** (TPC-B, write-heavy, WAL/fsync-bound, so pooling matters little):

| target | tps | latency avg |
| --- | ---: | ---: |
| direct | 1,793 | 8.92ms |
| pgbouncer | 1,543 | 10.37ms |
| pgpilot (strict) | 1,253 | 12.76ms |

![read-only throughput](bench/results/throughput-readonly.svg)

![read-only latency](bench/results/latency-readonly.svg)

### What the numbers say

- **pgpilot costs throughput.** On this hardware it serves reads at roughly half
  a direct connection and below pgbouncer: every query is parsed and classified,
  reads take an extra network hop, and each write costs a `pg_current_wal_lsn()`
  round-trip to advance the fence. That is the price of routing and
  read-your-writes, and here (with no separate replica hardware to offload onto)
  there is no throughput upside to offset it.
- **Strict fencing is visible.** Under 20% writes, ~99.8% of reads fall back to
  the primary: read-your-writes, working as designed, keeps a session from
  reading behind its own write. `relaxed` keeps those reads on the replicas, at
  the cost of possible staleness; the same throughput here only because pgpilot
  is proxy-bound, not backend-bound, at this concurrency.
- **Against pgbouncer**, the honest comparison, pgpilot is slower by the work it
  does that pgbouncer does not: classify every statement, route it, and fence.
  pgpilot's bet is that read scaling and read-your-writes are worth that overhead
  on real replica hardware, which this single-box benchmark deliberately does
  not measure.

## License

[MIT](LICENSE)
