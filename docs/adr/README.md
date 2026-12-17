# Architecture Decision Records

Each ADR covers one decision that had real alternatives: the context, what we
picked, and what we rejected and why. The code shows what pgpilot does. These
explain *why* it ended up that way.

| # | Decision | Phase |
| --: | --- | --: |
| [0001](0001-dev-cluster-replication.md) | Local dev cluster: a primary and two streaming replicas | 1 |
| [0002](0002-transparent-proxy-ssl-refusal.md) | A transparent proxy that refuses TLS/GSS with `N` | 2 |
| [0003](0003-message-aware-relay.md) | A message-aware relay over `pgproto3` | 3 |
| [0004](0004-auth-termination-and-pooling.md) | Terminate auth at the proxy; pool per `(user, database)` | 4 |
| [0005](0005-transaction-pooling-and-feature-detection.md) | Transaction pooling with pg_query feature detection | 4 |
| [0006](0006-query-classification.md) | Read/write classification from the parse tree | 5 |
| [0007](0007-replica-registry-and-health.md) | Replica registry, health polling, circuit breakers | 6 |
| [0008](0008-lsn-fencing.md) | LSN fencing for read-your-writes routing | 7 |
| [0009](0009-routing-policy-engine.md) | Routing policy engine (round-robin, least-in-flight, scored) | 8 |
| [0010](0010-observability.md) | Observability: metrics, logging, profiling | 9 |
| [0011](0011-benchmark-methodology.md) | Benchmark methodology | 11 |
| [0012](0012-fault-tolerance.md) | Fault tolerance: read failover and fault injection | 10 |
| [0013](0013-extended-protocol-routing.md) | Route unnamed extended-protocol batches | 14 |
| [0014](0014-named-prepared-statements.md) | Route named prepared statements | 15 |
| [0015](0015-client-tls.md) | TLS between clients and pgpilot | 17 |
| [0016](0016-backend-tls.md) | TLS from pgpilot to the backends | 18 |
| [0017](0017-cancel-requests.md) | Forward cancel requests to the backend | 16 |

## Format

Each record has **Context** (what forced the decision), **Decision** (what we
chose, written in the present tense) and **Consequences** (what follows from it,
including the alternatives we turned down). New decisions take the next number.
Old ones never get rewritten. If a decision is superseded, mark it that way and
write a new ADR to replace it.
