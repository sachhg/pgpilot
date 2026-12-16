# 6. Query classification for read/write routing

Date: 2026-07-23

## Status

Accepted.

## Context

To send a read to a replica and a write to the primary, pgpilot has to decide
which one each query is. It has to get right the cases that trip up naive
routers: `SELECT ... FOR UPDATE`, a `SELECT` that writes through a CTE, a
`SELECT` that calls a volatile function, `EXPLAIN ANALYZE`, a multi-statement
simple query, and an explicit transaction block. This phase builds the
classifier. The router that uses it comes later.

## Decision

**Classify from the parse tree with `pg_query`, never string matching.**
BUILD.md forbids regex or prefix classification, and with good reason. A
`SELECT` can hide a write, and an `INSERT` can show up inside a read-shaped
CTE. `internal/classify` parses each statement with the real PostgreSQL grammar
and inspects the tree.

**A routing class, not a fact about data modification, and conservative by
default.** `Class` is `Read` (can go to a replica) or `Write` (has to go to the
primary). If the classifier can't prove something is a safe read, such as an
unparseable string or an unfamiliar statement type, it's a `Write`. A write
never goes to a replica. A multi-statement query is a `Write` if any of its
statements is.

**The tricky cases:**

- **Row locks.** A `SELECT` with a `FOR UPDATE`/`FOR SHARE`/`FOR NO KEY UPDATE`
  locking clause is a `Write`, because locks have to be taken on the primary.
- **Data-modifying CTEs.** A generic depth-first walk of the parse tree (via
  protobuf reflection) finds any `INSERT`/`UPDATE`/`DELETE`/`MERGE` node no
  matter where it hides, so `WITH x AS (INSERT ...) SELECT ...` is a `Write`.
- **Volatile functions.** The same walk finds function calls and matches them
  against a curated set (`nextval`, `setval`, `random`, …). Real volatility
  lives in the catalog (`pg_proc.provolatile`). A curated list skips the
  catalog lookup and still covers the functions that matter, especially the
  sequence functions that have to run on the primary. `SELECT nextval('s')` is
  a `Write`.
- **EXPLAIN.** Plain `EXPLAIN` only plans, so it's a `Read`. `EXPLAIN ANALYZE`
  actually runs its statement, so it takes that statement's class.
- **Explicit transactions.** `BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT` classify
  as `Write`, which sends an explicit transaction to the primary. Together with
  the transaction-status tracking from Phase 3, that keeps the whole
  transaction pinned to one backend until it ends.

## Consequences

- The classifier is a pure library with table-driven tests for every case
  above. It's ready for the routing engine (Phase 8) but isn't wired into the
  live path yet, because there's nothing to route to until the replica registry
  (Phase 6) exists.
- Volatility detection is a curated heuristic, not a catalog lookup. A volatile
  user-defined function that isn't on the list would get misrouted to a
  replica. We could add a catalog-backed check later.
- Explicit transactions always go to the primary, even read-only ones. Routing a
  `BEGIN READ ONLY` transaction to a replica is a future optimization.
