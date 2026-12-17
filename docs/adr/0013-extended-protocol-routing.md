# 13. Route extended-protocol batches

Date: 2026-12-16

## Status

Accepted. Replaces the "pin the extended query protocol" parts of ADRs 0005
and 0008. The named-statement fallback is superseded by
[ADR 0014](0014-named-prepared-statements.md): named statements are routed now,
and only pin when `pool.max_prepared_statements` is 0.

## Context

Until now the first Parse, Bind, Describe or Execute pinned a session to the
primary for the rest of its life, in routing mode and in transaction pooling
alike. That was the simple way to avoid tracking the extended protocol's state.
The trouble is that real drivers (pgx, JDBC, psycopg 3, node-postgres) send
every parameterized query that way. So for most apps pgpilot routed nothing,
and the benchmark harness had to force pgx onto the simple protocol to measure
routing at all.

The extended protocol splits a query across several messages and only promises
a reply boundary at Sync. Parse can name a statement that outlives the
transaction, Bind can name a portal, Flush asks for output before Sync, and a
client can pipeline several Syncs without waiting for replies. A backend is
shared between clients between transactions, so anything left on a connection
either has to stay with the session or be recreated.

## Decision

**Route a batch, not a message.** In routing mode the proxy reads client
messages up to and including Sync and routes them as one unit, under exactly the
rules a simple query gets: writes to the primary, reads to an eligible replica
picked by the policy behind the fence, an explicit transaction held on one
backend until ReadyForQuery says idle, the fence advanced after a write commits,
and read failover as long as nothing has been relayed yet. Each unnamed Parse is
classified with `internal/classify`, and the batch is a write if anything in it
is. A batch that only parses and describes a write still goes to the primary,
but it doesn't advance the fence, since nothing ran.

**Only unnamed statements and portals.** A batch that names a statement or a
portal anywhere (Parse, Bind, Describe, Execute, Close) takes the old path: pin
to the primary and relay continuously. So do FunctionCall, a message type the
batch reader doesn't expect, a batch over 64 MiB, and a single message too big
to buffer. That fallback is one function, `pinExtended`, so named-statement
tracking can replace it without touching the rest. It replays the session's
unnamed statement first when the pinned batch uses it, including a Bind or
Describe too big to look inside.

That decides which clients get routed in this phase. pgx in its exec,
describe-exec and cache-describe modes uses the unnamed statement, and so does
node-postgres unless a query is given a name. pgx's default mode,
cache-statement, prepares a named statement for every query, so a default pgx
session still pins to the primary. pgjdbc and psycopg 3 start with unnamed
statements and switch a query to a named one after it has run five times
(`prepareThreshold`), so their sessions route at first and pin once some query
gets hot. Routing named statements is the next phase.

**Session state pins, whatever the class.** Before this, only a write could
leave state behind as far as routing was concerned, so detection only ran on
writes. With batches routed, `SELECT set_config('app.tenant', $1, false)` became
a read that ran on a pooled replica connection and handed its setting to the
next client on it, which for an app using row-level security is another
tenant's data. Now every statement is parsed once and checked both ways.
Detection (`internal/detect`) also covers set_config without a literal true
for is_local, session-level advisory locks, CREATE TEMP TABLE ... AS, SELECT
... INTO TEMP and WITH HOLD cursors. A statement that leaves state routes as a
write, so it runs on the primary, and the session pins there. We didn't add a
reset on every release instead: a DISCARD ALL per routed read costs a round
trip each, and it would wipe state the session meant to keep.

**Track the unnamed statement and replay it.** pgx's describe-exec mode sends
Parse and Describe in one batch and Bind and Execute in the next, and the two
can land on different backends. Even on the same backend the statement is gone
by then: a released connection is pinged with a simple query on its next
acquire, and a simple query drops the unnamed statement. So the session keeps
the client's last unnamed Parse along with its class, and when a batch binds or
describes the unnamed statement on a backend that doesn't have it, the proxy
puts that Parse in front of the batch and drops the ParseComplete it produces.
The batch is routed by that statement's class. A simple query from the client
forgets the statement, as the server does, and so does a Close of it. After an
ErrorResponse the server skips the rest of that unit up to its Sync, Parse
included, so if a batch errored and fewer Parses completed than it sent,
routing forgets the statement rather than guess which one the server kept.

**Requests go out while replies come back.** A batch can be bigger than the
socket buffers, and a backend that is sending replies stops reading once
nobody reads them. So the proxy writes a request from a goroutine while it
relays replies. A read writes its first 8 KiB first, synchronously, so a backend
that has gone away still fails the write while the read can fail over. The
fallback starts relaying replies before it sends the buffered batch, and
cancelling the session's context puts a deadline on the backend connection, so
a stuck write gives up on shutdown.

**Pipelined batches share a backend.** After reading a batch, the proxy also
takes any further Sync-terminated batches that are already sitting whole in its
read buffer and sends them all to one backend, routed by the strictest class
among them. Their replies come back in order, and a pipeline costs one round
trip. A batch that arrives later isn't read until the previous ReadyForQuery has
been relayed, and only then can it go somewhere else.

**Flush streams, on the primary.** Flush means the client wants output now and
may send nothing more until it gets it, so waiting for Sync would deadlock it.
A batch that hits Flush goes to the held backend, or else the primary, and from
there the proxy forwards client messages as they arrive while a second goroutine
relays replies, until the closing Sync's ReadyForQuery. It can't go to a replica:
the backend has to be chosen before the rest of the batch is visible, and a read
followed by a write in one batch is legal (psycopg's pipeline mode does it).
These count under a new `flush` routing reason. A simple Query or a
FunctionCall arriving before the Sync gets a ReadyForQuery of its own while the
batch is still open on the backend, so the session pins there and the
continuous relay takes over. A Flush with nothing before it has nothing to
flush and is dropped without taking a backend.

**A fence that can't be read isn't trusted.** If `pg_current_wal_lsn()` fails
after a write, the connection is discarded, since the failed query can leave
it partway through a reply, and strict reads go to the primary until the
position can be read again.

**COPY pins when it starts.** When a reply shows the backend entering COPY FROM
STDIN, the session hands off to the continuous relay on that backend, since the
backend now waits on client data. COPY classifies as a write, so that's the
primary. The simple-query path hung on this before; it now pins the same way.

**Transaction pooling uses the same loop.** Transaction mode runs the routing
loop with every request sent to the primary, no fence and no routing metrics,
and a backend cleared with DISCARD ALL before it goes back to the pool. Unnamed
batches now share backends between transactions there too, and named statements
pin through the same fallback.

## Consequences

- Unit tests run the whole proxy against fake Postgres servers that speak SCRAM
  and the extended protocol and tag every row with the server that produced it.
  They cover routing by class, fencing, transactions, replay, pipelining order,
  Flush, COPY, failover, the named fallback and transaction mode. The
  integration suite does the same with pgx against the real cluster, including
  the strict-mode acceptance test with replay paused.
- Replay re-parses the statement on the backend. Clients that send Parse in
  every batch (pgx exec mode, node-postgres without a statement name) never
  need it. It costs an extra Parse for clients that split Parse and Bind into
  separate batches, like pgx describe-exec.
- Detection only sees what the statement says. A user-defined function that
  calls set_config or takes an advisory lock inside its body looks like a plain
  read and can still leave state on a replica connection. Apps that do that
  need session pooling or a SET in the SQL that pgpilot can see.
- Small fidelity gaps. If a replayed Parse fails, the client sees that parse
  error rather than "unnamed prepared statement does not exist". In a Flush
  batch, a Bind of the earlier unnamed statement that only shows up after the
  Flush isn't replayed and fails. The pipeline window is the 16 KiB read buffer,
  so a pipeline bigger than that is routed in several pieces, in order.
- Reads in Flush batches lose replica routing. Most drivers only Flush in
  pipeline or cursor code, and the `flush` metric shows how much it costs.
- For named statements (the next phase): the fallback is `pinExtended`; the
  session's pending Parse and swallow logic (`routeState.replay`,
  `relayResponses`' `swallowParse`) is the replay mechanism a per-connection
  statement cache will need, generalized from one statement to many and from
  one dropped ParseComplete to a count. Backends get pinged with a simple query
  on acquire, which keeps the unnamed slot clean but does nothing for named
  statements, and DISCARD ALL in transaction mode removes them.
- Rejected: pinning the session from an unnamed Parse until it's done with the
  statement (no way to know when that is, so it pins for good, which is what we
  had); reading ahead while a batch is in flight and forwarding later batches to
  the same backend before its ReadyForQuery (more pipelining, but it needs a
  reader goroutine and a write that arrives behind a replica read still has to
  wait); routing a Flush batch by the part already seen (wrong as soon as a
  write follows); and counting expected replies per message to relay Flush
  output on one goroutine, the way pgbouncer does (no second goroutine, but a
  miscount hangs the session, and the streaming relay doesn't need to know).
