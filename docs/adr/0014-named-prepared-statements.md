# 14. Route named prepared statements

Date: 2026-12-16

## Status

Accepted. Replaces the named-statement fallback in
[ADR 0013](0013-extended-protocol-routing.md).

## Context

ADR 0013 routed extended-protocol batches that use the unnamed statement and
pinned any session that named a statement or portal. That still left most real
traffic on the primary. pgx's default mode, cache-statement, prepares a named
statement (`stmtcache_...`) for every query with arguments. pgjdbc and
psycopg 3 switch a query to a named statement after five runs, so their hot
queries are the ones that pinned.

A named statement lives on one server connection until it's closed or the
connection goes away. pgpilot hands a session a different backend for almost
every request, so the statement a client prepared usually isn't where its next
Bind lands. Two sessions can also pick the same name for different SQL, since
names are only unique per client connection.

pgbouncer 1.21 solved the same problem, and this follows its shape: track
statements per session and per server connection, rename them on the way
through, and prepare them again wherever they're missing. Where we differ, the
reasons are below.

## Decision

**Two names for every statement.** Each session keeps a map from the client's
statement name to its SQL, parameter type OIDs and classification. Each pooled
backend connection keeps the statements pgpilot prepared on it, keyed by a hash
of the SQL and the OIDs, under names of its own: `pgpilot_1`, `pgpilot_2` and so
on, from a counter per connection that never goes back. A statement is shared by
every session whose Parse has the same SQL and types, so a hundred pgx clients
running the same query cost one Parse per connection, not a hundred.

Because names are never reused, forgetting a statement pgpilot isn't sure about
is always safe: the worst case is one extra Parse under a new name, never a Bind
reaching the wrong statement. Several decisions below lean on that.

**Rewrite the names on the way through.** Parse, Bind, Describe('S') and
Close('S') carry the server's name instead of the client's. A Bind or Describe
of a statement the chosen connection doesn't have gets a Parse injected ahead of
it, and that Parse's ParseComplete is dropped. ErrorResponses that mention a
`pgpilot_` name get the client's name put back, so "prepared statement
"pgpilot_7" requires 2 parameters" reads the way it would without the proxy. A
name the session doesn't know goes out as it is, so the server's "prepared
statement "x" does not exist" is the client's own error. A client name that
happens to start with `pgpilot_` goes out as `pgpilot_none`, which never
exists, so a client can't reach a statement that belongs to another session.

Named portals keep their names. They only live until the end of a transaction,
and the routing loop already keeps a transaction on one backend. An Execute of
a portal bound in an earlier request outside a transaction routes like a write,
same as ADR 0013 did for the unnamed portal.

**Match every reply to the message it answers.** ADR 0013 counted the
ParseCompletes it had to drop. That stops working once there are many injected
Parses, stand-ins (below), and the server skipping everything after an error up
to the next Sync. A count can't say which Parse the server skipped, and getting
it wrong either leaks a ParseComplete to the client or hangs the session waiting
for one that isn't coming. So each request now pushes a record of every message
that gets a reply into a queue, and the relay pops records as replies arrive:
ParseComplete answers a Parse, BindComplete a Bind, an ErrorResponse fails the
current message and marks everything up to the next Sync as skipped. Records
carry callbacks: a Parse that completes adds its statement to the connection's
cache, and one that gets skipped or fails undoes the session's map change. A
reply that doesn't fit the queue is a protocol error and drops the connection
rather than guessing. COPY needed care, since the server ignores Sync while it's
in COPY IN mode, so a Sync sent with the COPY's Execute gets no reply of its own.

pgbouncer counts. We track each message because it's simpler to reason about
and the cost is a small struct per message.

**A client Parse of a statement the connection already has isn't parsed
again.** The client still needs its ParseComplete, in the right place in the
reply stream, and only if the server would have got that far. So pgpilot sends a
`Close('S', 'pgpilot_none')` in the Parse's place and relays its CloseComplete as
a ParseComplete. Closing a name that doesn't exist succeeds without doing
anything (checked against Postgres 16), and if an earlier error in the unit
makes the server skip it, the client gets no ParseComplete, as it should. We
turned down making up a ParseComplete in the proxy: it would have to be slotted
into the reply stream at exactly the right point and held back after an error,
which is the stand-in's job done by hand. Re-parsing under a fresh name was the
other option, and it doubles the statements on every busy connection.

**Close forgets the name, keeps the statement.** A client Close('S') removes the
name from the session's map and goes out as the same do-nothing Close, so the
client gets its CloseComplete. The server's statement stays for the next session
that wants it, and eviction cleans up eventually. If the Close is skipped after
an error, the name comes back.

A Parse that reuses a name the client hasn't closed goes out under the server's
name for the statement the client already has, so the server refuses it with
the same 42P05 the client would get without pgpilot.

**Where injected Parses go.** In a routed batch they go at the start of the unit
(the messages up to a Sync) that needs them, not right before the Bind. If an
earlier message in the unit fails, the server skips the rest of the unit, and a
Parse in the middle would be skipped with it. Hoisted, it has already run, so
the next unit in a pipeline can count on it. A replay that the server skipped
anyway (the unit before it failed) isn't trusted by later units, which inject
their own under a new name. In a Flush stream or a pinned session the bytes
before the Bind are already on the wire, so the Parse goes right before the
message that needs it and only counts for the rest of that unit.

**Routing uses the stored class.** A Parse is classified once, when the client
sends it. A Bind or Execute of a named statement routes by that class, so pgx's
`SELECT ... WHERE id = $1` runs on a replica behind the fence and its `UPDATE`
goes to the primary. A statement that detection flags as leaving session state
pins the session, as before. A batch that uses a name the session doesn't know
routes like a write, so the error comes from the primary. Session map changes
in a request are held aside until the target is picked, so a read that fails
over to another replica rebuilds the request for the new connection's cache,
replays and all.

**A cap per connection, least recently used goes first.**
`pool.max_prepared_statements` (default 200) caps how many statements pgpilot
keeps on each backend connection. When a request takes a connection from the
pool and the request will push it over the cap, the least recently used
statements that the request doesn't use get a Close in front of the request,
and their CloseCompletes are dropped. Eviction only happens when the connection
was just acquired. A connection held by a transaction or a pinned session can go
over the cap and is trimmed the next time it's acquired. Keeping eviction to a
fresh acquire means the Closes always run on an idle connection, outside any
transaction the client has open, and that's worth more than holding the cap
exactly. With the cap at 0, named
statements pin the session the way ADR 0013 did.

**What clears a connection's cache.** A connection that's discarded or redialed
starts empty, since the cache lives on the connection. So does one reset with
`DISCARD ALL`. A simple query from a client with `DEALLOCATE ALL` or
`DISCARD ALL` clears it before the query goes out, whether or not it succeeds,
and clears the session's names once it does. That's safe because names never
come back.

Transaction mode used to run `DISCARD ALL` on every backend going back to the
pool, which drops every prepared statement. It now runs `DISCARD ALL` minus the
statement part: `CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL;
UNLISTEN *; SELECT pg_advisory_unlock_all(); DISCARD TEMP; DISCARD SEQUENCES`.
That works for a non-superuser and in one implicit transaction (checked on
Postgres 16). If it fails, the cache is cleared too. With the cap at 0, the old
`DISCARD ALL` stays.

The `;` ping a connection gets when it's taken from the pool drops the unnamed
statement but keeps named ones (checked on Postgres 16), so it needs no
special handling.

**SQL that names a protocol statement.** `DEALLOCATE name` and `EXECUTE name`
in a simple query refer to the client's name, which doesn't exist on the
server. For a name the session knows, pgpilot sends a Parse under the client's
name and a Sync before the query, and a Close and a Sync after it, all with
replies dropped. The query finds the statement, and nothing is left behind
under a name another session might use. A successful `DEALLOCATE name` drops
the name from the session's map. SQL-level `PREPARE` still pins, as ADR 0005
set up, since those statements are created by the query itself.

**Pinned sessions keep rewriting.** A session that pins (a SET, a temp table,
COPY, a Flush stream, a FunctionCall) used to switch to a plain continuous relay.
It now goes through the same rewriting relay, so statements it prepared before
pinning keep working, statements it prepares after use `pgpilot_` names, and
the connection's cache stays accurate for whoever gets it next.

## Consequences

- Most driver traffic routes now. pgx in its default mode, pgjdbc and psycopg 3
  past `prepareThreshold`, and anything else that names its statements get
  read/write routing, fencing, failover and transaction pooling the same way
  unnamed batches do.
- Unit tests run against the fake Postgres from ADR 0013, which now refuses a
  Bind of a statement it doesn't have and counts Parses, so tests can see a
  replay that's missing or one too many. They cover renaming, replay on a fresh
  backend, sharing between sessions, eviction, Close, Describe, an error on a
  replayed Parse, pipelines mixing named and unnamed statements, transaction
  mode, failover with replay and the cap at 0. The replay and drop logic was
  checked by breaking it on purpose and watching the tests fail. The integration
  suite runs pgx in cache-statement mode against the real cluster, including
  the strict-mode test with replay paused, eight clients sharing two backend
  connections, pgx batches, and statements outliving their backends after
  `pg_terminate_backend`.
- A statement costs one Parse on each backend connection it runs on, and the
  first use on a connection costs one extra round trip inside the same request.
  With replicas and a pool of N connections each, a hot statement ends up
  prepared up to N times per backend.
- `pg_prepared_statements` on a backend shows `pgpilot_<n>`, not the client's
  names. A client looking at it through the proxy sees whatever its current
  backend happens to have.
- If the SQL behind a statement stops parsing (a table was dropped), the replay
  fails and the client gets that parse error on its Bind. Postgres would also
  fail it, when it re-plans, but the error can differ.
- `EXECUTE name` in SQL costs a Parse and a Close each time. Drivers don't do
  that, people in psql might.
- The cap is per connection and soft while a connection is held. The session's
  own map isn't capped, same as a Postgres session.
- Rejected: per-session server names (no sharing, and many more statements per
  connection); counting replies like pgbouncer (above); evicting on every Close
  (a busy statement would be parsed again and again); clearing the cache only
  after a `DEALLOCATE ALL` succeeds (it's cheaper to just forget, since names
  aren't reused).
