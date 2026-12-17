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

**Only share what was parsed in a known context.** A shared statement is
parsed once and handed to every session with the same SQL, so the context it
was parsed in has to be one every session agrees on. That's a connection
fresh from the pool with nobody's transaction open. So a statement goes into
the shared cache only when:

- the session was idle when the request started: not in a transaction block
  (its last ReadyForQuery said `I`) and not pinned;
- nothing earlier in the same request has run yet (no Execute, simple Query or
  FunctionCall), since that could have opened a transaction or changed
  something;
- the connection carries no session state. That holds for every pooled
  connection: anything that leaves state pins the session, and a pinned
  connection is reset with `DISCARD ALL` (which also empties its cache) when
  the session ends. Transaction mode resets between transactions.

Anything else, a Parse inside a transaction, after BEGIN in the same pipeline,
in an aborted transaction or in a pinned session, is parsed for real under a
private name, `pgpilot_p<n>`. Private statements never go into the cache, only
the session that made them uses them, and only while it holds that connection.
When it lets go, they're queued to be closed with the next eviction, and the
transaction-mode reset drops them anyway. A Bind or Describe inside a
transaction can still use a shared statement the connection already has.
That's what Postgres does with the client's own statement: a prepared
statement is parsed again when `search_path` changes, and re-planned when its
tables change, so it behaves as if parsed in the current context (checked on
Postgres 16). If the session needs a statement replayed while it isn't
shareable, the replay is private too.

Except once the session's context is its own. In a transaction that has run
`SET`, `SET LOCAL`, `RESET` or `set_config` (anything that can change how
names resolve), and in a pinned session, nothing shared is used at all: every
statement is replayed privately, in that context, the first time the session
needs it there. A shared statement parsed under the default `search_path`
would be re-parsed by Postgres for the tenant's path, and if the tenant's
table has another shape, that's a 0A000 the tenant's own statement, parsed
under its own path, would never have hit. The second review found this. The
flag clears when the transaction ends. A request that changes the context
itself turns private after its first Execute or Query.

We got here from a review that found three ways the first version broke
without this rule. After `ALTER TABLE ADD COLUMN`, the stand-in (how the
first versions answered a client's Parse, from a copy already on the
connection; see below for why it's gone) kept pointing
at the old statement, so the query failed with 0A000 "cached plan must not
change result type" forever. In an aborted transaction, Postgres refuses any
Parse with 25P02, but the stand-in said yes and the client's name was
poisoned. And with `SET LOCAL search_path` per tenant, tenant B's Parse was
answered with tenant A's statement. Postgres re-parses that statement for B's
search_path, so when both tenants' tables have the same shape B still reads
its own rows; with a different shape it got 0A000 where Postgres alone
succeeds. We test both shapes, and the aborted transaction, against the real
cluster.

**Rewrite the names on the way through.** Parse, Bind, Describe('S') and
Close('S') carry the server's name instead of the client's. A Bind or Describe
of a statement the chosen connection doesn't have gets a Parse injected ahead of
it, and that Parse's ParseComplete is dropped. A name the session doesn't know
goes out as it is, so the server's "prepared statement "x" does not exist" is
the client's own error. A client name that happens to start with `pgpilot_`
goes out as `pgpilot_none`, which never exists, so a client can't reach a
statement that belongs to another session.

Each message pgpilot sends remembers the server name it carries and the
client's name for it. An ErrorResponse that answers that message gets the
client's name put back, so "prepared statement "pgpilot_7" requires 2
parameters" reads the way it would without the proxy. Only statement errors
are touched (26000, 42P05, 0A000, and 08P01 for the parameter count), and only
the name that message carried. A RAISE in user code that happens to quote a
`pgpilot_` name reaches the client as written. Two client names for the same
SQL share one server name, and the error uses whichever name that message
was sent for.

Named portals keep their names. They only live until the end of a transaction,
and the routing loop already keeps a transaction on one backend. An Execute of
a portal bound in an earlier request outside a transaction routes like a write,
same as ADR 0013 did for the unnamed portal.

**Match every reply to the message it answers.** ADR 0013 counted the
ParseCompletes it had to drop. That stops working once there are many injected
Parses, shape checks (below), and the server skipping everything after an error up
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

**A stale statement is dropped.** When the server answers a Bind or a
Describe of one of pgpilot's statements with 26000 (it's gone) or 0A000 (its
table changed shape), that statement leaves the connection's cache and is
queued to be closed. The client sees the same error it would get from
Postgres, and the driver's re-prepare (pgx does it on its own after 0A000)
is a real Parse, as every client Parse is (below).

On 0A000 the statement is marked stale for every connection, not just the one
that reported it: every copy added before the mark is treated as missing, so a
re-prepare that lands on another pooled connection with its own old copy
parses fresh instead of meeting the same error. The marks are a process-wide
map keyed by statement, against a clock every cache insert ticks, capped at
10,000 entries (forgetting them costs at most one more 0A000).

**A client Parse is always a real Parse.** It goes out under a fresh server
name, and once it completes, that copy replaces any older one of the same
statement in the connection's cache. The older copy is closed with the next
eviction. Sharing happens after that: a replay, or a Bind on a connection
that already has the statement, uses the newest copy there instead of parsing
again. So a statement costs one Parse per client session, plus one per
connection it's replayed on, not one per execution.

The first two versions answered a client's Parse of a statement the
connection already had with a stand-in: a `Close('S', 'pgpilot_none')` whose
CloseComplete was relayed as the ParseComplete. It saved a Parse per session,
but the copy it pointed at could predate a DDL change, so a client that
connected after `ALTER TABLE` got one 0A000 Postgres would never have sent it
(the third review showed it with psycopg), and the second review found the
client's name stuck behind it with 42P05. Undoing that took more code than
the Parse it saved. A real Parse is always parsed against the tables as they
are, and the newest copy wins.

**Close forgets the name, keeps the statement.** A client Close('S') removes the
name from the session's map and goes out as the same do-nothing Close, so the
client gets its CloseComplete. The server's statement stays for the next session
that wants it, and eviction cleans up eventually. If the Close is skipped after
an error, the name comes back.

A Parse that reuses a name the client hasn't closed goes out under the server's
name for the statement the client already has, so the server refuses it with
the same 42P05 the client would get without pgpilot. If it goes through
instead, the server didn't have that statement after all, and the name now
holds the new SQL. pgpilot drops the old statement from the cache and closes
the name, rather than let the cache say that name is the old SQL. The first
version added the new SQL under the old name, and a review showed how a
client could use that, with a SQL `DEALLOCATE` of a `pgpilot_` name, to make
another session's statement run its SQL.

**A replay must return what the client saw.** A replay parses the SQL as it
is now. If a table changed since the client prepared the statement, the replay
can return rows of another shape, and a driver that cached the row
description reads them by the old one. pgjdbc with binary transfer read 0 for
a column that went from int4 to int8 and held 7. Postgres refuses the client's
own statement in that case with 0A000 "cached plan must not change result
type", and pgpilot now does the same.

Each client statement, named or unnamed, remembers the result column types the
client last saw described for it: from its Describe('S'), or a Describe('P')
of a portal bound from it, or NoData. Each cached copy on a connection
remembers its own, once anything describes it. A statement's shape never
changes on the server, since Postgres refuses to run it if its tables change
under it, so a known shape stays true for that copy. When a request needs a
statement for a client that saw a shape:

- a shared copy whose shape is known to match is used as it is;
- any other shared copy (its shape is unknown, or it's another shape, as an
  older copy on another connection may be) isn't used: the statement is
  replayed, which makes a new copy that replaces it;
- a replay is followed by a `Describe('S')` of the new copy and a Flush, and
  the request waits right there, at a gate, until the reply is in;
- the session's own Parses and private copies need nothing.

At the gate pgpilot sends one more message. If the shapes match, it's the
do-nothing `Close('S', 'pgpilot_none')`, whose reply is dropped. If they
don't, it's a Parse that fails with a syntax error, which the client sees as
the 0A000 Postgres would have sent, with Postgres's routine name
(`RevalidateCachedQuery`), because that's what pgjdbc looks for before it
re-prepares and retries on its own. With it, pgjdbc behaves through pgpilot
exactly as it does against Postgres: the application never sees the error.
Because it's a real error, the server skips the rest of the unit and an open
transaction aborts, as it would have. A client that didn't describe the
statement has nothing to compare, and gets no check. Replaying a copy of
another shape rather than refusing it matters for a client that connected
after the change: its view is the new one, and the old copy is what's out of
date.

Comparing as the replies come back wouldn't do: by then the Bind and Execute
behind the replay have run, writes included. The review asked for the check
as its own round trip with a Sync. We use a Flush and hold the rest of the
request instead. It's the same round trip, but the replay stays in the
client's unit: if the replay itself fails (the table is gone), the server
skips the rest of the unit up to the client's Sync and the client hears why,
and no extra Sync splits the client's implicit transaction or answers with a
ReadyForQuery the client never asked for. If something earlier in the unit
failed, the server skips the check, so the gate lets the request through as
soon as the error is seen. If the relay ends, the gate gives up and so does the
request.

In a routed batch the checks go at the start of the unit with the other
replays, all behind one gate, so a mismatch is the reply to the unit's first
message. Postgres would have run the messages before the stale Bind first, but
the error rolls the unit's implicit transaction back or aborts the explicit
one, so nothing they did survives either way. In a Flush stream or a pinned
session the check goes right before the message that needs it, which is
exactly what Postgres does. The only cost is on replays of described
statements and the first use of an undescribed shared copy: one round trip.

**Where injected Parses go.** In a routed batch they go at the start of the unit
(the messages up to a Sync) that needs them, not right before the Bind. If an
earlier message in the unit fails, the server skips the rest of the unit, and a
Parse in the middle would be skipped with it. In a Flush stream or a pinned
session the bytes before the Bind are already on the wire, so the Parse goes
right before the message that needs it.

Either way a replay only counts for its own unit. It can still fail on its
own (the table is gone, the transaction is aborted), and a later unit that
trusted it would report a missing statement instead of the real reason. So a
pipeline whose units all need the same missing statement replays it once per
unit, and the newest copy wins in the cache. A client's own Parse is
different: a later unit can count on it, because if it failed, the client's
statement doesn't exist and the server's error says so.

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
UNLISTEN *; SELECT pg_advisory_unlock_all(); DISCARD TEMP; DISCARD SEQUENCES`,
followed by a DO block that deallocates every statement that isn't one of
pgpilot's shared ones: anything made with SQL `PREPARE` (`from_sql` in
`pg_prepared_statements`) and any name that isn't `pgpilot_<digits>`. That
covers private statements, and a `PREPARE` that detection can't see because
it's inside a DO block or a function. Without it, the first version let a
hidden `PREPARE` survive into the next client's transaction. It's still one
round trip, works for a non-superuser and in one implicit transaction
(checked on Postgres 16). If it fails, the cache is cleared too. With the cap
at 0, the old `DISCARD ALL` stays.

The reset starts by counting statements made with SQL `PREPARE` under a
`pgpilot_` name. Only a client working around pgpilot can make one, with a DO
block that deallocates one of pgpilot's statements and prepares other SQL under
its name, and the second review showed the next session running that SQL. If
the count isn't zero, the connection's cache is cleared along with the drop.
Everything in the reset is schema-qualified (`pg_catalog.pg_prepared_statements`,
`pg_catalog.format`, `OPERATOR(pg_catalog.!~)` and so on), so a client's
`search_path` or its own functions can't redirect it.

The DO block needs PL/pgSQL. On a server without it (someone dropped the
extension) the reset failed on every release and cost the pool a connection
each time. Now the first failure marks the connection, and from then on its
resets are plain `DISCARD ALL` plus clearing the cache.

**The pool's ping looks for hidden statements.** A connection taken from the
pool for reuse gets a ping. It used to be `;`. It's now
`SELECT pg_catalog.count(*) FROM pg_catalog.pg_prepared_statements WHERE
from_sql`, still one round trip, and it works on a hot standby. A session
that gave its connection back cleanly never leaves a statement made with SQL
`PREPARE`: a visible `PREPARE` pins the session, a pinned connection is reset
with `DISCARD ALL`, and transaction mode's reset drops them. So a count above
zero means something pgpilot couldn't see made one, in a DO block, a
function, or a trigger on a plain `INSERT`, maybe under one of pgpilot's
names, to make the next session run its SQL. The pool throws such a
connection away, the same way it does one whose ping fails, and dials a new
one. That's simpler than cleaning it, it needs no PL/pgSQL, and it should
never happen to a well-behaved app.

The second version tried to catch this by marking a connection dirty when its
session ran a DO block, a CALL or a function pgpilot didn't know, and
dropping SQL-level statements before releasing it. The third review planted
SQL through a trigger and through a user overload of a built-in's name
(`public.upper(int)`), neither of which it saw, and the list cost a round
trip on ordinary reads that call `date()` or a jsonb function (about 110 µs,
45%, on loopback). The ping catches every way in, costs nothing extra, and
also stops a hidden `PREPARE` leaking from one session to the next in
routing mode, which predates this ADR.

Like any simple query, the ping drops the unnamed statement and keeps named
ones (checked on Postgres 16).

**SQL that names a protocol statement.** `DEALLOCATE name` and `EXECUTE name`
refer to the client's name, which doesn't exist on the server. In a simple
query, for a name the session knows, pgpilot sends a Parse under the client's
name and a Sync before the query, and a Close and a Sync after it, all with
replies dropped. Over the extended protocol (pgjdbc, psycopg 3 in pipeline
mode) the same statements come as a Parse, Bind and Execute, so the client's
name is parsed right before the Bind, since Postgres looks an EXECUTE's
statement up to describe the portal, and closed right after the Execute. If
an error makes the server skip that Close, the name is queued to be closed
with the next eviction. Either way nothing is left behind under a name
another session might use, and a successful `DEALLOCATE name` drops the name
from the session's map.

`DEALLOCATE ALL` and `DISCARD ALL` clear the connection's cache and the
session's private statements as soon as pgpilot sees them run (a simple
query, or the Execute of a portal bound from one), and once more when the
reply comes back, since Parses earlier in the request may have added to it.
The session's names go once they succeed.

`pgpilot_` names are off limits in SQL. A `DEALLOCATE`, `EXECUTE` or `PREPARE`
that names one, over either protocol, is replaced with a DO block that raises
the error the client would see if pgpilot weren't there: 26000 "prepared
statement ... does not exist" for the first two, and 42939 (reserved name) for
PREPARE. The replacement is what gets stored and replayed, too. SQL-level
`PREPARE` of any other name still pins, as ADR 0005 set up.

**Pinned sessions keep rewriting.** A session that pins (a SET, a temp table,
COPY, a Flush stream, a FunctionCall) used to switch to a plain continuous relay.
It now goes through the same rewriting relay, so statements it prepared before
pinning keep working and statements it prepares after get private
`pgpilot_p` names. A pinned session's context is its own, so it uses no shared
statements at all: what it needs is replayed privately on its connection, once.
When it pins with a batch on a connection it just took from the pool, that
batch gets the usual eviction first, which also closes what earlier sessions
left behind. The connection is reset with `DISCARD ALL` when the session ends,
which empties its cache.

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
  `pg_terminate_backend`. The review's repros are in the integration suite
  as regression tests (`TestReview...`): DDL recovery compared with Postgres
  alone, aborted transactions, `DEALLOCATE` of a `pgpilot_` name, extended
  `DEALLOCATE` and `DEALLOCATE ALL`, the hidden `PREPARE`, and tenants on
  `SET LOCAL search_path` with tables of the same and of different shape.
  The second review's are there too (`TestReview2...`): replays after
  `ADD COLUMN` and after int4 to int8, a driver that caches the row
  description and binds in binary (what pgjdbc does, at the protocol level,
  checking the routine name too), a tenant binding a statement parsed in
  another context, statements planted from a DO block in both pooling modes,
  and a fresh client meeting a stale copy. We ran the pgjdbc repro itself
  (42.7.4, `prepareThreshold=1`) by hand: through pgpilot it now reads 7
  after the type change, the same as against Postgres. It isn't in CI, because
  it needs a JDK and the driver jar on top of the cluster, for a check the Go
  test already makes at the protocol level. The third review's
  (`TestReview3...`) plant SQL through a trigger and through a user overload
  of a built-in's name, and run a pgx client that connects after `ADD
  COLUMN`, which must work on its first try. The psycopg version of that
  (`0A000, 7, 7` before) now reads `7, 7, 7`, as against Postgres.
- A statement costs one Parse per client session that prepares it, plus one
  on each other backend connection it runs on, where the first use costs one
  extra round trip inside the same request. Executions after that cost none.
  Statements parsed inside transactions or pinned sessions aren't shared, so
  an app that prepares everything inside explicit transactions gets a Parse
  per transaction, the same as with `DISCARD ALL` between transactions: the
  statement is replayed privately in every later transaction that uses it,
  one extra Parse each time (plus a Describe if the client described it).
  The same goes for transactions that run `SET LOCAL`.
  With replicas and a pool of N connections each, a hot statement ends up
  prepared up to N times per backend.
- `pg_prepared_statements` on a backend shows `pgpilot_<n>`, not the client's
  names. A client looking at it through the proxy sees whatever its current
  backend happens to have.
- If the SQL behind a statement stops parsing (a table was dropped), the replay
  fails and the client gets that parse error on its Bind. Postgres would also
  fail it, when it re-plans, but the error can differ.
- A client that never described a statement gets no shape check. A replay
  after a table changed then returns the new shape, which is what a fresh
  Parse would return, and the client has no old description to misread it by.
- A refused statement is refused whole. A simple query with several
  statements, one of which names a `pgpilot_` statement, is replaced as a
  whole, so none of them run, where Postgres would have run the ones before
  it in their own implicit transaction.
- The refusal escapes the client's name for a string literal by doubling
  quotes. With `standard_conforming_strings` off, a backslash in the name
  could change how the message reads, but only in the error the client gets
  for its own query.
- Known limits of the shape check:
  - A refusal reports only the error. Postgres would also have sent replies
    for the messages before the failing Bind in the same unit (pgjdbc's
    batch update counts differ), but the transaction ends the same way:
    the implicit one rolls back, an explicit one aborts.
  - Every unit that needs a gate costs one more round trip, and pgx in
    DescribeExec mode, which describes every statement, pays it whenever a
    statement is replayed.
  - COPY FROM STDIN over the extended protocol, followed in the same
    request by a unit that needs a gate, drops the session: the gate can't
    be answered while the backend waits for COPY data.
  - Shapes are compared by type OID only. A change of typmod
    (`varchar(10)` to `varchar(20)`) or collation isn't caught; Postgres
    would refuse it.
  - Stale marks are keyed by statement, not by database, so a 0A000 in one
    database makes the same SQL parse again in another. That only costs a
    Parse.
- Detection still sees the original SQL, so a refused `PREPARE pgpilot_x`
  pins the session though it never runs.
- `EXECUTE name` in SQL costs a Parse and a Close each time. Drivers don't do
  that, people in psql might.
- The cap is per connection and soft while a connection is held. The session's
  own map isn't capped, same as a Postgres session.
- Rejected: per-session server names (no sharing, and many more statements per
  connection); counting replies like pgbouncer (above); evicting on every Close
  (a busy statement would be parsed again and again); clearing the cache only
  after a `DEALLOCATE ALL` succeeds (it's cheaper to just forget, since names
  aren't reused); sharing inside transactions and trusting Postgres to re-parse
  on a `search_path` change (it does, but a different result shape still
  fails where Postgres alone wouldn't); answering a client's Parse with a
  copy already on the connection (above); a list of functions that can't
  run SQL, to decide which connections to clean (above).
