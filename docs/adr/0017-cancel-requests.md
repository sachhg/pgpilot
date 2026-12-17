# 17. Forward cancel requests to the backend

Date: 2026-12-16

## Status

Accepted. Settles the cancel note in [ADR 0015](0015-client-tls.md), and
sends cancels through the Dialer from [ADR 0016](0016-backend-tls.md).

## Context

A Postgres client cancels a running query by opening a second connection and
sending a CancelRequest with the pid and secret key it got in BackendKeyData.
That's what Ctrl-C in psql does, and pgx on context cancellation (with its
cancel handler), and JDBC's `Statement.cancel` and `setQueryTimeout`.

pgpilot can't hand out a backend's real key. The client authenticates against
pgpilot, and in transaction or routing mode its queries move between pooled
connections, so there's no single backend pid to give it. Until now pgpilot
sent a made-up BackendKeyData and read and ignored every CancelRequest, so a
long query just ran on.

Three things make this harder than a lookup:

- **Cancels skip TLS checks.** ADR 0015 accepts a cleartext CancelRequest
  under `tls.mode` `require`, because pgx and libpq before 17 send them that
  way, so a cancel never goes through mTLS. The key is the only gate.
- **Pooled connections change hands.** A cancel aimed at one session's query
  can't be allowed to land on a connection that has gone back to the pool and
  is now running someone else's.
- **Pipelines.** A cancelled statement in the middle of a pipelined batch
  makes the server skip to Sync, and the statements parsed after it never
  exist. pgpilot's statement tracking has to agree.

## Decision

**Give each session its own key.** When a client authenticates, pgpilot makes
up a pid and a secret and sends them in BackendKeyData:

- The secret is 32 bits from crypto/rand.
- The pid is random too, positive and within int32 (some clients keep it
  signed), and unique among live sessions. It has nothing to do with any
  backend pid.
- A proxy-wide map goes from pid to the session's secret and its cancel
  record. The entry is removed when the session ends.
- The secret is compared with crypto/subtle, against a dummy when the pid is
  unknown, so the time taken says nothing about it.

**Speak protocol 3.0 only, so keys stay 4 bytes.** Postgres 18 added protocol
3.2, where the server can hand out cancel keys up to 256 bytes. pgpilot
doesn't negotiate 3.2 with clients or backends, so every key it hands out and
every key it gets from a backend is 4 bytes. A CancelRequest with a longer key
can't match any session and is dropped like any other bad key. libpq 18 still
asks for 3.0 unless `max_protocol_version` says otherwise.

**Record the backend a session holds, under one lock.** Each session has a
small cancel record: the backend's address, its real pid and its real key,
and a count of forwards in flight. The session sets it when it takes a
backend and clears it before the backend goes back to the pool. The cancel
path copies it under the same mutex. If nothing is held, the cancel is
dropped.

What counts as held, by mode:

- **Session mode, and pinned sessions:** the session's backend, for the whole
  session. That's the one running its queries.
- **Transaction mode:** the backend held for the current transaction, or for
  a single request outside one. Between them nothing is held and a cancel does
  nothing, which matches Postgres: a cancel with no query running is ignored.
- **Routing mode:** whichever backend is running the current request, primary
  or replica. A read that fails over records each backend it tries before the
  request goes out, so the cancel follows it.
- **Flush streams:** the backend the stream holds until its closing
  ReadyForQuery.

Once a request's ReadyForQuery has gone to the client and the session is
idle, the record is cleared before anything else happens on that backend
(the fence query, the reset between transactions, the release).

**Close the release race by waiting.** Clearing the record before release
isn't enough on its own. A cancel can copy the record, then the session
releases the backend, another session takes it and starts a query, and only
then does the cancel reach the server. So:

- Each forward waits for the backend to close the cancel connection.
  Postgres closes it after it has signalled the backend (or decided not to),
  so the close means the signal is already sent.
- Clearing the record before a release waits for forwards still in flight.
  In the usual case there are none and it costs a lock.
- A forward that times out without the close leaves the record marked. That
  connection is closed instead of going back to the pool, since its cancel
  could still land.

With that, by the time another session can send anything to the backend, the
signal has already reached it while it was idle. Postgres throws away a
cancel that arrives while it's waiting for a command, so the next query is
safe. Without the wait, a test that fires cancels at one client while another
runs short sleeps on the same pooled connection gets `57014` on the wrong
client, against the fake server and against the real cluster. With it, it
doesn't.

We looked at a per-connection generation number instead. It would catch a
release between the lookup and the dial, but the gap that matters is between
sending the cancel and Postgres acting on it, and nothing on pgpilot's side
can see that. Only the server closing the connection says it's done.

**Forward through the Dialer.** `backend.Dialer.Cancel` opens a connection
with `Dialer.Connect`, so it does SSLRequest and TLS exactly as `backend_tls`
says, the same way the session's connection was made. Then it sends the
CancelRequest with the backend's real pid and key and waits for the close. A
cancel in cleartext to a TLS backend would leak the key, and the dial path
test fails if anything dials around the Dialer.

- Each forward has 5 seconds, dial included.
- At most 64 forwards run at once. Past that, cancels are dropped, so a flood
  can't use up file descriptors. A cancel with a wrong key never reaches a
  backend at all.
- The client's cancel connection stays open until the forward is done, then
  closes. libpq and pgx wait for that close, so when they see it the signal
  has gone out, like with Postgres.

**Never answer.** Like Postgres, pgpilot sends nothing back on a cancel
connection: not on a hit, a bad key, or a session with nothing held. A miss
closes at once and a hit closes after a round trip to the backend, but only
someone who already has the right key can see that difference, and by then
they've cancelled the query.

**Leave the tracker alone.** A cancelled statement comes back as an
ErrorResponse with `57014`, and the server skips to Sync like after any other
error. The tracker already handles that: replies for skipped messages are
matched at the ReadyForQuery, and a Parse the server skipped is never
recorded as a statement. A test cancels a sleep in the middle of a pipelined
batch with named statements, in routing and transaction mode. The statement
parsed before the sleep still works, the one after it gets `26000` like it
would from Postgres, and parsing it again works.

**Count it.** `pgpilot_cancel_requests_total` counts every CancelRequest,
`pgpilot_cancel_requests_forwarded_total` the ones a backend acknowledged,
`pgpilot_cancel_requests_dropped_total{reason}` the ones that went nowhere
(`unknown_key`, `not_held`, `overloaded`), and
`pgpilot_cancel_forward_errors_total` the forwards that failed or timed out.

## Consequences

- Ctrl-C in psql, pgx context cancellation with
  `CancelRequestContextWatcherHandler`, and JDBC `Statement.cancel` and
  `setQueryTimeout` work through pgpilot in every mode. The integration suite
  checks pgx gets `57014` within about a second in session, transaction and
  routing mode and on a replica read, and that psql's SIGINT cancel goes
  through.
- Some windows remain, and they're the same ones Postgres has:
  - A cancel sent just as a query finishes can hit the session's next query
    on the same backend. That's only possible where the session keeps its
    backend (session mode, pinned sessions, inside a transaction), and
    Postgres has the same race. pgx sleeps 100ms after a cancel for this
    reason.
  - In transaction and routing mode, a cancel sent before pgpilot has handed
    the request to a backend is dropped, and the query then runs. That covers
    a request waiting for a pooled connection when the pool is full, and a
    pipelined request sitting in pgpilot's buffer behind the one before it.
    Postgres would have the query running by then and cancel it. A
    server-side `statement_timeout` still applies.
- A release waits for a forward in flight. That's normally a round trip on
  the network to the backend, and at most 5 seconds when the backend doesn't
  close the cancel connection, after which the connection is closed.
- The key is 4 bytes of secret plus a pid, as with Postgres 3.0. Anyone who
  can reach the port can try keys, cleartext and without a cert, since a
  cancel skips mTLS. A wrong key costs pgpilot a map lookup and no backend
  work. There's no per-source rate limit, so a network that lets untrusted
  hosts reach pgpilot should firewall it, the same advice as for Postgres.
- A client that asks for protocol 3.2 in its StartupMessage is turned away
  with a startup error today instead of being negotiated down to 3.0.

### Alternatives we turned down

- **Hand out the backend's real key.** Only works when a session keeps one
  backend for life, so not in transaction or routing mode, and the key would
  outlive the session on a pooled connection.
- **Send the cancel to every backend the session has used.** Cancels queries
  that belong to other clients.
- **Close the client's cancel connection at once and forward in the
  background.** Faster for the client, but it loses the ordering libpq and
  pgx rely on: when they see the close, the cancel should already have gone
  out.
- **Only a generation check.** See above: it narrows the race without
  closing it.
