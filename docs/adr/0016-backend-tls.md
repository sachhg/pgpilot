# 16. TLS from pgpilot to the backends

Date: 2026-12-16

## Status

Accepted. Builds on [ADR 0015](0015-client-tls.md), which did the client side.

## Context

pgpilot opened every backend connection in cleartext. That rules out a lot of
managed Postgres: RDS for PostgreSQL 15 and later sets `rds.force_ssl=1` by
default, and many hosted services refuse cleartext outright. It also means
the SCRAM exchange, every query and every row cross the network unencrypted
between pgpilot and the database, which is the hop most likely to leave the
host.

A few things shape how to fix it:

- Postgres negotiates TLS in band. The client sends an 8-byte SSLRequest and
  reads one byte: `S` means "go ahead with the TLS handshake on this socket",
  `N` means "no TLS, send your startup packet in cleartext".
- The client side of that exchange has a known trap. libpq before 14.1 read
  the answer through its normal input buffer, so bytes a man in the middle
  tacked on after `S` sat in that buffer and were later read as if they had
  arrived over TLS (CVE-2021-23222).
- pgpilot dials Postgres from more than one place: the pool manager (for
  sessions, reads, writes, fence queries and failover redials) and the health
  poller (role and lag probes). Phase 16 adds cancel forwarding, which dials
  too. A path that forgets TLS is the classic bug: it works fine in a
  cleartext dev setup and fails, or quietly skips the cert check, in
  production.
- Operators rotate CAs and client certs, and pgpilot already reloads on
  SIGHUP.
- Pooled backend connections are long lived and get interrupted with
  deadlines by the relays, which now have to work through a `*tls.Conn`.

## Decision

**One `backend_tls` section for every backend.** It applies to the primary and
all replicas:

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

There are no per-backend overrides. `primary` and `replicas` are plain address
strings, so overrides would mean changing their shape, and one CA bundle
usually covers a whole cluster anyway. If someone needs different settings per
backend, that's the time to give backends their own blocks.

**`mode` means what libpq's `sslmode` means**, with pgpilot as the client:

- `disable`: never send SSLRequest.
- `prefer`: send SSLRequest; on `N`, carry on in cleartext on the same
  connection. The cert isn't checked.
- `require`: TLS or fail. The cert isn't checked.
- `verify-ca`: TLS, and the cert has to chain to `root_cert_file`. The host
  name isn't checked.
- `verify-full`: TLS, the chain is checked, and the cert has to name the host
  (`server_name`, or the host part of the backend address).

libpq's `allow` (cleartext first, TLS only if the server insists) is left out.
It's almost never what anyone wants and needs a reconnect path.

**The default is `prefer`, the same as libpq.** A config that worked before
keeps working: a server with `ssl=off` answers `N` and pgpilot carries on in
cleartext, while a server that offers TLS (RDS, most managed services, any
Postgres with a cert) now gets it without a config change. To be plain about
it: **`prefer` and `require` don't stop a man in the middle.** Neither checks
the cert, so anyone on the path can present their own and read everything,
and under `prefer` they can just answer `N` and get cleartext. They protect
against passive sniffing and nothing else. Anything that crosses a network
you don't fully control should run `verify-full`, which is what the README
recommends and what the integration suite runs. We didn't make `verify-full`
the default because it can't work without knowing which CA to trust, so it
would break every existing config on upgrade.

Unlike libpq, `prefer` only falls back on `N`. libpq also retries in cleartext
when the handshake fails after `S`. A server that said `S` speaks TLS, so a
failed handshake means a bad cert, a version mismatch or something in the
way, and retrying in cleartext would hide that and make a downgrade easier.

**Settings are checked and loaded once, at config load**, the same way the
client side does it:

- `root_cert_file` is a PEM bundle. With `verify-ca` or `verify-full` and no
  file, the system pool is used (the container image has one, but it doesn't
  include private or cloud-specific CAs like RDS's).
- `root_cert_file` with `prefer` or `require` is an error, because it would do
  nothing. libpq quietly turns `require` into `verify-ca` when it finds a root
  cert, which surprises people; we say so and point at `verify-ca` instead.
- Any file setting or `server_name` with `disable` is an error for the same
  reason.
- `cert_file` and `key_file` go together, are loaded once, and a key that
  doesn't match the cert fails the load. They're for `clientcert=verify-ca`
  or `cert` auth in `pg_hba.conf`. SCRAM still runs on top.
- `min_version` is `1.2` (default) or `1.3`, checked by the same
  `tlsconf.ParseVersion` the client side uses.
- `verify-full` without `server_name` needs a host in every backend address,
  and an address like `:5432` fails the load.

A bad file fails startup, and fails a SIGHUP reload without changing
anything.

**The handshake.** `backend.Dialer.Connect` writes SSLRequest on the raw TCP
socket and reads the answer straight off it, with no buffered reader in
between. The read goes into a 16-byte array, so it can tell when the server
sent more than the one byte it should have. On `S` it checks that nothing else
arrived, and fails the connection if something did, which is what libpq 14.1+
does about CVE-2021-23222. Then it runs `tls.Client` with a fresh `tls.Config`
for that one connection. On `N` it carries on in cleartext under `prefer` and
fails in every other mode. Any other answer fails (an `E` gets a note that the
server may be too old or not Postgres).

Since nothing is buffered, bytes that arrive after that first read land in the
TLS handshake. They aren't part of anything the server signed, so the
handshake fails. Both cases are tested: extra bytes in the same packet as `S`
fail with the CVE message, and extra bytes a moment later fail the handshake.

The client sends ALPN `postgresql`, as libpq 17 does. Older servers ignore it.
Session resumption is off, so every connection does a full handshake and
checks the chain against whatever CA is current. Backend connections are
pooled and long lived, so this costs very little.

**`verify-ca`.** Go has no switch for "check the chain but not the name". So
`verify-ca` sets `InsecureSkipVerify` (which turns off Go's whole check) and
adds a `VerifyConnection` hook that does the chain part itself: it verifies
the leaf against the root pool, with the rest of the server's chain as
intermediates and `ServerAuth` as the required key usage, and no `DNSName`.
Tests cover both directions: a cert from the right CA with the wrong host name
passes, a cert from another CA fails, and a cert from the right CA that isn't
a server cert fails.

**`verify-full`** is Go's normal verification with `ServerName` set to
`server_name`, or else to the host part of the backend address. An IP address
matches IP SANs. `server_name` is also what goes in SNI (in `require` and
`prefer` too), which helps when backends are dialed by IP or sit behind
something that routes on SNI. Since one `server_name` covers every backend,
it only makes sense when one cert covers them all; otherwise leave it empty
and dial each backend by the name in its cert.

**Every dial goes through one `backend.Dialer`.** It's the only code in the
binary that opens a network connection:

- `backend.NewManager` takes a `*Dialer` and panics without one. The package
  level `backend.Dial` is gone, so there's no cleartext shortcut to reach for.
  Pooled connections cover sessions, routed reads and writes, fence queries
  (they run on the held connection), transaction pooling and failover redials,
  since all of them go through `Manager.AcquireAt`.
- The health poller's dialer, built in `cmd/pgpilot`, calls the same Dialer.
  That's the role and lag probe.
- `Dialer.Connect` does TCP plus TLS negotiation and stops before the startup
  packet. Phase 16 has to send CancelRequest through it, so a cancel goes the
  same way the session did. Postgres accepts a CancelRequest after SSLRequest,
  and sending it in cleartext to a TLS backend would leak the cancel key to
  anyone watching.

Two tests hold this in place. One walks the import graph from `cmd/pgpilot`
and fails if any file other than `internal/backend/dial.go` uses `net.Dial`,
`net.Dialer`, `tls.Dial`, `tls.Client`, or imports pgx's connection packages,
`database/sql` or `lib/pq`. The other wires the manager and health poller
exactly as `main` does against fake backends that refuse a cleartext startup
packet, and checks every connection they saw was TLS. Pointing the health
poller at a plain dialer makes it fail.

**Reload.** `config.Load` builds an immutable `tlsconf.ClientConfig` from the
files. The Dialer reads the current one from an atomic pointer on every dial,
and SIGHUP swaps it before the replica set moves, so a new replica is dialed
with the new settings. A rotated root CA, a new client cert or a new
`min_version` applies to the next backend connection. That includes a change
of `mode`, unlike the client side, where a mode change needs a restart. The
client-side problem was pairing new settings with an old mode (a client CA
in service while cleartext clients still get in). Here each backend
connection is dialed wholly under one snapshot, so no connection ever runs
half old and half new.

What a reload doesn't do is touch connections already open. Pooled
connections and the health poller's connection keep the session they
negotiated until they're closed: idle ones after `pool.idle_timeout`, busy
ones when they hit an error or get discarded, the poller's when a poll fails.
On a busy pool that can take a while. If you tighten the mode (say `prefer`
to `verify-full`) and need every connection on the new rules right away,
restart pgpilot. The reload logs the mode change.

**Deadlines and close.** The relays unblock each other by setting deadlines
on the backend connection, and sometimes reuse it after a read deadline fired.
`tls.Conn` passes deadlines to the TCP connection. A read timeout on a
`tls.Conn` isn't fatal: Go keeps any partial record and the next read picks up
where it left off, so interrupt-then-reuse works. A write timeout is fatal for
a `tls.Conn`, but the relays already discard a backend after interrupting a
write. A unit test covers the read case directly, and a proxy test runs
sessions back to back on one pooled TLS backend in both pool modes.

Close is different from the client side. ADR 0015 drops the TCP connection
without sending close_notify, because the relay closes clients to unblock
them. Backend connections are only closed once nothing is using them, and
Postgres logs "could not receive data from client: Connection reset by peer"
for every connection that ends without close_notify. So a backend `Close`
sends close_notify, but gives it at most 100ms before closing the TCP
connection underneath. On a healthy socket the alert goes out at once. On one
whose send buffer is full because the backend stopped reading, `tls.Conn`
would otherwise wait five seconds. Tested both ways.

**Metrics and logs.** `pgpilot_backend_connections_total{backend, tls}` counts
backend connections by negotiated version (`TLS 1.3`), or `none` for
cleartext. Under `prefer`, a nonzero `tls="none"` is how you find a backend
that isn't doing TLS. `pgpilot_backend_tls_failures_total{backend}` counts
connections that failed negotiation: TLS refused when the mode needs it, a bad
answer to SSLRequest, extra bytes after `S`, or a failed handshake or cert
check. The debug log has the version, cipher, mode and server name for every
TLS backend connection.

**SCRAM channel binding isn't done yet.** pgpilot authenticates to backends
with plain `SCRAM-SHA-256` and sends the gs2 header `n,,`, which Postgres
accepts over TLS. `SCRAM-SHA-256-PLUS` would need:

- the `tls-server-end-point` binding data: a hash of the backend's leaf cert
  (from `ConnectionState().PeerCertificates[0]`), using the cert's signature
  hash, or SHA-256 when that's MD5 or SHA-1;
- the gs2 header `p=tls-server-end-point,,` in client-first, and `c=` in
  client-final carrying that header plus the binding data, base64 encoded;
- picking `-PLUS` when the server offers it over TLS, plus a setting like
  libpq's `channel_binding` (`prefer`/`require`) so an operator can insist on
  it. With `require`, cleartext and non-PLUS servers would have to be refused.

Postgres always offers plain `SCRAM-SHA-256` alongside `-PLUS`, so this only
matters behind something that offers just `-PLUS`. If a backend does that,
the error says so: the server only offers `SCRAM-SHA-256-PLUS`, pgpilot
doesn't do channel binding to backends yet, and the role needs plain
`SCRAM-SHA-256` allowed.

**Direct TLS (`sslnegotiation=direct`) to backends is skipped.** It saves one
round trip per new backend connection, which pooling already makes rare. It
needs PostgreSQL 17 on every backend, and falling back for older ones means a
second dial. It can be a `negotiation` setting later if someone needs it.

**The dev cluster serves TLS.** The primary's entrypoint makes a throwaway CA
and one server cert (names `primary`, `replica1`, `replica2`, `localhost`,
`127.0.0.1`) with openssl on first start, keeps them in a `certs` volume the
replicas mount read-only, and deletes the CA key. Nothing is checked in. An
init script adds `pgpilot_tls`, a role `pg_hba.conf` only lets in over
`hostssl`. The whole integration suite dials the cluster with `verify-full`
against that CA, a test checks `pg_stat_ssl` through the proxy for both
roles, and another checks that `pgpilot_tls` can't get in with
`backend_tls.mode` set to `disable`.

## Consequences

- pgpilot works against RDS (use `verify-full` with the RDS CA bundle) and
  other managed Postgres that require TLS.
- On upgrade, backends that offer TLS start getting it under the default
  `prefer`. Backends with `ssl=off` cost one extra round trip per new
  connection for the `N`.
- `backend.NewManager` takes a `*Dialer`, and `backend.Dial` is now
  `(*Dialer).Dial`. Tests that need a plain connection use
  `backend.NewDialer(backend.DialerConfig{})`.
- `internal/pgtest` is a small fake Postgres that speaks SSLRequest, for unit
  tests of anything that dials.
- Phase 16 sends CancelRequest through `Dialer.Connect`, and the dial-path
  test fails if it doesn't.

### Alternatives we turned down

- **Default `verify-full`.** The safe choice on paper, but it can't work
  without a CA bundle, so every existing config would fail on upgrade. libpq
  settled on `prefer` for the same reason.
- **Default `require`.** Breaks every backend with `ssl=off`, which is most
  local and dev setups, without adding any protection against an active
  attacker.
- **Per-backend overrides.** See above. Worth doing when backends become
  blocks in the config.
- **`GetClientCertificate` for reloads.** It only covers the client cert. A
  fresh `tls.Config` per dial from an atomic snapshot covers roots, version and
  mode too, and is simpler.
- **libpq's cleartext retry after a failed handshake under `prefer`.**
  Hides real problems and makes a downgrade easier.
- **Treating `require` plus `root_cert_file` as `verify-ca`, like libpq.**
  Too surprising. The config now says what it does.
