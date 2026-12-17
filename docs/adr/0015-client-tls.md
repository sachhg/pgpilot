# 15. TLS between clients and pgpilot

Date: 2026-12-16

## Status

Accepted. Replaces the TLS part of
[ADR 0002](0002-transparent-proxy-ssl-refusal.md), which refused every
SSLRequest with `N`.

## Context

pgpilot answered every SSLRequest and GSSENCRequest with `N`. That kept the
early phases simple, but it means a client with `sslmode=require` or stricter
can't connect at all, and plenty of managed environments and drivers default to
requiring TLS. Since ADR 0004 pgpilot terminates authentication itself, so it
can't pass TLS through to the backend either. It has to terminate TLS.

A few things shape how:

- Postgres negotiates TLS in band. The client sends an 8-byte SSLRequest, the
  server answers one byte (`S` or `N`), and after `S` the TLS handshake runs on
  the same socket. PostgreSQL 17 added a second way in, `sslnegotiation=direct`,
  where the client opens with a TLS ClientHello right away and uses ALPN
  `postgresql` to say what it's speaking.
- Operators rotate certificates, often from cert-manager or a similar tool that
  rewrites files on disk. A restart to pick up a new cert drops every session.
- Clients disagree on what they encrypt. libpq before 17 and pgx send
  CancelRequest in cleartext on its own connection, even when the session itself
  runs TLS.

## Decision

**Terminate TLS at pgpilot with crypto/tls, configured by a `tls` section.**
`cert_file` and `key_file` hold the server cert, `client_ca_file` turns on
mutual TLS, and `min_version` is `1.2` (default) or `1.3`. `mode` picks the
policy:

- `disable`: the old behavior. Every SSLRequest gets `N`.
- `allow`: TLS for clients that ask for it, cleartext for the rest. Adding a
  cert is enough to turn this on without breaking clients that use
  `sslmode=disable`.
- `require`: a cleartext StartupMessage gets `FATAL 28000` before any auth
  exchange, so no password-derived material crosses the wire in the clear.

Left empty, `mode` is `require` when `client_ca_file` is set, `allow` when any
other TLS setting is, and `disable` when none is. An explicit `allow` with a
`client_ca_file` is an error, because cleartext clients would walk around the
cert check. A TLS setting without a cert (say `key_file` on its own) is an
error too, instead of quietly leaving TLS off, and `min_version` is checked
even with TLS off.

Loading the config builds the server `tls.Config` from the files, so a missing
file, a key that doesn't match the cert, or `allow`/`require` without a cert
fails at startup and fails a SIGHUP reload instead of failing on the first
client. The proxy fails closed as well: `proxy.New` returns an error when the
config asks for `allow` or `require` and no TLS config was handed in.

With `client_ca_file` set, every client must present a cert signed by that CA
(`RequireAndVerifyClientCert`). The cert doesn't replace SCRAM, and its name
isn't mapped to a user. Session tickets are off in this case. A resumed
session skips the client cert check, and whether a ticket issued before a CA
rotation still resumes afterward depends on the Go version, so every
handshake is a full one instead.

**Bound startup with `authentication_timeout`.** Like the Postgres setting of
the same name, it defaults to 60s and covers everything up to
AuthenticationOk: the TLS handshake (direct or after `S`), the StartupMessage
and SCRAM. It's a deadline on the TCP connection, so it reaches through TLS,
and it's cleared once the client is authenticated. A client that stalls is
dropped without a message, as Postgres does.

**Negotiate the way Postgres does.** SSLRequest gets `S`, the handshake runs on
the socket, and the real StartupMessage is read over TLS. GSSENCRequest still
gets `N`. A client gets one SSLRequest and one GSSENCRequest, and none once TLS
is up. More than that gets the same `0A000 unsupported frontend protocol
1234.5679` Postgres sends, and the connection is dropped. A client that sends
its StartupMessage in cleartext after `S` fails the handshake and is dropped.
pgpilot reads startup packets straight off the socket with no buffering, so
bytes pipelined behind an SSLRequest can't sneak in ahead of the handshake
(the problem behind CVE-2021-23214).

**Support direct TLS.** It's cheap to spot: the first byte of a startup packet
is the top byte of a length capped at 10000, so it's always zero, while a TLS
handshake record starts with 0x16. pgpilot reads one byte, and on 0x16 hands
it back to the TLS handshake through a small wrapper. Like PostgreSQL 17, a
direct connection has to negotiate ALPN `postgresql`, or it's dropped after
the handshake. On the SSLRequest path a client that offers no ALPN is fine
(older libpq doesn't), and one that offers only something else fails the
handshake, which is also what Postgres does.

**Reload certificates in place.** `internal/tlsconf` keeps the server
`tls.Config` behind an atomic pointer. The proxy gets a config whose
`GetConfigForClient` returns the current one, so every handshake sees the
latest cert, key, CA and min version. SIGHUP already re-read the config to
reconfigure replicas; it now also reloads TLS. The reload is all or nothing:
`config.Load` reads and checks every file and builds the `tls.Config`, and the
reload swaps in that exact object, TLS first, then the replica set. Nothing
after Load can fail, so a reload that doesn't load changes nothing and keeps
the old cert. Changing the mode still needs a restart, since going from
`disable` to `allow` would need a cert the proxy never loaded, and that case
isn't worth the extra plumbing. A reload whose config resolves to a different
mode is turned down whole, backends included, with an error asking for a
restart. Applying the rest would pair new TLS settings with the old mode:
adding `client_ca_file` to a process running `allow` resolves to `require`,
and swapping in the client CA while the proxy still takes cleartext under
`allow` is exactly the hole the `allow` plus client CA check closes at
startup. `authentication_timeout` is read per connection, so a reload changes
it for the next client.

**Accept cleartext cancels in `require` mode.** A CancelRequest is read like
any other startup packet, over TLS or not, and it's checked before the
`require` rule. Turning away cleartext cancels would break cancellation for
pgx and older libpq. (Phase 16 forwards them to the backend; see
[ADR 0017](0017-cancel-requests.md).)

That means a cleartext CancelRequest also skips mTLS: it never goes through a
handshake, so no client cert is checked. The cancel key in BackendKeyData is
the only thing standing between anyone who can reach the port and a cancel.
Phase 16 has to treat it that way: make the key unguessable (it comes from
crypto/rand today), compare it in constant time, and only ever cancel the
backend query of the session that key was handed to.

**Close a TLS client without close_notify.** The relay closes the client
connection to unblock goroutines stuck reading or writing it.
`tls.Conn.Close` writes a close_notify alert first and gives that write up to
five seconds, which is five seconds of stalled shutdown for a client that has
stopped reading. The TLS client conn's `Close` drops the TCP connection
directly instead. Every Postgres message carries its own length, so the alert
tells a client nothing it needs.

**Fix SCRAM for libpq over TLS.** When the connection is encrypted and the
server only offers `SCRAM-SHA-256`, libpq sends the gs2 flag `y` ("I could do
channel binding, but you don't offer it") and echoes `y,,` in client-final.
The SCRAM server used to insist on `n,,`. It now takes exactly `n,,` or `y,,`
(no authzid, which Postgres doesn't support either) and checks `c=` against
the header the client sent. `scram.NewServer` takes a flag saying whether
`SCRAM-SHA-256-PLUS` was advertised, and turns down `y` when it was, since
that means the offer was stripped on the way. pgpilot doesn't offer -PLUS
yet, so the flag is false.

## Consequences

- `sslmode=require`, `verify-ca` and `verify-full` work against pgpilot. For
  `verify-full` the cert has to name the host clients connect to.
- Startup and the handshake now stop on shutdown and after
  `authentication_timeout`. Before this, a client that connected and went
  quiet held up `Serve` until it left.
- `pgpilot_client_tls_sessions_total{version}` counts sessions by negotiated
  version, and `pgpilot_client_tls_handshake_failures_total` counts handshakes
  that failed, which includes clients turned away for a bad or missing cert. The
  debug log records the version, cipher and client cert subject per session.
- The backend side is still cleartext. Phase 18 adds TLS from pgpilot to
  Postgres and can reuse `tlsconf` (key pair and CA loading, version parsing,
  the ALPN constant). Offering `SCRAM-SHA-256-PLUS` to clients would need the
  server cert's hash (`tls-server-end-point`) and is left for later.

### Alternatives we turned down

- **TLS at a sidecar or the mesh.** It works today, but the proxy then can't
  tell a TLS client from a cleartext one, so there's no `require`, and
  `sslmode=verify-full` needs the sidecar to speak the Postgres SSLRequest
  dance, which most generic TLS terminators don't.
- **Restart to rotate certs.** Simple, but it drops every session, and pgpilot
  already has a reload signal.
- **Watching the cert files for changes.** It's tempting, but it needs a
  filesystem watcher (a new dependency or a polling loop), and secret mounts
  in Kubernetes swap files through symlinks that watchers handle unevenly.
  SIGHUP is explicit and matches how replicas already reload.
- **Treating direct TLS as unsupported.** Detecting it costs one byte read, and
  PostgreSQL 17 clients can use it to save a round trip.
