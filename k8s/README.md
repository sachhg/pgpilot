# Deploying pgpilot on Kubernetes

These manifests run pgpilot in front of an **existing** Postgres primary and its
replicas. pgpilot does not manage the databases; it proxies to them.

## The image

[`deployment.yaml`](deployment.yaml) pulls `ghcr.io/sachhg/pgpilot:0.2.0`, the
multi-arch (amd64 and arm64) image built by the release workflow. There's
nothing to build. To pin by digest or move to a newer release, change the
`image:` line.

If you'd rather build your own, from the repo root:

```sh
docker build -t <registry>/pgpilot:<tag> --build-arg VERSION=<tag> .
docker push <registry>/pgpilot:<tag>
```

and point `image:` at it.

## Configure

pgpilot reads a single JSON config. That config carries user passwords, so
the whole file is a **Secret** (not a ConfigMap), mounted read-only at
`/etc/pgpilot/pgpilot.json`. Edit [`secret.yaml`](secret.yaml):

- point `primary` and `replicas` at your Postgres Services;
- replace the `CHANGE_ME` password;
- adjust `fencing.mode` (`strict` for read-your-writes) and `routing.policy`.

Manage this Secret with your real secret tooling (sealed-secrets, SOPS, an
external secrets operator). Don't commit credentials.

## TLS

pgpilot can run TLS with clients. Put the cert and key in a TLS Secret (or let
cert-manager write one):

```sh
kubectl -n pgpilot create secret tls pgpilot-tls --cert=server.crt --key=server.key
```

[`deployment.yaml`](deployment.yaml) already mounts `pgpilot-tls` at
`/etc/pgpilot-tls` (it's marked optional, so the pod starts without it). Then
add a `tls` section to the config in [`secret.yaml`](secret.yaml):

```json
"tls": {
  "mode": "require",
  "cert_file": "/etc/pgpilot-tls/tls.crt",
  "key_file": "/etc/pgpilot-tls/tls.key"
}
```

`require` turns away clients that don't use TLS; `allow` takes both. For
`sslmode=verify-full`, the cert has to name the host clients connect to, for
example `pgpilot.pgpilot.svc.cluster.local`. For mutual TLS, add the client CA
to the Secret (as `ca.crt`) and set `"client_ca_file":
"/etc/pgpilot-tls/ca.crt"`. That needs `"mode": "require"`; pgpilot won't
start with a client CA in `allow` mode.

To rotate the cert, update the Secret, wait for the kubelet to refresh the
mounted files (up to a minute or so), and send pgpilot `SIGHUP`. It picks up
the new cert for new connections without dropping the old ones. If the new
files don't load, it keeps the old cert and logs a warning. The image is
distroless, so there's no `kill` inside it: send the signal from an ephemeral
debug container that targets the `pgpilot` container and runs as the same
user (65532), or roll the Deployment if dropping sessions is fine.

## TLS to the database

By default (`backend_tls.mode` `prefer`) pgpilot uses TLS with any database
that offers it, but doesn't check the cert, so it doesn't stop a man in the
middle. To check it, put the database's CA bundle in a ConfigMap:

```sh
kubectl -n pgpilot create configmap pgpilot-backend-ca --from-file=ca.pem=backend-ca.pem
```

[`deployment.yaml`](deployment.yaml) mounts `pgpilot-backend-ca` at
`/etc/pgpilot-backend-ca` (optional, like the client TLS Secret). Then set
`backend_tls` in the config:

```json
"backend_tls": {
  "mode": "verify-full",
  "root_cert_file": "/etc/pgpilot-backend-ca/ca.pem"
}
```

`verify-full` checks the cert names the host in each backend address, so use
the names the database's cert was issued for (for RDS, the instance
endpoint). For RDS, the bundle is
`https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem`. If the
database wants a client cert too, mount a TLS Secret the same way and set
`backend_tls.cert_file` and `key_file`.

`SIGHUP` reloads the bundle (and the client cert) for new backend
connections, the same way as the client cert above. Pooled connections
dialed under the old settings are replaced as they come free.

## Apply

```sh
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/secret.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
```

Clients then connect to `pgpilot.pgpilot.svc.cluster.local:5432`.

## What the manifests set

- **Deployment**: two replicas; the config Secret, the optional
  `pgpilot-tls` Secret and the optional `pgpilot-backend-ca` ConfigMap
  mounted read-only; a
  liveness probe on the TCP listener and a readiness probe on `/metrics`;
  a locked-down security context (non-root, read-only root filesystem, all
  capabilities dropped, `RuntimeDefault` seccomp); and CPU/memory
  requests and limits.
- **Service**: `5432` for clients (to the proxy's `6432`) and `9090` for
  metrics.

## Metrics

The pod template has `prometheus.io/scrape` annotations, so an annotation-based
Prometheus setup picks it up automatically. If you use the Prometheus Operator,
add a `ServiceMonitor` that selects `app.kubernetes.io/name: pgpilot` on the
`metrics` port instead. Import the dashboard from
[`grafana/pgpilot-dashboard.json`](../grafana/pgpilot-dashboard.json).

## Notes

- Reloading the replica set: `SIGHUP` makes pgpilot re-read its config. Update
  the Secret and send the signal (from a debug container, as in the TLS
  section), or roll the Deployment.
- The liveness probe opens a TCP connection and closes it, so each probe logs
  a `connection closed before startup` warning (every 10 seconds per pod).
  It isn't counted as a session. Filter that message out of alerts, or
  lengthen `periodSeconds` if it's too noisy.
- With `backend_tls` on `prefer` or `require`, the backend traffic is
  encrypted but the database's cert isn't checked. Use `verify-full` (see
  above) unless that traffic stays on a network you trust.
