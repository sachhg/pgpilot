#!/usr/bin/env bash
# Makes a throwaway CA and a server cert for the dev cluster, so the primary
# and the replicas serve TLS and the integration tests can check pgpilot's
# backend TLS against real Postgres.
#
# TEST ONLY. Nothing here is meant for a real deployment: the CA lives just
# long enough to sign one cert and its key is deleted right after. The cert
# names every host the cluster is reached by (the compose service names, plus
# localhost and 127.0.0.1 for the published ports), so verify-full works from
# both inside the compose network and the host.
#
# It writes into $CERT_DIR (default /certs), a named volume the replicas
# mount read-only, and does nothing if the files are already there.
set -Eeuo pipefail

dir="${CERT_DIR:-/certs}"
if [ -s "$dir/ca.crt" ] && [ -s "$dir/server.crt" ] && [ -s "$dir/server.key" ]; then
	echo "certs: already in $dir"
	exit 0
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
	-subj "/CN=pgpilot dev cluster test CA" \
	-addext "basicConstraints=critical,CA:TRUE" \
	-addext "keyUsage=critical,keyCertSign,cRLSign" \
	-keyout "$work/ca.key" -out "$work/ca.crt" 2>/dev/null

openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
	-subj "/CN=pgpilot dev cluster" \
	-keyout "$work/server.key" -out "$work/server.csr" 2>/dev/null

cat >"$work/ext.cnf" <<-'EXT'
	basicConstraints=critical,CA:FALSE
	keyUsage=critical,digitalSignature
	extendedKeyUsage=serverAuth
	subjectAltName=DNS:primary,DNS:replica1,DNS:replica2,DNS:localhost,IP:127.0.0.1
EXT

openssl x509 -req -in "$work/server.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" \
	-CAcreateserial -days 3650 -extfile "$work/ext.cnf" -out "$work/server.crt" 2>/dev/null

mkdir -p "$dir"
# Postgres refuses a key that isn't owned by it (or root) or that others can read.
install -o postgres -g postgres -m 0644 "$work/ca.crt" "$work/server.crt" "$dir/"
install -o postgres -g postgres -m 0600 "$work/server.key" "$dir/"
echo "certs: wrote a test CA and server cert to $dir"
