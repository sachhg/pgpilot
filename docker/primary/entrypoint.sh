#!/usr/bin/env bash
# Entrypoint for the primary: make the dev cluster's test certs (once per
# fresh volume), then hand off to the stock postgres entrypoint.
set -Eeuo pipefail

/usr/local/bin/gen-certs.sh
exec docker-entrypoint.sh "$@"
