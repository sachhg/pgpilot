#!/usr/bin/env bash
# Benchmark driver: compares a direct backend connection, pgbouncer, and pgpilot
# (strict and relaxed fencing) on a read-only and a read-heavy mixed workload,
# in three pgx exec modes, plus one TLS scenario. Then it renders a results
# table and charts.
#
# Scenarios (name, pgx exec mode, write ratio):
#   readonly, mixed                  simple protocol, the v0.1.0 scenarios
#   readonly-unnamed, mixed-unnamed  extended protocol, unnamed statement (exec)
#   readonly-named, mixed-named      extended protocol, named statements
#                                    (cache-statement, pgx's default)
#   readonly-named-tls               like readonly-named, with TLS on every hop:
#                                    client to pgpilot and pgpilot to the
#                                    backends in verify-full, against direct
#                                    with verify-full. pgbouncer sits this out.
#
# Every cell runs RUNS times. The rounds are interleaved (round 1 of every
# cell, then round 2, ...) so a slow stretch on the laptop doesn't land on one
# target. Each measured run follows a short warmup. benchreport reports the
# median of the runs.
#
# Prerequisites: `make up` (the cluster) and `make bench-up` (pgbouncer).
# Tunables (env): DURATION, CONNS, ROWS, WRITE_RATIO, RUNS.
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION="${DURATION:-20s}"
CONNS="${CONNS:-16}"
ROWS="${ROWS:-100000}"
WRITE_RATIO="${WRITE_RATIO:-0.2}"
RUNS="${RUNS:-3}"

RESULTS="bench/results"
TMP="$(mktemp -d)"
trap 'kill ${PIDS:-} 2>/dev/null || true; rm -rf "$TMP"' EXIT

mkdir -p "$RESULTS"
rm -f "$RESULTS"/*.json "$RESULTS"/*.svg "$RESULTS/results.md"

echo "== building loadgen and pgpilot =="
go build -o bin/loadgen ./cmd/loadgen
go build -o bin/pgpilot ./cmd/pgpilot
go build -o bin/benchreport ./cmd/benchreport

# TLS material. The dev cluster's test CA signed a server cert that names
# localhost and 127.0.0.1, so pgpilot serves clients with that same cert and
# one CA file verifies both hops. Test certs only.
mkdir -p "$TMP/tls"
docker exec pgpilot-primary cat /certs/ca.crt >"$TMP/tls/ca.crt"
docker exec pgpilot-primary cat /certs/server.crt >"$TMP/tls/server.crt"
docker exec pgpilot-primary cat /certs/server.key >"$TMP/tls/server.key"
chmod 600 "$TMP/tls/server.key"
CA="$TMP/tls/ca.crt"

DIRECT="postgres://pgpilot:pgpilot@127.0.0.1:55432/pgpilot?sslmode=disable"
PGBOUNCER="postgres://pgpilot:pgpilot@127.0.0.1:6433/pgpilot?sslmode=disable"
PGPILOT_STRICT="postgres://pgpilot:pgpilot@127.0.0.1:6432/pgpilot?sslmode=disable"
PGPILOT_RELAXED="postgres://pgpilot:pgpilot@127.0.0.1:6434/pgpilot?sslmode=disable"
DIRECT_TLS="postgres://pgpilot:pgpilot@127.0.0.1:55432/pgpilot?sslmode=verify-full&sslrootcert=$CA"
PGPILOT_TLS="postgres://pgpilot:pgpilot@127.0.0.1:6435/pgpilot?sslmode=verify-full&sslrootcert=$CA"
METRICS_STRICT="http://127.0.0.1:9090/metrics"
METRICS_RELAXED="http://127.0.0.1:9091/metrics"
METRICS_TLS="http://127.0.0.1:9092/metrics"

# Three pgpilot instances against the same cluster: strict and relaxed fencing
# in cleartext, and strict with TLS on both sides. The cluster serves TLS, so
# the cleartext ones turn backend TLS off (its default is prefer) to match the
# direct and pgbouncer targets, which connect with sslmode=disable.
# gen_config <name> <listen port> <metrics port> <fencing mode> <tls json>
gen_config() {
  local name="$1" listen="$2" metrics="$3" mode="$4" tls="$5"
  cat >"$TMP/pgpilot-$name.json" <<EOF
{
  "listen": "127.0.0.1:$listen",
  "primary": "127.0.0.1:55432",
  "replicas": ["127.0.0.1:55433", "127.0.0.1:55434"],
  "users": [{"name": "pgpilot", "password": "pgpilot"}],
  "pool": {"mode": "transaction", "max_size": 24, "acquire_timeout": "5s", "idle_timeout": "2s"},
  "fencing": {"mode": "$mode", "bounded_ms": 100},
  "routing": {"policy": "least-in-flight"},
  "observability": {"metrics_addr": "127.0.0.1:$metrics"},
  $tls
}
EOF
}
NO_TLS='"backend_tls": {"mode": "disable"}'
BOTH_TLS='"tls": {"mode": "require", "cert_file": "'"$TMP"'/tls/server.crt", "key_file": "'"$TMP"'/tls/server.key"},
  "backend_tls": {"mode": "verify-full", "root_cert_file": "'"$CA"'"}'
gen_config strict  6432 9090 strict  "$NO_TLS"
gen_config relaxed 6434 9091 relaxed "$NO_TLS"
gen_config tls     6435 9092 strict  "$BOTH_TLS"

echo "== starting pgpilot (strict :6432, relaxed :6434, strict+tls :6435) =="
PIDS=""
for name in strict relaxed tls; do
  ./bin/pgpilot -config "$TMP/pgpilot-$name.json" -log-level warn >"$TMP/$name.log" 2>&1 &
  PIDS="$PIDS $!"
done

# Wait for every metrics endpoint to answer.
for url in "$METRICS_STRICT" "$METRICS_RELAXED" "$METRICS_TLS"; do
  for _ in $(seq 1 50); do
    if curl -sf -o /dev/null "$url"; then break; fi
    sleep 0.2
  done
  curl -sf -o /dev/null "$url" || { echo "pgpilot at $url didn't come up"; cat "$TMP"/*.log; exit 1; }
done

echo "== seeding $ROWS rows =="
./bin/loadgen -conn "$DIRECT" -mode setup -rows "$ROWS"

# run <round> <scenario> <target-label> <conn> <exec-mode> <write-ratio> [metrics-url]
run() {
  local round="$1" scenario="$2" label="$3" conn="$4" mode="$5" wr="$6" metrics="${7:-}"
  echo "-- round $round: $scenario / $label (exec-mode=$mode write-ratio=$wr) --"
  # Warm the pools, the statement caches and (for pgpilot) the routing policy
  # before measuring.
  ./bin/loadgen -conn "$conn" -target "$label" -duration 2s -conns "$CONNS" \
    -exec-mode "$mode" -write-ratio "$wr" -rows "$ROWS" >/dev/null 2>&1 || true
  ./bin/loadgen -conn "$conn" -target "$label" -duration "$DURATION" -conns "$CONNS" \
    -exec-mode "$mode" -write-ratio "$wr" -rows "$ROWS" ${metrics:+-metrics-url "$metrics"} \
    -json >"$RESULTS/${scenario}__${label}__r${round}.json"
  # Let idle backend connections drain before the next target so a long-lived
  # pgpilot/pgbouncer pool does not starve the primary's connection slots.
  sleep 3
}

# scenario <round> <name> <exec-mode> <write-ratio>: every target, one run.
scenario() {
  local round="$1" name="$2" mode="$3" wr="$4"
  run "$round" "$name" direct          "$DIRECT"          "$mode" "$wr"
  run "$round" "$name" pgbouncer       "$PGBOUNCER"       "$mode" "$wr"
  run "$round" "$name" pgpilot-strict  "$PGPILOT_STRICT"  "$mode" "$wr" "$METRICS_STRICT"
  run "$round" "$name" pgpilot-relaxed "$PGPILOT_RELAXED" "$mode" "$wr" "$METRICS_RELAXED"
}

for round in $(seq 1 "$RUNS"); do
  echo "== round $round of $RUNS =="
  scenario "$round" readonly         simple          0
  scenario "$round" mixed            simple          "$WRITE_RATIO"
  scenario "$round" readonly-unnamed exec            0
  scenario "$round" mixed-unnamed    exec            "$WRITE_RATIO"
  scenario "$round" readonly-named   cache-statement 0
  scenario "$round" mixed-named      cache-statement "$WRITE_RATIO"
  run "$round" readonly-named-tls direct         "$DIRECT_TLS"  cache-statement 0
  run "$round" readonly-named-tls pgpilot-strict "$PGPILOT_TLS" cache-statement 0 "$METRICS_TLS"
done

# Where pgpilot sent things over the whole loadgen run, per instance. A
# "pinned" or "extended" count here would mean a scenario wasn't routed the way
# its name says.
{
  for pair in "strict $METRICS_STRICT" "relaxed $METRICS_RELAXED" "tls $METRICS_TLS"; do
    set -- $pair
    echo "# pgpilot-$1"
    curl -sf "$2" | grep '^pgpilot_routing_decisions_total' || echo "(no metrics)"
    echo
  done
} >"$RESULTS/routing.txt"

echo "== pgbench (TPC-B, write-heavy) baseline =="
# Standard pgbench, run from the primary container against each target's host
# port. TPC-B is write-heavy, so it mostly exercises the primary path and proxy
# overhead; the custom generator above covers the read-routing story. pgbench
# uses the simple protocol by default, like the v0.1.0 run.
DURATION_SECS="${DURATION%s}"
PGBENCH="docker exec -e PGPASSWORD=pgpilot pgpilot-primary pgbench -h host.docker.internal -U pgpilot"
echo "-- initializing pgbench (scale 10) --"
$PGBENCH -p 55432 -i -s 10 -q pgpilot >/dev/null 2>&1

# median: the middle line of numbers on stdin (the lower middle for an even
# count), or n/a if there are none.
median() {
  sort -n | awk '{v[NR]=$1} END {if (NR == 0) print "n/a"; else print v[int((NR+1)/2)]}'
}

pgbench_run() {
  local round="$1" label="$2" port="$3"
  echo "-- round $round: pgbench / $label --"
  local out tps lat
  out="$($PGBENCH -p "$port" -c "$CONNS" -T "$DURATION_SECS" -n pgpilot 2>&1)"
  tps="$(echo "$out" | awk '/tps =/{printf "%.0f", $3}')"
  lat="$(echo "$out" | awk '/latency average/{print $4}')"
  echo "${tps:-}" >>"$TMP/pgbench-$label.tps"
  echo "${lat:-}" >>"$TMP/pgbench-$label.lat"
  sleep 3
}
for round in $(seq 1 "$RUNS"); do
  pgbench_run "$round" direct         55432
  pgbench_run "$round" pgbouncer      6433
  pgbench_run "$round" pgpilot-strict 6432
done

{
  echo "# pgbench (TPC-B, write-heavy) baseline"
  echo
  echo "Median of $RUNS runs."
  echo
  echo "| target | tps | latency avg |"
  echo "| --- | ---: | ---: |"
  for label in direct pgbouncer pgpilot-strict; do
    tps="$(grep -v '^$' "$TMP/pgbench-$label.tps" | median)"
    lat="$(grep -v '^$' "$TMP/pgbench-$label.lat" | median)"
    echo "| $label | $tps | $lat ms |"
  done
} >"$RESULTS/pgbench.md"

echo "== capturing environment =="
{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "uname: $(uname -srm)"
  if command -v sysctl >/dev/null; then
    echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo unknown)"
    echo "cores: $(sysctl -n hw.ncpu 2>/dev/null || echo unknown)"
    echo "mem_bytes: $(sysctl -n hw.memsize 2>/dev/null || echo unknown)"
  fi
  echo "go: $(go version | awk '{print $3}')"
  echo "docker: $(docker --version)"
  echo "postgres_image: postgres:16"
  echo "pgbouncer_image: edoburu/pgbouncer:v1.24.1-p1 (transaction mode, max_prepared_statements=200)"
  echo "pgpilot: $(git describe --tags --always --dirty 2>/dev/null || echo unknown)"
  echo "workload: duration=$DURATION conns=$CONNS rows=$ROWS write_ratio=$WRITE_RATIO runs=$RUNS"
} >"$RESULTS/env.txt"

echo "== rendering report =="
./bin/benchreport -in "$RESULTS" -out "$RESULTS"
echo "done -> $RESULTS/results.md"
