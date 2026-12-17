#!/usr/bin/env bash
# Runs once, during primary initialization (via /docker-entrypoint-initdb.d).
# Adds pgpilot_tls, a role that can only connect over TLS. The integration
# tests use it to prove pgpilot really reaches the backends over TLS: with
# backend_tls off, its connections are turned away. The replicas inherit both
# the role and pg_hba.conf through pg_basebackup.
set -Eeuo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-'SQL'
	CREATE ROLE pgpilot_tls WITH LOGIN PASSWORD 'pgpilot_tls';
	GRANT SELECT ON ALL TABLES IN SCHEMA public TO pgpilot_tls;
SQL

# pg_hba.conf goes by the first matching line, so these have to come before
# the catch-all "host all all all" rule the image adds.
hba="$PGDATA/pg_hba.conf"
{
	echo "# pgpilot dev cluster: pgpilot_tls connects over TLS or not at all"
	echo "hostssl   all  pgpilot_tls  all  scram-sha-256"
	echo "hostnossl all  pgpilot_tls  all  reject"
	echo
	cat "$hba"
} >"$hba.new"
mv "$hba.new" "$hba"
