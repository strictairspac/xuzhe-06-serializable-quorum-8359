#!/bin/bash
set -euo pipefail

DATA_DIR=/var/lib/postgresql/data

# First boot: take a streaming base backup from the primary. The -R flag writes
# standby configuration (primary_conninfo) so the replica keeps following the
# primary's WAL. PGPASSWORD supplies the replication password from the env.
if [ ! -s "$DATA_DIR/PG_VERSION" ]; then
    rm -rf "${DATA_DIR:?}"/*
    until pg_basebackup -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U "$REPLICA_USER" \
        -D "$DATA_DIR" -R -X stream -c fast -w; do
        echo "waiting for the primary to accept a base backup" >&2
        sleep 2
    done
    chown -R postgres:postgres "$DATA_DIR"
fi

# The query path only reads ordinary replicated tables, so a hot standby is
# all the replica needs to serve. hot_standby_feedback avoids replay conflicts
# from the primary's autovacuum.
exec gosu postgres postgres -D "$DATA_DIR" -p "${REPLICA_PORT:-5432}" \
    -c hot_standby=on -c hot_standby_feedback=on
