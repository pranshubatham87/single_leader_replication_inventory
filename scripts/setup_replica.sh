#!/usr/bin/env bash
set -e

# Postgres refuses to run as root: fix ownership and re-exec as the postgres user.
if [ "$(id -u)" = "0" ]; then
    mkdir -p "$PGDATA"
    chown -R postgres:postgres "$PGDATA"
    chmod 700 "$PGDATA"
    exec su-exec postgres /bin/sh "$0" "$@"
fi

PRIMARY_HOST="${PRIMARY_HOST:-postgres_primary}"
PRIMARY_PORT="${PRIMARY_PORT:-5432}"
STANDBY_NAME="${STANDBY_APPLICATION_NAME:-replica_1}"
SLOT_NAME="${REPLICATION_SLOT_NAME:-replica_1_slot}"

echo "=== Initializing Standby: $STANDBY_NAME ==="

until PGPASSWORD=replicator_password pg_isready -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U replicator; do
  echo "Waiting for PostgreSQL Primary at $PRIMARY_HOST:$PRIMARY_PORT..."
  sleep 1
done

if [ -s "$PGDATA/PG_VERSION" ]; then
    echo "Data directory non-empty. Skipping pg_basebackup."
else
    echo "Running pg_basebackup from $PRIMARY_HOST..."
    rm -rf "${PGDATA:?}"/*
    PGPASSWORD=replicator_password pg_basebackup \
        -h "$PRIMARY_HOST" \
        -p "$PRIMARY_PORT" \
        -U replicator \
        -D "$PGDATA" \
        -Fp -Xs -R \
        -S "$SLOT_NAME"

    cat <<CONF >> "$PGDATA/postgresql.auto.conf"
primary_conninfo = 'host=$PRIMARY_HOST port=$PRIMARY_PORT user=replicator password=replicator_password application_name=$STANDBY_NAME'
primary_slot_name = '$SLOT_NAME'
hot_standby = on
CONF
    touch "$PGDATA/standby.signal"
fi

exec postgres -D "$PGDATA"
