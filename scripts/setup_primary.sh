#!/usr/bin/env bash
set -e

echo "=== Configuring PostgreSQL Primary Node ==="

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE replicator WITH REPLICATION LOGIN ENCRYPTED PASSWORD 'replicator_password';
    SELECT pg_create_physical_replication_slot('replica_1_slot');
    SELECT pg_create_physical_replication_slot('replica_2_slot');
EOSQL

echo "host replication replicator 0.0.0.0/0 md5" >> "$PGDATA/pg_hba.conf"

cat <<CONF >> "$PGDATA/postgresql.conf"
wal_level = replica
max_wal_senders = 10
max_replication_slots = 10
hot_standby = on
hot_standby_feedback = on
wal_keep_size = 512MB
synchronous_commit = off
synchronous_standby_names = 'FIRST 1 (replica_1, replica_2)'
CONF

pg_ctl -D "$PGDATA" -m fast -w reload
echo "=== Primary configuration complete ==="
