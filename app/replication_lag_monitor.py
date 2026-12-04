import logging
from typing import Dict, Any
from app.database_connection_manager import database_manager

logger = logging.getLogger("ReplicationLagMonitor")

class ReplicationLagMonitor:

    @staticmethod
    async def fetch_primary_wal_position() -> str:
        pool = database_manager.get_primary_pool()
        async with pool.acquire() as connection:
            primary_lsn = await connection.fetchval("SELECT pg_current_wal_lsn()::text;")
            return primary_lsn

    @staticmethod
    async def fetch_replica_replay_status(replica_node_id: str) -> Dict[str, Any]:
        pool = database_manager.get_replica_pool_by_identifier(replica_node_id)
        async with pool.acquire() as connection:
            query = """
                SELECT 
                    pg_is_in_recovery() AS is_standby,
                    COALESCE(pg_last_wal_receive_lsn()::text, '0/0') AS last_received_lsn,
                    COALESCE(pg_last_wal_replay_lsn()::text, '0/0') AS last_replayed_lsn,
                    COALESCE(
                        EXTRACT(EPOCH FROM (clock_timestamp() - pg_last_xact_replay_timestamp())), 
                        0.0
                    ) AS replay_lag_seconds;
            """
            row = await connection.fetchrow(query)
            return dict(row)

    @staticmethod
    async def calculate_lsn_lag_bytes(higher_lsn: str, lower_lsn: str) -> int:
        pool = database_manager.get_primary_pool()
        async with pool.acquire() as connection:
            diff_query = "SELECT pg_wal_lsn_diff($1::text::pg_lsn, $2::text::pg_lsn)::bigint;"
            difference_bytes = await connection.fetchval(diff_query, higher_lsn, lower_lsn)
            return int(difference_bytes)

    @staticmethod
    async def get_system_replication_matrix() -> Dict[str, Any]:
        pool = database_manager.get_primary_pool()
        async with pool.acquire() as connection:
            query = """
                SELECT 
                    application_name,
                    client_addr::text,
                    state,
                    sent_lsn::text,
                    write_lsn::text,
                    flush_lsn::text,
                    replay_lsn::text,
                    sync_state,
                    sync_priority
                FROM pg_stat_replication;
            """
            records = await connection.fetch(query)
            return {"primary_matrix": [dict(r) for r in records]}

replication_monitor = ReplicationLagMonitor()
