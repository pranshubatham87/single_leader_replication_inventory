import asyncio
import logging
from typing import Optional, Tuple
import asyncpg
from app.database_connection_manager import database_manager

logger = logging.getLogger("ConsistencyEngine")

class ConsistencyEngine:

    @staticmethod
    async def wait_for_replica_lsn(
        replica_node_id: str,
        target_lsn: str,
        timeout_seconds: float = 1.5,
        polling_interval_seconds: float = 0.05
    ) -> bool:
        pool = database_manager.get_replica_pool_by_identifier(replica_node_id)
        start_time = asyncio.get_event_loop().time()

        while (asyncio.get_event_loop().time() - start_time) < timeout_seconds:
            try:
                async with pool.acquire() as connection:
                    check_query = """
                        SELECT pg_wal_lsn_diff(
                            COALESCE(pg_last_wal_replay_lsn(), '0/0'), 
                            $1::text::pg_lsn
                        ) >= 0 AS has_caught_up;
                    """
                    has_caught_up = await connection.fetchval(check_query, target_lsn)
                    if has_caught_up:
                        return True
            except Exception as ex:
                logger.warning(f"Error checking LSN on {replica_node_id}: {str(ex)}")

            await asyncio.sleep(polling_interval_seconds)

        return False

    @classmethod
    async def resolve_read_connection(
        cls, 
        required_consistency_token_lsn: Optional[str] = None,
        allow_fallback_to_primary: bool = True
    ) -> Tuple[str, asyncpg.Pool]:
        node_id, replica_pool = database_manager.get_next_replica_pool()

        if not required_consistency_token_lsn:
            return node_id, replica_pool

        replica_synchronized = await cls.wait_for_replica_lsn(
            replica_node_id=node_id,
            target_lsn=required_consistency_token_lsn
        )

        if replica_synchronized:
            return node_id, replica_pool

        for alternate_node_id in database_manager.replica_node_identifiers:
            if alternate_node_id == node_id:
                continue
            alt_synchronized = await cls.wait_for_replica_lsn(
                replica_node_id=alternate_node_id,
                target_lsn=required_consistency_token_lsn,
                timeout_seconds=0.2
            )
            if alt_synchronized:
                return alternate_node_id, database_manager.get_replica_pool_by_identifier(alternate_node_id)

        if allow_fallback_to_primary:
            logger.warning(
                f"Replicas lagged behind token {required_consistency_token_lsn}. "
                "Falling back to Primary to preserve Read-Your-Writes consistency."
            )
            return "primary", database_manager.get_primary_pool()
        else:
            raise TimeoutError("Replica replay timeout: data is not yet consistent.")

consistency_engine = ConsistencyEngine()
