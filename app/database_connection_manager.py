import asyncpg
import logging
import itertools
from typing import Dict, List, Optional

logger = logging.getLogger("DatabaseConnectionManager")

class DatabaseConnectionManager:
    def __init__(self):
        self.primary_pool: Optional[asyncpg.Pool] = None
        self.replica_pools: Dict[str, asyncpg.Pool] = {}
        self.replica_node_identifiers: List[str] = []
        self._replica_round_robin_cycle = None

    async def initialize_connection_pools(
        self, 
        primary_dsn: str, 
        replica_dsns: Dict[str, str], 
        min_connections: int = 5, 
        max_connections: int = 20
    ):
        logger.info("Initializing Primary Database Connection Pool...")
        self.primary_pool = await asyncpg.create_pool(
            dsn=primary_dsn,
            min_size=min_connections,
            max_size=max_connections
        )

        for node_id, replica_dsn in replica_dsns.items():
            logger.info(f"Initializing Replica Connection Pool for node: {node_id}...")
            try:
                pool = await asyncpg.create_pool(
                    dsn=replica_dsn,
                    min_size=min_connections,
                    max_size=max_connections
                )
                self.replica_pools[node_id] = pool
                self.replica_node_identifiers.append(node_id)
            except Exception as ex:
                logger.error(f"Failed to establish pool to replica {node_id}: {str(ex)}")

        self._replica_round_robin_cycle = itertools.cycle(self.replica_node_identifiers)

    async def close_all_pools(self):
        if self.primary_pool:
            await self.primary_pool.close()
        for node_id, pool in self.replica_pools.items():
            await pool.close()
        logger.info("All database connection pools gracefully closed.")

    def get_primary_pool(self) -> asyncpg.Pool:
        if not self.primary_pool:
            raise RuntimeError("Primary connection pool is uninitialized.")
        return self.primary_pool

    def get_next_replica_pool(self) -> tuple[str, asyncpg.Pool]:
        if not self.replica_node_identifiers:
            raise RuntimeError("No replica nodes are currently available.")
        
        node_id = next(self._replica_round_robin_cycle)
        return node_id, self.replica_pools[node_id]

    def get_replica_pool_by_identifier(self, node_identifier: str) -> asyncpg.Pool:
        if node_identifier not in self.replica_pools:
            raise KeyError(f"Replica pool with identifier {node_identifier} does not exist.")
        return self.replica_pools[node_identifier]

database_manager = DatabaseConnectionManager()
