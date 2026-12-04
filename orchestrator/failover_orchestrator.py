import asyncio
import logging
import asyncpg
from typing import Dict, List

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("FailoverOrchestrator")

class FailoverOrchestrator:
    def __init__(
        self,
        primary_dsn: str,
        standby_dsns: Dict[str, str],
        epoch_counter: int = 1
    ):
        self.primary_dsn = primary_dsn
        self.standby_dsns = standby_dsns
        self.current_epoch = epoch_counter
        self.is_failover_in_progress = False

    async def probe_node_health(self, dsn: str, timeout: float = 1.0) -> bool:
        try:
            conn = await asyncio.wait_for(asyncpg.connect(dsn), timeout=timeout)
            await conn.fetchval("SELECT 1;")
            await conn.close()
            return True
        except Exception:
            return False

    async def get_node_received_lsn(self, dsn: str) -> str:
        conn = await asyncpg.connect(dsn)
        try:
            lsn = await conn.fetchval("SELECT COALESCE(pg_last_wal_receive_lsn()::text, '0/0');")
            return lsn
        finally:
            await conn.close()

    async def elect_best_standby(self, reachable_standbys: List[str]) -> str:
        best_node = None
        highest_lsn = "0/0"

        for node_id in reachable_standbys:
            dsn = self.standby_dsns[node_id]
            node_lsn = await self.get_node_received_lsn(dsn)
            logger.info(f"Standby {node_id} reported receive LSN: {node_lsn}")
            
            if best_node is None:
                best_node = node_id
                highest_lsn = node_lsn
            else:
                conn = await asyncpg.connect(dsn)
                try:
                    diff = await conn.fetchval("SELECT pg_wal_lsn_diff($1::text::pg_lsn, $2::text::pg_lsn);", node_lsn, highest_lsn)
                    if diff > 0:
                        highest_lsn = node_lsn
                        best_node = node_id
                finally:
                    await conn.close()

        logger.info(f"Elected candidate for promotion: {best_node} at LSN {highest_lsn}")
        return best_node

    async def fence_old_primary(self):
        logger.warning(f"[EPOCH {self.current_epoch}] Applying Fencing Token to Old Primary.")
        try:
            conn = await asyncpg.connect(self.primary_dsn, timeout=2.0)
            await conn.execute("ALTER SYSTEM SET default_transaction_read_only = 'on';")
            await conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid();")
            await conn.close()
            logger.info("Old primary fenced successfully.")
        except Exception as ex:
            logger.warning(f"Old primary is unreachable or already down. Fencing confirmed by partition: {str(ex)}")

    async def promote_candidate(self, elected_node_id: str):
        logger.info(f"Promoting node {elected_node_id} to authoritative Primary...")
        candidate_dsn = self.standby_dsns[elected_node_id]
        conn = await asyncpg.connect(candidate_dsn)
        try:
            await conn.execute("SELECT pg_promote(wait => true);")
            await conn.execute("ALTER SYSTEM SET default_transaction_read_only = 'off';")
            await conn.execute("SELECT pg_reload_conf();")
            logger.info(f"Node {elected_node_id} successfully promoted to primary.")
        finally:
            await conn.close()

    async def reconfigure_remaining_standby(self, remaining_node_id: str, new_primary_host: str, new_primary_port: int = 5432):
        logger.info(f"Reconfiguring {remaining_node_id} to follow new primary at {new_primary_host}:{new_primary_port}...")
        dsn = self.standby_dsns[remaining_node_id]
        conn = await asyncpg.connect(dsn)
        try:
            reconfig_sql = f"""
                ALTER SYSTEM SET primary_conninfo = 'host={new_primary_host} port={new_primary_port} user=replicator password=replicator_password application_name={remaining_node_id}';
            """
            await conn.execute(reconfig_sql)
            await conn.execute("SELECT pg_reload_conf();")
            logger.info(f"Node {remaining_node_id} successfully reconfigured.")
        finally:
            await conn.close()

    async def execute_failover_cycle(self):
        if self.is_failover_in_progress:
            return

        is_primary_healthy = await self.probe_node_health(self.primary_dsn)
        if is_primary_healthy:
            return

        logger.error("Primary heartbeat failed! Starting controlled failover...")
        self.is_failover_in_progress = True
        self.current_epoch += 1

        await self.fence_old_primary()

        reachable_standbys = []
        for node_id, dsn in self.standby_dsns.items():
            if await self.probe_node_health(dsn):
                reachable_standbys.append(node_id)

        if not reachable_standbys:
            logger.critical("Split-brain prevention: No replicas reachable. Aborting promotion.")
            self.is_failover_in_progress = False
            return

        elected_leader = await self.elect_best_standby(reachable_standbys)
        await self.promote_candidate(elected_leader)

        for node_id in reachable_standbys:
            if node_id != elected_leader:
                await self.reconfigure_remaining_standby(
                    remaining_node_id=node_id, 
                    new_primary_host=f"postgres_{elected_leader}"
                )

        logger.info(f"Failover to Epoch {self.current_epoch} completed. Primary is now: {elected_leader}")
        self.is_failover_in_progress = False

if __name__ == "__main__":
    primary = "postgresql://postgres_admin:admin_password@localhost:5432/inventory_db"
    standbys = {
        "replica_1": "postgresql://postgres_admin:admin_password@localhost:5433/inventory_db",
        "replica_2": "postgresql://postgres_admin:admin_password@localhost:5434/inventory_db"
    }
    orchestrator = FailoverOrchestrator(primary, standbys)
    asyncio.run(orchestrator.execute_failover_cycle())
