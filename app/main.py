import os
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI, HTTPException, Header, Response, status
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from app import lab
from app.database_connection_manager import database_manager
from app.replication_lag_monitor import replication_monitor
from app.consistency_engine import consistency_engine
from app.models import (
    InventoryItemCreate,
    InventoryReservationRequest,
    InventoryReservationResponse,
    OrderDetailResponse
)

@asynccontextmanager
async def lifespan(app: FastAPI):
    primary_url = os.getenv("PRIMARY_DB_URL", "postgresql://postgres_admin:admin_password@postgres_primary:5432/inventory_db")
    replica_1_url = os.getenv("REPLICA_1_DB_URL", "postgresql://postgres_admin:admin_password@postgres_replica_1:5432/inventory_db")
    replica_2_url = os.getenv("REPLICA_2_DB_URL", "postgresql://postgres_admin:admin_password@postgres_replica_2:5432/inventory_db")

    await database_manager.initialize_connection_pools(
        primary_dsn=primary_url,
        replica_dsns={
            "replica_1": replica_1_url,
            "replica_2": replica_2_url
        }
    )

    primary_pool = database_manager.get_primary_pool()
    async with primary_pool.acquire() as connection:
        await connection.execute("""
            CREATE TABLE IF NOT EXISTS inventory_catalog (
                sku VARCHAR(64) PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                available_stock INTEGER NOT NULL CHECK (available_stock >= 0),
                unit_price NUMERIC(12, 2) NOT NULL,
                version_lock INTEGER NOT NULL DEFAULT 0,
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp()
            );

            CREATE TABLE IF NOT EXISTS inventory_reservation_log (
                reservation_id SERIAL PRIMARY KEY,
                sku VARCHAR(64) REFERENCES inventory_catalog(sku),
                client_session_id VARCHAR(128) NOT NULL,
                reserved_quantity INTEGER NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp()
            );
        """)
    await lab.ensure_schema(primary_pool)
    yield
    await database_manager.close_all_pools()

app = FastAPI(title="Distributed Single-Leader Inventory Service", lifespan=lifespan)
app.include_router(lab.router)
app.mount("/ui", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="ui")

@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/ui/")

@app.post("/items", status_code=status.HTTP_201_CREATED)
async def create_catalog_item(item: InventoryItemCreate):
    pool = database_manager.get_primary_pool()
    async with pool.acquire() as connection:
        insert_query = """
            INSERT INTO inventory_catalog (sku, name, available_stock, unit_price)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (sku) DO UPDATE 
            SET available_stock = inventory_catalog.available_stock + EXCLUDED.available_stock
            RETURNING sku;
        """
        await connection.execute(insert_query, item.sku, item.name, item.available_stock, item.unit_price)
        return {"status": "Item created/updated successfully", "sku": item.sku}

@app.post("/items/{sku}/reserve", response_model=InventoryReservationResponse)
async def reserve_inventory_stock(
    sku: str, 
    reservation_request: InventoryReservationRequest, 
    response: Response
):
    primary_pool = database_manager.get_primary_pool()

    async with primary_pool.acquire() as connection:
        async with connection.transaction():
            if reservation_request.durability_mode == "async":
                await connection.execute("SET LOCAL synchronous_commit = 'off';")
            elif reservation_request.durability_mode == "sync":
                await connection.execute("SET LOCAL synchronous_commit = 'on';")
            elif reservation_request.durability_mode == "semi_sync":
                await connection.execute("SET LOCAL synchronous_commit = 'remote_apply';")

            update_query = """
                UPDATE inventory_catalog
                SET available_stock = available_stock - $1,
                    version_lock = version_lock + 1,
                    updated_at = clock_timestamp()
                WHERE sku = $2 AND available_stock >= $1
                RETURNING available_stock;
            """
            remaining_stock = await connection.fetchval(
                update_query, 
                reservation_request.quantity_to_reserve, 
                sku
            )

            if remaining_stock is None:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Insufficient inventory available to reserve SKU '{sku}'."
                )

            log_query = """
                INSERT INTO inventory_reservation_log (sku, client_session_id, reserved_quantity)
                VALUES ($1, $2, $3);
            """
            await connection.execute(
                log_query, 
                sku, 
                reservation_request.client_session_id, 
                reservation_request.quantity_to_reserve
            )

            current_lsn = await connection.fetchval("SELECT pg_current_wal_lsn()::text;")

    response.headers["X-Replication-LSN"] = current_lsn
    return InventoryReservationResponse(
        sku=sku,
        reserved_quantity=reservation_request.quantity_to_reserve,
        remaining_stock=remaining_stock,
        transaction_lsn=current_lsn,
        server_timestamp=datetime.now(timezone.utc)
    )

@app.get("/items/{sku}", response_model=OrderDetailResponse)
async def get_inventory_item(
    sku: str,
    x_replication_lsn: str = Header(default=None, alias="X-Replication-LSN"),
    response: Response = None
):
    node_id, pool = await consistency_engine.resolve_read_connection(
        required_consistency_token_lsn=x_replication_lsn,
        allow_fallback_to_primary=True
    )

    async with pool.acquire() as connection:
        query = "SELECT sku, name, available_stock FROM inventory_catalog WHERE sku = $1;"
        record = await connection.fetchrow(query, sku)

        if not record:
            raise HTTPException(status_code=404, detail="Item not found")

        current_node_replay_lsn = "0/0"
        if node_id != "primary":
            current_node_replay_lsn = await connection.fetchval(
                "SELECT COALESCE(pg_last_wal_replay_lsn()::text, '0/0');"
            )

    response.headers["X-Data-Source-Node"] = node_id
    response.headers["X-Node-Replay-LSN"] = current_node_replay_lsn

    return OrderDetailResponse(
        sku=record["sku"],
        name=record["name"],
        available_stock=record["available_stock"],
        data_source_node=node_id,
        node_replay_lsn=current_node_replay_lsn,
        lsn_distance_bytes=0
    )

@app.get("/replication/status")
async def get_replication_status():
    primary_lsn = await replication_monitor.fetch_primary_wal_position()
    replica_stats = {}

    for node_id in database_manager.replica_node_identifiers:
        try:
            status_data = await replication_monitor.fetch_replica_replay_status(node_id)
            lag_bytes = await replication_monitor.calculate_lsn_lag_bytes(
                primary_lsn, 
                status_data["last_replayed_lsn"]
            )
            status_data["lag_bytes_behind_primary"] = lag_bytes
            replica_stats[node_id] = status_data
        except Exception as e:
            replica_stats[node_id] = {"error": str(e)}

    sys_matrix = await replication_monitor.get_system_replication_matrix()
    return {
        "primary_current_lsn": primary_lsn,
        "replicas": replica_stats,
        "pg_stat_replication": sys_matrix
    }
