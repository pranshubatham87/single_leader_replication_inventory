import pytest
import httpx
import asyncio
import subprocess

BASE_URL = "http://localhost:8000"

@pytest.mark.asyncio
async def test_01_stock_exhaustion_concurrency():
    sku = "SKU-LIMITED-EDITION-001"
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        init_response = await client.post("/items", json={
            "sku": sku,
            "name": "Last Available Unit",
            "available_stock": 1,
            "unit_price": 499.99
        })
        assert init_response.status_code == 201

        async def attempt_reservation(client_id: int):
            return await client.post(f"/items/{sku}/reserve", json={
                "client_session_id": f"session_{client_id}",
                "quantity_to_reserve": 1,
                "durability_mode": "sync"
            })

        tasks = [attempt_reservation(i) for i in range(10)]
        results = await asyncio.gather(*tasks)

        successful_reservations = [r for r in results if r.status_code == 200]
        rejected_reservations = [r for r in results if r.status_code == 409]

        assert len(successful_reservations) == 1
        assert len(rejected_reservations) == 9

@pytest.mark.asyncio
async def test_02_read_your_writes_consistency_guarantee():
    sku = "SKU-CONSISTENCY-CHECK-002"
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        await client.post("/items", json={
            "sku": sku,
            "name": "Consistency Target",
            "available_stock": 50,
            "unit_price": 25.00
        })

        write_res = await client.post(f"/items/{sku}/reserve", json={
            "client_session_id": "session_consistency",
            "quantity_to_reserve": 5,
            "durability_mode": "async"
        })
        assert write_res.status_code == 200
        assigned_lsn = write_res.headers.get("X-Replication-LSN")
        assert assigned_lsn is not None

        read_res = await client.get(
            f"/items/{sku}", 
            headers={"X-Replication-LSN": assigned_lsn}
        )
        assert read_res.status_code == 200
        data = read_res.json()
        assert data["available_stock"] == 45

@pytest.mark.asyncio
async def test_03_durability_latency_comparison():
    sku = "SKU-LATENCY-TEST-003"
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        await client.post("/items", json={
            "sku": sku,
            "name": "Latency Benchmarking Item",
            "available_stock": 10000,
            "unit_price": 10.00
        })

        durability_modes = ["async", "sync", "semi_sync"]
        timings = {}

        for mode in durability_modes:
            start = asyncio.get_event_loop().time()
            for _ in range(20):
                res = await client.post(f"/items/{sku}/reserve", json={
                    "client_session_id": f"benchmark_{mode}",
                    "quantity_to_reserve": 1,
                    "durability_mode": mode
                })
                assert res.status_code == 200
            elapsed = asyncio.get_event_loop().time() - start
            timings[mode] = elapsed / 20.0

        assert timings["async"] < timings["semi_sync"]

@pytest.mark.asyncio
async def test_04_replica_interruption_and_catch_up():
    sku = "SKU-CATCHUP-004"
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        await client.post("/items", json={
            "sku": sku,
            "name": "Catchup Benchmark",
            "available_stock": 500,
            "unit_price": 15.00
        })

        subprocess.run(["docker", "pause", "postgres_replica_1"], check=True)

        try:
            for _ in range(5):
                res = await client.post(f"/items/{sku}/reserve", json={
                    "client_session_id": "catchup_writer",
                    "quantity_to_reserve": 2,
                    "durability_mode": "async"
                })
                assert res.status_code == 200
        finally:
            subprocess.run(["docker", "unpause", "postgres_replica_1"], check=True)

        caught_up = False
        for _ in range(30):
            status_res = await client.get("/replication/status")
            rep1_data = status_res.json()["replicas"].get("replica_1", {})
            if "lag_bytes_behind_primary" in rep1_data and rep1_data["lag_bytes_behind_primary"] == 0:
                caught_up = True
                break
            await asyncio.sleep(0.5)

        assert caught_up
