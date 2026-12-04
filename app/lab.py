"""
Replication Lab API
-------------------
Endpoints used by the visual frontend (app/static). Everything here runs against
the REAL primary / replicas, nothing is mocked:

  * seeding N users with generate_series (watch WAL stream to replicas)
  * write bursts with selectable durability (async / sync / semi_sync)
  * pausing / resuming WAL *replay* on a replica (pg_wal_replay_pause) so that
    replication lag becomes visible and controllable
  * a traced single read (which node, how long, did we wait, did we fall back)
  * batched read simulation to measure routing distribution + stale reads
"""
import asyncio
import random
import time
from typing import Dict, List, Literal, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.consistency_engine import consistency_engine
from app.database_connection_manager import database_manager

router = APIRouter(prefix="/lab", tags=["replication-lab"])

SYNC_MODES = {"async": "off", "sync": "on", "semi_sync": "remote_apply"}
MAX_USERS = 1_000_000


async def ensure_schema(pool) -> None:
    async with pool.acquire() as c:
        await c.execute(
            """
            CREATE TABLE IF NOT EXISTS lab_users (
                id          BIGINT PRIMARY KEY,
                name        TEXT NOT NULL,
                email       TEXT NOT NULL,
                balance     INTEGER NOT NULL DEFAULT 0,
                version     INTEGER NOT NULL DEFAULT 0,
                updated_at  TIMESTAMPTZ DEFAULT clock_timestamp()
            );
            """
        )


def lsn_int(lsn: Optional[str]) -> int:
    if not lsn:
        return 0
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


# --------------------------------------------------------------------------- #
# Topology snapshot (polled by the UI)
# --------------------------------------------------------------------------- #
async def _primary_snapshot() -> dict:
    pool = database_manager.get_primary_pool()
    async with pool.acquire() as c:
        row = await c.fetchrow(
            """
            WITH s AS (SELECT count(*) AS c, COALESCE(sum(version),0) AS w FROM lab_users)
            SELECT pg_current_wal_lsn()::text AS lsn, s.c AS rows, s.w AS writes,
                   pg_database_size(current_database()) AS size
            FROM s
            """
        )
        reps = await c.fetch(
            """
            SELECT application_name, state, sync_state, sent_lsn::text, flush_lsn::text, replay_lsn::text
            FROM pg_stat_replication
            """
        )
    return {
        "status": "up",
        "lsn": row["lsn"],
        "rows": int(row["rows"]),
        "writes": int(row["writes"]),
        "size_bytes": int(row["size"]),
        "streams": [dict(r) for r in reps],
    }


async def _replica_snapshot(node_id: str) -> dict:
    pool = database_manager.get_replica_pool_by_identifier(node_id)
    async with pool.acquire() as c:
        row = await c.fetchrow(
            """
            WITH s AS (SELECT count(*) AS c, COALESCE(sum(version),0) AS w FROM lab_users)
            SELECT pg_is_in_recovery() AS standby,
                   COALESCE(pg_last_wal_receive_lsn()::text,'0/0') AS recv,
                   COALESCE(pg_last_wal_replay_lsn()::text,'0/0')  AS replay,
                   pg_is_wal_replay_paused() AS paused,
                   s.c AS rows, s.w AS writes
            FROM s
            """
        )
    return {
        "status": "up",
        "standby": row["standby"],
        "recv_lsn": row["recv"],
        "replay_lsn": row["replay"],
        "paused": row["paused"],
        "rows": int(row["rows"]),
        "writes": int(row["writes"]),
    }


async def _guard(coro, timeout=4.0):
    try:
        return await asyncio.wait_for(coro, timeout)
    except Exception as ex:  # node down / slow
        return {"status": "down", "error": str(ex) or ex.__class__.__name__}


@router.get("/topology")
async def topology():
    ids = list(database_manager.replica_node_identifiers)
    results = await asyncio.gather(
        _guard(_primary_snapshot()), *[_guard(_replica_snapshot(i)) for i in ids]
    )
    primary, replicas = results[0], {}
    p_lsn = lsn_int(primary.get("lsn"))
    for node_id, snap in zip(ids, results[1:]):
        if snap.get("status") == "up":
            snap["lag_bytes"] = max(0, p_lsn - lsn_int(snap["replay_lsn"]))
            snap["receive_lag_bytes"] = max(0, p_lsn - lsn_int(snap["recv_lsn"]))
            snap["lag_writes"] = max(0, primary.get("writes", 0) - snap["writes"])
            snap["lag_rows"] = max(0, primary.get("rows", 0) - snap["rows"])
        replicas[node_id] = snap
    return {"ts": time.time(), "primary": primary, "replicas": replicas}


# --------------------------------------------------------------------------- #
# Population + writes
# --------------------------------------------------------------------------- #
class SeedRequest(BaseModel):
    users: int = Field(..., ge=1, le=MAX_USERS)


@router.post("/seed")
async def seed_users(req: SeedRequest):
    pool = database_manager.get_primary_pool()
    t0 = time.perf_counter()
    async with pool.acquire() as c:
        before = await c.fetchval("SELECT pg_current_wal_lsn()::text")
        async with c.transaction():
            await c.execute("SET LOCAL synchronous_commit = 'off'")
            await c.execute(
                """
                WITH b AS (SELECT COALESCE(MAX(id),0) AS m FROM lab_users)
                INSERT INTO lab_users (id, name, email, balance)
                SELECT b.m + g, 'user_' || (b.m + g), 'user_' || (b.m + g) || '@example.com',
                       (random()*1000)::int
                FROM b, generate_series(1, $1::int) g
                """,
                req.users,
            )
        after = await c.fetchval("SELECT pg_current_wal_lsn()::text")
        total = await c.fetchval("SELECT count(*) FROM lab_users")
    return {
        "inserted": req.users,
        "total_users": total,
        "lsn": after,
        "wal_bytes": lsn_int(after) - lsn_int(before),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
    }


@router.post("/reset")
async def reset_users():
    pool = database_manager.get_primary_pool()
    async with pool.acquire() as c:
        await c.execute("TRUNCATE lab_users")
        lsn = await c.fetchval("SELECT pg_current_wal_lsn()::text")
    return {"lsn": lsn}


class WriteRequest(BaseModel):
    count: int = Field(1, ge=1, le=50_000, description="Rows to update (random, inside hot set)")
    user_id: Optional[int] = Field(None, description="Update exactly this user instead")
    hot_set: int = Field(500, ge=1, le=MAX_USERS, description="Writes/reads concentrate on ids 1..hot_set")
    durability_mode: Literal["async", "sync", "semi_sync"] = "async"


@router.post("/write")
async def write_users(req: WriteRequest):
    pool = database_manager.get_primary_pool()
    t0 = time.perf_counter()

    async def run():
        async with pool.acquire() as c:
            before = await c.fetchval("SELECT pg_current_wal_lsn()::text")
            async with c.transaction():
                await c.execute(f"SET LOCAL synchronous_commit = '{SYNC_MODES[req.durability_mode]}'")
                if req.user_id is not None:
                    n = await c.fetchval(
                        """
                        WITH u AS (UPDATE lab_users SET balance = balance + 1, version = version + 1,
                                   updated_at = clock_timestamp() WHERE id = $1 RETURNING 1)
                        SELECT count(*) FROM u
                        """,
                        req.user_id,
                    )
                else:
                    n = await c.fetchval(
                        """
                        WITH mx AS (SELECT LEAST($2::bigint, COALESCE(MAX(id),0)) AS m FROM lab_users),
                        picks AS (SELECT DISTINCT 1 + floor(random() * mx.m)::bigint AS id
                                  FROM mx, generate_series(1, $1::int)),
                        u AS (UPDATE lab_users x SET balance = x.balance + 1, version = x.version + 1,
                              updated_at = clock_timestamp()
                              FROM picks p WHERE x.id = p.id RETURNING 1)
                        SELECT count(*) FROM u
                        """,
                        req.count,
                        req.hot_set,
                    )
            lsn = await c.fetchval("SELECT pg_current_wal_lsn()::text")
            return before, lsn, n

    try:
        before, lsn, n = await asyncio.wait_for(run(), timeout=5.0)
    except asyncio.TimeoutError:
        # synchronous commit waiting for a standby that cannot acknowledge
        return {
            "blocked": True,
            "mode": req.durability_mode,
            "message": "Commit blocked > 5s: the primary is waiting for a standby acknowledgement "
                       "(is a replica paused or down?).",
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        }
    if req.user_id is not None and n == 0:
        raise HTTPException(404, "user not found")
    return {
        "blocked": False,
        "mode": req.durability_mode,
        "updated": n,
        "lsn": lsn,
        "wal_bytes": lsn_int(lsn) - lsn_int(before),
        "commit_ms": round((time.perf_counter() - t0) * 1000, 2),
    }


# --------------------------------------------------------------------------- #
# Replica fault injection
# --------------------------------------------------------------------------- #
class ReplayAction(BaseModel):
    action: Literal["pause", "resume"]


@router.post("/replica/{node_id}/replay")
async def control_replay(node_id: str, req: ReplayAction):
    try:
        pool = database_manager.get_replica_pool_by_identifier(node_id)
    except KeyError:
        raise HTTPException(404, f"unknown replica {node_id}")
    fn = "pg_wal_replay_pause" if req.action == "pause" else "pg_wal_replay_resume"
    async with pool.acquire() as c:
        await c.execute(f"SELECT {fn}()")
        paused = await c.fetchval("SELECT pg_is_wal_replay_paused()")
    return {"node": node_id, "paused": paused}


# --------------------------------------------------------------------------- #
# Traced single read
# --------------------------------------------------------------------------- #
USER_SQL = "SELECT id, name, email, balance, version, updated_at FROM lab_users WHERE id = $1"


@router.get("/read/{user_id}")
async def traced_read(
    user_id: int,
    strategy: str = "round_robin",
    token_lsn: Optional[str] = None,
    wait_ms: int = 800,
):
    """strategy: primary | round_robin | ryw | <replica id>"""
    p_pool = database_manager.get_primary_pool()

    # "Oracle": ground truth from primary, taken BEFORE timing starts. Only used
    # to tell the learner whether the replica answer was stale.
    async with p_pool.acquire() as c:
        truth = await c.fetchrow(USER_SQL, user_id)
        primary_lsn = await c.fetchval("SELECT pg_current_wal_lsn()::text")

    t0 = time.perf_counter()
    steps: List[dict] = []

    def log(node: str, event: str, detail: str = ""):
        steps.append({"t_ms": round((time.perf_counter() - t0) * 1000, 2),
                      "node": node, "event": event, "detail": detail})

    async def replay_of(node: str) -> str:
        pool = database_manager.get_replica_pool_by_identifier(node)
        async with pool.acquire() as c:
            return await c.fetchval("SELECT COALESCE(pg_last_wal_replay_lsn()::text,'0/0')")

    replicas = database_manager.replica_node_identifiers
    log("router", "request received", f"strategy = {strategy}")
    token = token_lsn
    served_by, fallback = None, False

    if strategy == "primary":
        served_by = "primary"
        log("router", "route", "strategy forces the primary (always fresh, but the leader takes all read load)")
    elif strategy in replicas:
        served_by = strategy
        log("router", "route", f"pinned to {strategy}, no freshness check")
    elif strategy == "round_robin":
        served_by, _ = database_manager.get_next_replica_pool()
        log("router", "route", f"round-robin picked {served_by}, no freshness check (eventual consistency)")
    elif strategy == "ryw":
        if not token:
            token = primary_lsn
            log("router", "token", f"no X-Replication-LSN supplied, using primary's current LSN {token}")
        else:
            log("router", "token", f"client presented X-Replication-LSN = {token}")
        first, _ = database_manager.get_next_replica_pool()
        log("router", "route", f"round-robin candidate {first}; must have replayed >= {token}")
        order = [first] + [r for r in replicas if r != first]
        for i, node in enumerate(order):
            budget = wait_ms / 1000 if i == 0 else 0.2
            log(node, "wait for LSN", f"polling pg_last_wal_replay_lsn() up to {int(budget*1000)} ms")
            ok = await consistency_engine.wait_for_replica_lsn(node, token, timeout_seconds=budget)
            rl = await replay_of(node)
            behind = max(0, lsn_int(token) - lsn_int(rl))
            if ok:
                log(node, "caught up", f"replay LSN {rl} >= token")
                served_by = node
                break
            log(node, "too stale", f"replay LSN {rl} is {behind:,} bytes behind the token")
        if served_by is None:
            served_by, fallback = "primary", True
            log("router", "fallback", "no replica caught up in time, reading from primary to keep read-your-writes")
    else:
        raise HTTPException(400, f"unknown strategy {strategy}")

    pool = p_pool if served_by == "primary" else database_manager.get_replica_pool_by_identifier(served_by)
    q0 = time.perf_counter()
    async with pool.acquire() as c:
        row = await c.fetchrow(USER_SQL, user_id)
        node_lsn = None if served_by == "primary" else await c.fetchval(
            "SELECT COALESCE(pg_last_wal_replay_lsn()::text,'0/0')")
    log(served_by, "query", f"SELECT … WHERE id = {user_id} took {(time.perf_counter()-q0)*1000:.2f} ms")

    stale = bool(row and truth and row["version"] < truth["version"])
    log("router", "respond", "STALE read: replica has an older version than the primary" if stale
        else "fresh read")

    def ser(r):
        if r is None:
            return None
        d = dict(r)
        d["updated_at"] = d["updated_at"].isoformat() if d.get("updated_at") else None
        return d

    return {
        "strategy": strategy,
        "served_by": served_by,
        "fallback_to_primary": fallback,
        "token_lsn": token,
        "node_replay_lsn": node_lsn,
        "primary_lsn": primary_lsn,
        "user": ser(row),
        "primary_version": truth["version"] if truth else None,
        "stale": stale,
        "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
        "steps": steps,
    }


# --------------------------------------------------------------------------- #
# Batched read simulation (the UI calls this repeatedly to show 10k/100k reads)
# --------------------------------------------------------------------------- #
class SimReads(BaseModel):
    count: int = Field(300, ge=1, le=3000)
    strategy: Literal["primary", "round_robin", "ryw"] = "round_robin"
    hot_set: int = Field(500, ge=1, le=MAX_USERS)


def _pct(vals: List[float], p: float) -> float:
    if not vals:
        return 0.0
    vals = sorted(vals)
    return round(vals[min(len(vals) - 1, int(len(vals) * p))], 2)


@router.post("/simulate/reads")
async def simulate_reads(req: SimReads):
    t_start = time.perf_counter()
    p_pool = database_manager.get_primary_pool()
    replicas = list(database_manager.replica_node_identifiers)

    async with p_pool.acquire() as c:
        max_id = await c.fetchval("SELECT COALESCE(MAX(id),0) FROM lab_users")
        token = await c.fetchval("SELECT pg_current_wal_lsn()::text")
        if not max_id:
            raise HTTPException(409, "no users yet, seed some first")
        space = min(req.hot_set, max_id)
        ids = [random.randint(1, space) for _ in range(req.count)]
        truth_rows = await c.fetch(
            "SELECT id, version FROM lab_users WHERE id = ANY($1::bigint[])", list(set(ids)))
    truth = {r["id"]: r["version"] for r in truth_rows}  # snapshot BEFORE reads => no false "stale"

    # routing decision per batch
    eligible = replicas
    if req.strategy == "ryw":
        eligible = []
        for node in replicas:
            try:
                pool = database_manager.get_replica_pool_by_identifier(node)
                async with pool.acquire() as c:
                    ok = await c.fetchval(
                        "SELECT pg_wal_lsn_diff(COALESCE(pg_last_wal_replay_lsn(),'0/0'), $1::text::pg_lsn) >= 0", token)
                if ok:
                    eligible.append(node)
            except Exception:
                pass

    sem = asyncio.Semaphore(24)
    stats: Dict[str, dict] = {n: {"reads": 0, "stale": 0, "lat": []} for n in ["primary", *replicas]}
    rr = 0
    jobs = []
    for uid in ids:
        if req.strategy == "primary" or not eligible:
            node = "primary"
        else:
            node = eligible[rr % len(eligible)]
            rr += 1
        jobs.append((node, uid))

    async def one(node: str, uid: int):
        pool = p_pool if node == "primary" else database_manager.get_replica_pool_by_identifier(node)
        async with sem:
            t = time.perf_counter()
            try:
                async with pool.acquire() as c:
                    row = await c.fetchrow("SELECT id, version FROM lab_users WHERE id = $1", uid)
            except Exception:
                return node, None, None
            return node, row, (time.perf_counter() - t) * 1000

    results = await asyncio.gather(*[one(n, u) for n, u in jobs])
    errors = 0
    for (node, uid), (_, row, ms) in zip(jobs, results):
        if row is None and ms is None:
            errors += 1
            continue
        s = stats[node]
        s["reads"] += 1
        s["lat"].append(ms)
        if row is not None and row["version"] < truth.get(uid, 0):
            s["stale"] += 1

    per_node = {
        n: {"reads": s["reads"], "stale": s["stale"],
            "avg_ms": round(sum(s["lat"]) / len(s["lat"]), 2) if s["lat"] else 0,
            "p95_ms": _pct(s["lat"], 0.95)}
        for n, s in stats.items()
    }
    total_stale = sum(s["stale"] for s in stats.values())
    return {
        "strategy": req.strategy,
        "total": req.count - errors,
        "errors": errors,
        "stale": total_stale,
        "fallbacks": per_node["primary"]["reads"] if req.strategy == "ryw" else 0,
        "per_node": per_node,
        "elapsed_ms": round((time.perf_counter() - t_start) * 1000, 1),
    }
