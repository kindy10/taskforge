from contextlib import asynccontextmanager
from typing import Any

from fastapi.responses import RedirectResponse
import psycopg
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from taskforge.config import POSTGRES_DSN
from taskforge.queue_client import QueueClient
from taskforge.redis_scripts import RedisQueueScripts
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse

DASHBOARD_HTML_PATH = Path(__file__).parent / "static" / "dashboard.html"

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize shared QueueClient on startup and close Redis pool on shutdown."""
    client = QueueClient()
    app.state.queue_client = client
    app.state.scripts = RedisQueueScripts(client.redis_client)
    try:
        yield
    finally:
        await client.close()


app = FastAPI(
    title="TaskForge Control Plane",
    description="HTTP API for enqueuing, monitoring, and replaying distributed background jobs.",
    version="0.1.0",
    lifespan=lifespan,
)

@app.get("/", include_in_schema=False)
async def root()->RedirectResponse:
    """Redirect root URL to the interactive Swagger documentation."""
    return RedirectResponse(url="/docs")


class EnqueueRequest(BaseModel):
    """Payload for submitting a new background job."""

    job_type: str = Field(..., min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)
    queue_name: str = Field(default="default", min_length=1)
    delay_ms: int = Field(default=0, ge=0)
    max_retries: int = Field(default=3, ge=1)
    idempotency_key: str | None = None


class EnqueueResponse(BaseModel):
    job_id: str
    queue_name: str
    status: str


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Verify connectivity to both Redis and PostgreSQL."""
    client: QueueClient = app.state.queue_client
    await client.redis_client.ping()
    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT 1;")
    return {"status": "ok"}


@app.get("/jobs")
async def list_jobs(
    queue_name: str | None = Query(default=None),
    status: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
) -> list[dict[str, Any]]:
    """Return recent jobs from PostgreSQL with optional queue_name and status filters."""
    clauses: list[str] = []
    params: list[Any] = []

    if queue_name:
        clauses.append("queue_name = %s")
        params.append(queue_name)
    if status:
        clauses.append("status = %s")
        params.append(status)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)

    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT id, queue_name, job_type, status, attempts, max_retries,
                       worker_id, last_error, created_at, updated_at
                FROM jobs
                {where_sql}
                ORDER BY created_at DESC
                LIMIT %s;
                """,
                params,
            )
            rows = await cur.fetchall()

    return [
        {
            "id": str(r[0]),
            "queue_name": r[1],
            "job_type": r[2],
            "status": r[3],
            "attempts": r[4],
            "max_retries": r[5],
            "worker_id": r[6],
            "last_error": r[7],
            "created_at": r[8].isoformat() if r[8] else None,
            "updated_at": r[9].isoformat() if r[9] else None,
        }
        for r in rows
    ]


@app.get("/dashboard", response_class=HTMLResponse, include_in_schema=False)
async def observability_dashboard() -> HTMLResponse:
    """Serve the live TaskForge observability dashboard."""
    return HTMLResponse(content=DASHBOARD_HTML_PATH.read_text(encoding="utf-8"))
@app.post("/jobs", response_model=EnqueueResponse, status_code=202)
async def enqueue_job(req: EnqueueRequest) -> EnqueueResponse:
    """Submit a new background job (or return existing job_id if idempotency_key matches)."""
    client: QueueClient = app.state.queue_client
    job_id = await client.enqueue(
        job_type=req.job_type,
        payload=req.payload,
        queue_name=req.queue_name,
        delay_ms=req.delay_ms,
        max_retries=req.max_retries,
        idempotency_key=req.idempotency_key,
    )
    return EnqueueResponse(job_id=job_id, queue_name=req.queue_name, status="pending")


@app.get("/jobs/{job_id}")
async def get_job(job_id: str) -> dict[str, Any]:
    """Fetch full job metadata and current status from PostgreSQL."""
    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT id, queue_name, job_type, status, attempts, max_retries,
                       worker_id, last_error, payload, scheduled_at, created_at, updated_at
                FROM jobs
                WHERE id = %s;
                """,
                (job_id,),
            )
            row = await cur.fetchone()

    if row is None:
        raise HTTPException(status_code=404, detail=f"Job {job_id} not found")

    return {
        "id": str(row[0]),
        "queue_name": row[1],
        "job_type": row[2],
        "status": row[3],
        "attempts": row[4],
        "max_retries": row[5],
        "worker_id": row[6],
        "last_error": row[7],
        "payload": row[8],
        "scheduled_at": row[9].isoformat() if row[9] else None,
        "created_at": row[10].isoformat() if row[10] else None,
        "updated_at": row[11].isoformat() if row[11] else None,
    }


@app.get("/queues/{queue_name}/stats")
async def get_queue_stats(queue_name: str) -> dict[str, Any]:
    """Return real-time Redis queue depths for a given queue."""
    client: QueueClient = app.state.queue_client
    scripts: RedisQueueScripts = app.state.scripts

    ready = await client.redis_client.llen(scripts._ready_key(queue_name))
    processing = await client.redis_client.zcard(scripts._processing_key(queue_name))
    delayed = await client.redis_client.zcard(scripts._delayed_key(queue_name))
    dlq = await client.redis_client.llen(scripts._dlq_key(queue_name))

    return {
        "queue_name": queue_name,
        "ready": ready,
        "processing": processing,
        "delayed": delayed,
        "dlq": dlq,
    }


@app.post("/jobs/{job_id}/replay")
async def replay_dlq_job(job_id: str) -> dict[str, str]:
    """
    Move a failed job from the Dead-Letter Queue back to `ready` and reset
    its attempts and error state in PostgreSQL.
    """
    client: QueueClient = app.state.queue_client
    scripts: RedisQueueScripts = app.state.scripts

    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE jobs
                SET status = 'pending',
                    attempts = 0,
                    worker_id = NULL,
                    last_error = NULL,
                    updated_at = NOW()
                WHERE id = %s AND status = 'dlq'
                RETURNING queue_name;
                """,
                (job_id,),
            )
            row = await cur.fetchone()
        await conn.commit()

    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"Job {job_id} not found in DLQ",
        )

    queue_name = row[0]
    # Remove from Redis DLQ list and push back to ready for immediate pickup
    await client.redis_client.lrem(scripts._dlq_key(queue_name), 0, job_id)
    await client.redis_client.lpush(scripts._ready_key(queue_name), job_id)

    return {"job_id": job_id, "queue_name": queue_name, "status": "replayed"}