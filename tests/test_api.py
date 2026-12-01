import uuid
import httpx
import psycopg
import pytest

from taskforge.api import app, lifespan
from taskforge.config import POSTGRES_DSN


@pytest.fixture
async def api_client():
    """Run FastAPI lifespan and yield an async HTTP test client."""
    async with lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


async def test_health_endpoint(api_client: httpx.AsyncClient):
    """Health check should verify both Redis and PostgreSQL."""
    resp = await api_client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


async def test_enqueue_get_job_and_queue_stats(api_client: httpx.AsyncClient):
    """POST /jobs should persist the job, reflect in GET /jobs/{id}, and increment ready stats."""
    queue_name = f"test_api_{uuid.uuid4().hex[:8]}"

    create_resp = await api_client.post(
        "/jobs",
        json={
            "job_type": "send_email",
            "payload": {"to": "intern@example.com"},
            "queue_name": queue_name,
        },
    )
    assert create_resp.status_code == 202
    job_id = create_resp.json()["job_id"]

    # Fetch job details
    get_resp = await api_client.get(f"/jobs/{job_id}")
    assert get_resp.status_code == 200
    body = get_resp.json()
    assert body["id"] == job_id
    assert body["status"] == "pending"
    assert body["payload"] == {"to": "intern@example.com"}

    # Check live Redis queue stats
    stats_resp = await api_client.get(f"/queues/{queue_name}/stats")
    assert stats_resp.status_code == 200
    assert stats_resp.json() == {
        "queue_name": queue_name,
        "ready": 1,
        "processing": 0,
        "delayed": 0,
        "dlq": 0,
    }


async def test_replay_dlq_job(api_client: httpx.AsyncClient):
    """POST /jobs/{id}/replay should move a DLQ job back to ready and reset its status."""
    queue_name = f"test_replay_{uuid.uuid4().hex[:8]}"

    # Enqueue a job via API
    create_resp = await api_client.post(
        "/jobs",
        json={"job_type": "charge_card", "payload": {"amount": 500}, "queue_name": queue_name},
    )
    job_id = create_resp.json()["job_id"]

    # Simulate the job landing in DLQ
    scripts = app.state.scripts
    redis_client = app.state.queue_client.redis_client
    await redis_client.rpop(scripts._ready_key(queue_name))
    await redis_client.lpush(scripts._dlq_key(queue_name), job_id)
    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE jobs SET status = 'dlq', attempts = 3, last_error = 'boom' WHERE id = %s;",
                (job_id,),
            )
        await conn.commit()

    # Replay via API
    replay_resp = await api_client.post(f"/jobs/{job_id}/replay")
    assert replay_resp.status_code == 200
    assert replay_resp.json()["status"] == "replayed"

    # Verify Postgres reset and Redis queue moved from dlq -> ready
    get_resp = await api_client.get(f"/jobs/{job_id}")
    assert get_resp.json()["status"] == "pending"
    assert get_resp.json()["attempts"] == 0
    assert get_resp.json()["last_error"] is None

    stats = (await api_client.get(f"/queues/{queue_name}/stats")).json()
    assert stats["dlq"] == 0
    assert stats["ready"] == 1