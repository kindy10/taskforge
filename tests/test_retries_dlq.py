import asyncio
import uuid
import psycopg

from taskforge.backoff import compute_backoff_ms
from taskforge.config import POSTGRES_DSN
from taskforge.queue_client import QueueClient
from taskforge.reaper import Reaper
from taskforge.worker import Worker


def test_compute_backoff_exponential_and_capped():
    """Backoff should grow exponentially with jitter and never exceed cap + jitter."""
    d1 = compute_backoff_ms(attempt=1, base_delay_ms=100, max_delay_ms=1000, jitter_ratio=0.2)
    d2 = compute_backoff_ms(attempt=2, base_delay_ms=100, max_delay_ms=1000, jitter_ratio=0.2)
    d_cap = compute_backoff_ms(attempt=10, base_delay_ms=100, max_delay_ms=1000, jitter_ratio=0.2)

    assert 100 <= d1 <= 120
    assert 200 <= d2 <= 240
    assert 1000 <= d_cap <= 1200


async def test_job_retries_with_backoff_then_succeeds():
    """A job that fails once should be retried via delayed queue and succeed on attempt 2."""
    queue_name = f"test_retry_ok_{uuid.uuid4().hex[:8]}"
    client = QueueClient()
    worker = Worker(
        queue_name=queue_name,
        concurrency=1,
        poll_interval=0.02,
        retry_base_delay_ms=50,
    )
    reaper = Reaper(queue_name=queue_name, interval_sec=0.03)

    call_count = 0
    succeeded = asyncio.Event()

    @worker.register("flaky_webhook")
    async def handle_flaky(_payload: dict):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("temporary 503 error")
        succeeded.set()

    job_id = await client.enqueue(
        job_type="flaky_webhook",
        payload={"url": "https://example.com/hook"},
        queue_name=queue_name,
        max_retries=3,
    )

    worker_task = asyncio.create_task(worker.start())
    reaper_task = asyncio.create_task(reaper.start())
    try:
        await asyncio.wait_for(succeeded.wait(), timeout=4.0)
        # Allow a brief moment for Postgres commit + Redis ack
        await asyncio.sleep(0.1)
    finally:
        await worker.stop()
        await reaper.stop()
        await asyncio.gather(worker_task, reaper_task)
        await client.close()

    assert call_count == 2
    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT status, attempts, last_error FROM jobs WHERE id = %s;", (job_id,))
            assert await cur.fetchone() == ("completed", 2, None)


async def test_job_moves_to_dlq_after_max_retries():
    """A job that always fails must move to Redis DLQ and Postgres status='dlq'."""
    queue_name = f"test_dlq_{uuid.uuid4().hex[:8]}"
    client = QueueClient()
    worker = Worker(
        queue_name=queue_name,
        concurrency=1,
        poll_interval=0.02,
        retry_base_delay_ms=40,
    )
    reaper = Reaper(queue_name=queue_name, interval_sec=0.03)

    attempts_seen = 0
    dlq_reached = asyncio.Event()

    @worker.register("always_fails")
    async def handle_fail(_payload: dict):
        nonlocal attempts_seen
        attempts_seen += 1
        if attempts_seen >= 2:
            # Signal right before raising on the final attempt
            asyncio.get_running_loop().call_later(0.15, dlq_reached.set)
        raise ValueError("invalid payment token")

    job_id = await client.enqueue(
        job_type="always_fails",
        payload={},
        queue_name=queue_name,
        max_retries=2,
    )

    worker_task = asyncio.create_task(worker.start())
    reaper_task = asyncio.create_task(reaper.start())
    try:
        await asyncio.wait_for(dlq_reached.wait(), timeout=4.0)
        dlq_items = await client.redis_client.lrange(
            worker.scripts._dlq_key(queue_name), 0, -1
        )
        assert dlq_items == [job_id]
    finally:
        await worker.stop()
        await reaper.stop()
        await asyncio.gather(worker_task, reaper_task)
        await client.close()

    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT status, attempts, last_error FROM jobs WHERE id = %s;", (job_id,))
            status, attempts, last_error = await cur.fetchone()
            assert status == "dlq"
            assert attempts == 2
            assert "invalid payment token" in last_error