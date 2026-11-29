import asyncio
import uuid
import psycopg

from taskforge.config import POSTGRES_DSN
from taskforge.queue_client import QueueClient
from taskforge.reaper import Reaper
from taskforge.redis_scripts import RedisQueueScripts


async def test_reap_expired_only_reclaims_expired_leases():
    """Expired leases move back to ready; active leases remain in processing."""
    client = QueueClient()
    scripts = RedisQueueScripts(client.redis_client)
    queue_name = f"test_reap_{uuid.uuid4().hex[:8]}"

    try:
        expired_job = await client.enqueue(
            job_type="crashed_task", payload={}, queue_name=queue_name
        )
        active_job = await client.enqueue(
            job_type="healthy_task", payload={}, queue_name=queue_name
        )

        # Claim first job with a tiny 50ms lease (simulates crashed worker)
        assert await scripts.claim_job(queue_name=queue_name, lease_duration_ms=50) == expired_job
        # Claim second job with a long 10s lease (healthy worker)
        assert await scripts.claim_job(queue_name=queue_name, lease_duration_ms=10_000) == active_job

        await asyncio.sleep(0.1)

        reaped = await scripts.reap_expired_jobs(queue_name=queue_name)
        assert reaped == [expired_job]

        # Expired job is back in ready; active job is still in processing
        assert await client.redis_client.lrange(scripts._ready_key(queue_name), 0, -1) == [expired_job]
        assert await client.redis_client.zscore(scripts._processing_key(queue_name), active_job) is not None
        assert await client.redis_client.zscore(scripts._processing_key(queue_name), expired_job) is None
    finally:
        await client.close()


async def test_reaper_daemon_resets_postgres_and_requeues_job():
    """Reaper loop should recover an expired job and reset its Postgres status to pending."""
    queue_name = f"test_reaper_loop_{uuid.uuid4().hex[:8]}"
    client = QueueClient()
    scripts = RedisQueueScripts(client.redis_client)
    reaper = Reaper(queue_name=queue_name, interval_sec=0.05)

    try:
        job_id = await client.enqueue(
            job_type="send_receipt", payload={"order": 99}, queue_name=queue_name
        )

        # Simulate a worker claiming the job, marking it processing, then crashing
        assert await scripts.claim_job(queue_name=queue_name, lease_duration_ms=50) == job_id
        async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "UPDATE jobs SET status = 'processing', worker_id = 'dead-worker' WHERE id = %s;",
                    (job_id,),
                )
            await conn.commit()

        reaper_task = asyncio.create_task(reaper.start())
        try:
            await asyncio.sleep(0.2)
        finally:
            await reaper.stop()
            await reaper_task

        # Job should be back in Redis ready list
        assert await client.redis_client.lrange(scripts._ready_key(queue_name), 0, -1) == [job_id]

        # PostgreSQL status should be reset to 'pending' and worker_id cleared
        async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT status, worker_id FROM jobs WHERE id = %s;", (job_id,)
                )
                assert await cur.fetchone() == ("pending", None)
    finally:
        await client.close()