import asyncio
import time
import uuid

from taskforge.queue_client import QueueClient
from taskforge.redis_scripts import RedisQueueScripts
from taskforge.worker import Worker


async def test_renew_lease_extends_score_and_ignores_missing_job():
    """renew_lease should update score for leased jobs and return False if absent."""
    client = QueueClient()
    scripts = RedisQueueScripts(client.redis_client)
    queue_name = f"test_renew_{uuid.uuid4().hex[:8]}"

    try:
        # Unleased job should return False
        assert await scripts.renew_lease("non-existent-id", queue_name=queue_name) is False

        job_id = await client.enqueue(
            job_type="export_csv",
            payload={"rows": 500},
            queue_name=queue_name,
        )
        claimed = await scripts.claim_job(queue_name=queue_name, lease_duration_ms=2_000)
        assert claimed == job_id

        initial_score = await client.redis_client.zscore(
            scripts._processing_key(queue_name), job_id
        )
        assert initial_score is not None

        await asyncio.sleep(0.05)
        renewed = await scripts.renew_lease(
            job_id=job_id, queue_name=queue_name, lease_duration_ms=5_000
        )
        assert renewed is True

        updated_score = await client.redis_client.zscore(
            scripts._processing_key(queue_name), job_id
        )
        assert updated_score is not None
        assert updated_score > initial_score
    finally:
        await client.close()


async def test_worker_heartbeats_keep_long_job_leased():
    """A job running longer than lease_duration_ms should stay leased via heartbeats."""
    queue_name = f"test_hb_{uuid.uuid4().hex[:8]}"
    client = QueueClient()
    # Short 300ms lease -> heartbeat runs roughly every 100ms
    worker = Worker(
        queue_name=queue_name,
        concurrency=1,
        poll_interval=0.02,
        lease_duration_ms=300,
    )

    observed_scores: list[float] = []
    done = asyncio.Event()

    @worker.register("slow_export")
    async def handle_slow_export(_payload: dict):
        # Sleep ~450ms (> 300ms lease) while sampling lease score
        for _ in range(5):
            score = await client.redis_client.zscore(
                worker.scripts._processing_key(queue_name), job_id
            )
            if score is not None:
                observed_scores.append(score)
            await asyncio.sleep(0.09)
        done.set()

    job_id = await client.enqueue(
        job_type="slow_export",
        payload={},
        queue_name=queue_name,
    )

    worker_task = asyncio.create_task(worker.start())
    try:
        await asyncio.wait_for(done.wait(), timeout=4.0)
        # While still inside handler, job must still be present in processing ZSET
        assert await client.redis_client.zscore(
            worker.scripts._processing_key(queue_name), job_id
        ) is not None
        assert len(observed_scores) >= 2
        assert max(observed_scores) > min(observed_scores)
    finally:
        await worker.stop()
        await worker_task
        await client.close()
