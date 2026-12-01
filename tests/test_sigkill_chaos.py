import asyncio
import subprocess
import sys
import uuid
from pathlib import Path

import psycopg

from taskforge.config import POSTGRES_DSN
from taskforge.queue_client import QueueClient
from taskforge.reaper import Reaper
from taskforge.redis_scripts import RedisQueueScripts

RUNNER_SCRIPT = Path(__file__).parent / "chaos_worker_runner.py"


async def _count_completed(queue_name: str) -> int:
    """Return how many jobs in `queue_name` have status='completed' in PostgresSQL."""
    async with await psycopg.AsyncConnection.connect(POSTGRES_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT COUNT(*) FROM jobs WHERE queue_name = %s AND status = 'completed';",
                (queue_name,),
            )
            row = await cur.fetchone()
            return int(row[0])


async def test_sigkill_mid_run_recovers_all_jobs_with_zero_loss():
    """
    Chaos test:
      1. Enqueue 50 jobs.
      2. Start Worker 1 as a real subprocess with a short 600ms lease.
      3. Hard-kill Worker 1 (`proc.kill()` / SIGKILL) once it has started processing.
      4. Start the Reaper + Worker 2.
      5. Assert all 50 jobs finish with status='completed' and Redis queues are empty.
    """
    queue_name = f"test_chaos_{uuid.uuid4().hex[:8]}"
    total_jobs = 50
    lease_duration_ms = 600

    client = QueueClient()
    scripts = RedisQueueScripts(client.redis_client)
    reaper = Reaper(queue_name=queue_name, interval_sec=0.1)

    worker1: subprocess.Popen | None = None
    worker2: subprocess.Popen | None = None
    reaper_task: asyncio.Task | None = None

    try:
        # 1. Enqueue 50 jobs
        for i in range(total_jobs):
            await client.enqueue(
                job_type="chaos_task",
                payload={"index": i},
                queue_name=queue_name,
            )

        # 2. Spawn Worker 1
        worker1 = subprocess.Popen(
            [sys.executable, str(RUNNER_SCRIPT), queue_name, str(lease_duration_ms)]
        )

        # Wait until Worker 1 has completed a few jobs and has others in-flight
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            completed = await _count_completed(queue_name)
            in_flight = await client.redis_client.zcard(scripts._processing_key(queue_name))
            if completed >= 5 and in_flight > 0:
                break
            await asyncio.sleep(0.05)

        # 3. Hard-kill Worker 1 (no graceful shutdown, leases are left orphaned in Redis)
        worker1.kill()
        worker1.wait(timeout=5)
        completed_before_kill = await _count_completed(queue_name)
        assert completed_before_kill < total_jobs, "Worker 1 finished too fast to test crash recovery"

        # 4. Start the Reaper (to recover orphaned leases) and Worker 2 (to finish the batch)
        reaper_task = asyncio.create_task(reaper.start())
        worker2 = subprocess.Popen(
            [sys.executable, str(RUNNER_SCRIPT), queue_name, str(lease_duration_ms)]
        )

        # 5. Wait up to 10 seconds for all 50 jobs to complete
        recovery_deadline = asyncio.get_running_loop().time() + 10.0
        while asyncio.get_running_loop().time() < recovery_deadline:
            if await _count_completed(queue_name) == total_jobs:
                break
            await asyncio.sleep(0.1)

        assert await _count_completed(queue_name) == total_jobs
        assert await client.redis_client.llen(scripts._ready_key(queue_name)) == 0
        assert await client.redis_client.zcard(scripts._processing_key(queue_name)) == 0

    finally:
        # Clean up all subprocesses and background tasks
        if reaper_task is not None:
            await reaper.stop()
            await reaper_task
        for proc in (worker1, worker2):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
        await client.close()