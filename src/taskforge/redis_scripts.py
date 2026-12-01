import time
from pathlib import Path

import redis.asyncio as redis

#Resolve the directory containing the .lua files relative to this module

LUA_DIR = Path(__file__).parent /"lua"

class RedisQueueScripts:
    """
    Wrapper around atomic Redis Lua scripts for claiming and acknowledging jobs.
    Using register_script() caches the script's SHA1 hash in Redis for fast execution.
    """
    def __init__(self, redis_client:redis.Redis  )-> None:
        self.redis_client = redis_client
        self._claim_script = self.redis_client.register_script(
            (LUA_DIR / "claim_job.lua").read_text(encoding="utf-8")
        )
        self._ack_script = self.redis_client.register_script(
            (LUA_DIR / "ack_job.lua").read_text(encoding="utf-8")
        )
        self._renew_lease_script = self.redis_client.register_script(
            (LUA_DIR / "renew_lease.lua").read_text(encoding="utf-8")
        )
        self._reap_expired_script = self.redis_client.register_script(
            (LUA_DIR / "reap_expired.lua").read_text(encoding="utf-8")
        )
        self._fail_job_script = self.redis_client.register_script(
            (LUA_DIR / "fail_job.lua").read_text(encoding="utf-8")
        )
        self._promote_delayed_script = self.redis_client.register_script(
            (LUA_DIR / "promote_delayed.lua").read_text(encoding="utf-8")
        )

    @staticmethod
    def _ready_key(queue_name: str) -> str:
        return f"queue:{queue_name}:ready"

    @staticmethod
    def _processing_key(queue_name: str) -> str:
        return f"queue:{queue_name}:processing"

    @staticmethod
    def _delayed_key(queue_name: str) -> str:
        return f"queue:{queue_name}:delayed"

    @staticmethod
    def _dlq_key(queue_name: str) -> str:
        return f"queue:{queue_name}:dlq"

    async def claim_job(
            self,
            queue_name: str = "default",
            lease_duration_ms:int = 30_000

    )->str | None:
        """
        Atomically pop one job from 'ready' and add it to 'processing' with a lease.
        Returns:
            The claimed job_id string, or None if the queue is empty.
        """

        lease_expires_at_ms = int(time.time()*1000) + lease_duration_ms
        job_id = await self._claim_script(
            keys=[self._ready_key(queue_name),self._processing_key(queue_name)],
            args=[lease_expires_at_ms]
        )
        return job_id

    async def ack_job(self, job_id: str, queue_name:str='default') -> bool:
        """
        Atomically remove a completed job from 'processing'.
        Returns:
            True if the job was removed, False if it was no longer in 'processing'.

        """
        removed = await self._ack_script(
            keys=[self._processing_key(queue_name)],
            args=[job_id]
        )
        return bool(removed)


    async def renew_lease(
        self,
        job_id: str,
        queue_name: str = "default",
        lease_duration_ms: int = 30_000,
    ) -> bool:
        """
        Extend an active job's lease in `processing` if it still holds a lease.

        Returns:
            True if the lease score was updated, False if the job was no longer leased.
        """
        new_lease_expires_at_ms = int(time.time() * 1000) + lease_duration_ms
        renewed = await self._renew_lease_script(
            keys=[self._processing_key(queue_name)],
            args=[job_id, new_lease_expires_at_ms],
        )
        return bool(renewed)

    async def reap_expired_jobs(
            self,
            queue_name:str = "default",
            batch_size: int = 100,
    ) ->list[str]:
        """
        Atomically move expired jobs from 'processing' back to 'ready'.

        Returns:
            List of reaped job_id strings.
        """
        now_ms = int(time.time()*1000)
        reaped = await self._reap_expired_script(
            keys=[self._processing_key(queue_name), self._ready_key(queue_name)],
            args=[now_ms, batch_size],
        )
        return list(reaped)

    async def fail_job(
            self,
            job_id: str,
            queue_name: str = "default",
            move_to_dlq: bool = False,
            delay_ms:int = 0,
    )->str:
        """
                Atomically remove a failed job from `processing` and move it to
                either `delayed` (for retry) or `dlq`.
                """
        retry_at_ms = int(time.time() * 1000) + delay_ms
        return await self._fail_job_script(
            keys=[
                self._processing_key(queue_name),
                self._delayed_key(queue_name),
                self._dlq_key(queue_name),
            ],
            args=[job_id, "1" if move_to_dlq else "0", retry_at_ms],
        )

    async def promote_delayed_jobs(
            self,
            queue_name: str = "default",
            batch_size: int = 100,
    ) -> list[str]:
        """Atomically move due delayed/retrying jobs into `ready`."""
        now_ms = int(time.time() * 1000)
        promoted = await self._promote_delayed_script(
            keys=[self._delayed_key(queue_name), self._ready_key(queue_name)],
            args=[now_ms, batch_size],
        )
        return list(promoted)