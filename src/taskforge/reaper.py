import asyncio
import logging

import psycopg
import redis.asyncio as redis

from taskforge.config import POSTGRES_DSN, REDIS_URL
from taskforge.redis_scripts import RedisQueueScripts

logger = logging.getLogger(__name__)


class Reaper:
    """
    Background daemon that scans `queue:<name>:processing` for expired leases,
    moves them back to `queue:<name>:ready`, and resets their PostgreSQL status.
    """

    def __init__(
        self,
        queue_name: str = "default",
        interval_sec: float = 2.0,
        batch_size: int = 100,
        redis_url: str = REDIS_URL,
        postgres_dsn: str = POSTGRES_DSN,
    ) -> None:
        self.queue_name = queue_name
        self.interval_sec = interval_sec
        self.batch_size = batch_size
        self.redis_url = redis_url
        self.postgres_dsn = postgres_dsn

        self.redis_client: redis.Redis = redis.from_url(
            self.redis_url, decode_responses=True
        )
        self.scripts = RedisQueueScripts(self.redis_client)
        self._stop_event = asyncio.Event()

    async def reap_once(self) -> list[str]:
        """Run a single reap pass and update PostgreSQL for any recovered jobs."""
        reaped_ids = await self.scripts.reap_expired_jobs(
            queue_name=self.queue_name,
            batch_size=self.batch_size,
        )
        # Also promote any delayed or retrying jobs whose scheduled time has arrived
        prometed_ids = await self.scripts.promote_delayed_jobs(
            queue_name=self.queue_name,
            batch_size=self.batch_size,
        )

        if reaped_ids:
            logger.warning(
                "Reaper recovered %d expired job(s) on queue '%s': %s",
                len(reaped_ids),
                self.queue_name,
                reaped_ids,
            )
            async with await psycopg.AsyncConnection.connect(self.postgres_dsn) as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        UPDATE jobs
                        SET status = 'pending',
                            worker_id = NULL,
                            updated_at = NOW()
                        WHERE id = ANY(%s::uuid[])
                          AND status = 'processing';
                        """,
                        (reaped_ids,),
                    )
                await conn.commit()

        if prometed_ids:
            logger.info(
                "Reaper promoted %d delayed job(s) to ready on queue '%s'",
                len(prometed_ids),
                self.queue_name,
            )

        return reaped_ids

    async def start(self) -> None:
        """Continuously reap expired leases every `interval_sec` until stopped."""
        logger.info(
            "Reaper started (queue=%s, interval=%.2fs)",
            self.queue_name,
            self.interval_sec,
        )
        try:
            while not self._stop_event.is_set():
                await self.reap_once()
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=self.interval_sec
                    )
                except asyncio.TimeoutError:
                    pass
        finally:
            await self.redis_client.aclose()
            logger.info("Reaper stopped cleanly.")

    async def stop(self) -> None:
        """Signal the reaper loop to exit."""
        self._stop_event.set()