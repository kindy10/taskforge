import asyncio
import sys

from taskforge.worker import Worker


async def main(queue_name: str, lease_duration_ms: int) -> None:
    """Run a real Worker process that simulates short I/O work per job."""
    worker = Worker(
        queue_name=queue_name,
        concurrency=5,
        poll_interval=0.02,
        lease_duration_ms=lease_duration_ms,
    )

    @worker.register("chaos_task")
    async def handle_chaos_task(_payload: dict) -> None:
        # Simulate ~80ms of work so the test can kill the process mid-execution
        await asyncio.sleep(0.08)

    await worker.start()


if __name__ == "__main__":
    queue = sys.argv[1]
    lease_ms = int(sys.argv[2])

    # psycopg async requires SelectorEventLoop on Windows
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    asyncio.run(main(queue, lease_ms))