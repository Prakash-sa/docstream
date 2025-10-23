from __future__ import annotations
import asyncio
import signal
from typing import Any, Dict, Optional
from ..core.config import settings
from ..core.logging import log
from ..core.task_queue import task_queue
from ..core.telemetry import telemetry
from ..services.processor import process_file_record

async def run_worker() -> None:
    telemetry.init("worker")
    concurrency = max(1, settings.WORKER_CONCURRENCY)
    semaphore = asyncio.Semaphore(concurrency)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:  # pragma: no cover - Windows fallback
            signal.signal(sig, lambda *_: stop_event.set())

    async def worker_task(payload: Dict[str, Any]) -> None:
        async with semaphore:
            job_id = str(payload["job_id"])
            await process_file_record(job_id, payload)

    tasks: set[asyncio.Task[None]] = set()
    poll = max(1, settings.WORKER_POLL_SECONDS)
    while not stop_event.is_set():
        payload = await task_queue.dequeue(timeout=poll)
        if not payload:
            continue
        task = asyncio.create_task(worker_task(payload))
        tasks.add(task)

        def _done(t: asyncio.Task[None]) -> None:
            tasks.discard(t)
            if t.cancelled():
                return
            if exc := t.exception():
                log.error("worker_task_failed", error=str(exc))

        task.add_done_callback(_done)

    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

def main() -> None:
    asyncio.run(run_worker())

if __name__ == "__main__":
    main()
