import asyncio
from docstream.core.task_queue import InMemoryTaskQueue

def test_inmemory_queue_roundtrip():
    asyncio.run(_roundtrip())

async def _roundtrip():
    queue = InMemoryTaskQueue()
    payload = {"job_id": "j1", "file_id": "f1"}
    await queue.enqueue(payload)
    received = await queue.dequeue(timeout=1)
    assert received == payload
