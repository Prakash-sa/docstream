from __future__ import annotations
import asyncio
import json
from typing import Any, Dict, Optional, Protocol

try:  # pragma: no cover - optional dependency
    from redis import asyncio as redis_async
except ImportError:  # pragma: no cover
    redis_async = None  # type: ignore

try:  # pragma: no cover - optional dependency
    from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
except ImportError:  # pragma: no cover
    AIOKafkaProducer = AIOKafkaConsumer = None  # type: ignore

try:  # pragma: no cover - allow import without config during tests
    from .config import settings  # type: ignore
except Exception:  # pragma: no cover
    settings = None  # type: ignore

class TaskQueue(Protocol):
    async def enqueue(self, payload: Dict[str, Any]) -> None: ...
    async def dequeue(self, timeout: Optional[int] = None) -> Optional[Dict[str, Any]]: ...

class InMemoryTaskQueue(TaskQueue):
    def __init__(self) -> None:
        self._queue: asyncio.Queue[Dict[str, Any]] = asyncio.Queue()

    async def enqueue(self, payload: Dict[str, Any]) -> None:
        await self._queue.put(payload)

    async def dequeue(self, timeout: Optional[int] = None) -> Optional[Dict[str, Any]]:
        try:
            if timeout and timeout > 0:
                return await asyncio.wait_for(self._queue.get(), timeout=timeout)
            return await self._queue.get()
        except asyncio.TimeoutError:
            return None

class RedisTaskQueue(TaskQueue):
    def __init__(self, url: str, key: str) -> None:
        if not redis_async:
            raise RuntimeError(
                "Redis backend requested but redis>=5 is not installed. "
                "Install with `pip install redis>=5`."
            )
        self._redis = redis_async.Redis.from_url(url, decode_responses=True)
        self._key = key

    async def enqueue(self, payload: Dict[str, Any]) -> None:
        await self._redis.rpush(self._key, json.dumps(payload, separators=(",", ":")))

    async def dequeue(self, timeout: Optional[int] = None) -> Optional[Dict[str, Any]]:
        wait_seconds = 0 if timeout is None else int(timeout)
        result = await self._redis.blpop(self._key, timeout=wait_seconds)
        if not result:
            return None
        _, data = result
        return json.loads(data)

class KafkaTaskQueue(TaskQueue):
    def __init__(self, bootstrap_servers: str, topic: str, group_id: str) -> None:
        if not AIOKafkaProducer or not AIOKafkaConsumer:
            raise RuntimeError(
                "Kafka backend requested but aiokafka is not installed. Install aiokafka."
            )
        self._bootstrap = bootstrap_servers
        self._topic = topic
        self._group_id = group_id
        self._producer: Optional[AIOKafkaProducer] = None
        self._consumer: Optional[AIOKafkaConsumer] = None
        self._lock = asyncio.Lock()

    async def _ensure_producer(self) -> AIOKafkaProducer:
        if self._producer is None:
            async with self._lock:
                if self._producer is None:
                    producer = AIOKafkaProducer(
                        bootstrap_servers=self._bootstrap,
                        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    )
                    await producer.start()
                    self._producer = producer
        return self._producer

    async def _ensure_consumer(self) -> AIOKafkaConsumer:
        if self._consumer is None:
            async with self._lock:
                if self._consumer is None:
                    consumer = AIOKafkaConsumer(
                        self._topic,
                        bootstrap_servers=self._bootstrap,
                        group_id=self._group_id,
                        enable_auto_commit=True,
                        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                    )
                    await consumer.start()
                    self._consumer = consumer
        return self._consumer

    async def enqueue(self, payload: Dict[str, Any]) -> None:
        producer = await self._ensure_producer()
        await producer.send_and_wait(self._topic, payload)

    async def dequeue(self, timeout: Optional[int] = None) -> Optional[Dict[str, Any]]:
        consumer = await self._ensure_consumer()
        try:
            if timeout:
                msg = await asyncio.wait_for(consumer.getone(), timeout=timeout)
            else:
                msg = await consumer.getone()
            return msg.value
        except asyncio.TimeoutError:
            return None

def _build_queue() -> TaskQueue:
    backend = (getattr(settings, "TASK_QUEUE_BACKEND", "memory") or "memory").lower()
    if backend == "redis":
        return RedisTaskQueue(
            getattr(settings, "REDIS_URL", "redis://localhost:6379/0"),
            getattr(settings, "REDIS_QUEUE_KEY", "docstream:tasks"),
        )
    if backend == "kafka":
        return KafkaTaskQueue(
            getattr(settings, "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            getattr(settings, "KAFKA_TASK_TOPIC", "docstream.tasks"),
            getattr(settings, "KAFKA_CONSUMER_GROUP", "docstream-workers"),
        )
    return InMemoryTaskQueue()

task_queue: TaskQueue = _build_queue()

__all__ = ["task_queue", "TaskQueue", "InMemoryTaskQueue", "RedisTaskQueue", "KafkaTaskQueue"]
