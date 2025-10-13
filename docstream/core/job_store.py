from __future__ import annotations
import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Protocol, Tuple

try:  # pragma: no cover - optional dependency
    from redis import asyncio as redis_async
except ImportError:  # pragma: no cover - optional dependency
    redis_async = None  # type: ignore

try:  # pragma: no cover - used for default wiring
    from .config import settings  # type: ignore
except Exception:  # pragma: no cover - fallback for tests without deps
    settings = None  # type: ignore

@dataclass
class FileProgress:
    file_id: str
    filename: str
    state: str = "QUEUED"
    pages_total: int = 0
    pages_done: int = 0
    result_paths: Optional[Dict[str, str]] = None
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "file_id": self.file_id,
            "filename": self.filename,
            "state": self.state,
            "pages_total": self.pages_total,
            "pages_done": self.pages_done,
            "result_paths": self.result_paths,
            "error": self.error,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "FileProgress":
        return cls(
            file_id=data["file_id"],
            filename=data.get("filename", data["file_id"]),
            state=data.get("state", "QUEUED"),
            pages_total=int(data.get("pages_total", 0) or 0),
            pages_done=int(data.get("pages_done", 0) or 0),
            result_paths=data.get("result_paths"),
            error=data.get("error"),
        )

@dataclass
class JobProgress:
    job_id: str
    tenant_id: str
    region: str
    state: str = "QUEUED"
    files: Dict[str, FileProgress] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "job_id": self.job_id,
            "state": self.state,
            "files": {fid: fp.to_dict() for fid, fp in self.files.items()},
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "error": self.error,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "JobProgress":
        files = {
            fid: FileProgress.from_dict(fp) for fid, fp in data.get("files", {}).items()
        }
        return cls(
            job_id=data["job_id"],
            tenant_id=data.get("tenant_id", "unknown"),
            region=data.get("region", getattr(settings, "REGION", "us-central1")),
            state=data.get("state", "QUEUED"),
            files=files,
            created_at=float(data.get("created_at", time.time())),
            updated_at=float(data.get("updated_at", time.time())),
            error=data.get("error"),
        )

class JobStore(Protocol):
    async def create_job(
        self, job_id: str, files: Iterable[Tuple[str, str]], *, tenant_id: str, region: str
    ) -> None: ...
    async def mark_job_running(self, job_id: str) -> None: ...
    async def mark_job_failed(self, job_id: str, error: str) -> None: ...
    async def update_file(
        self,
        job_id: str,
        file_id: str,
        *,
        state: Optional[str] = None,
        pages_total: Optional[int] = None,
        pages_done: Optional[int] = None,
        result_paths: Optional[Dict[str, str]] = None,
        error: Optional[str] = None,
    ) -> None: ...
    async def snapshot(self, job_id: str) -> Optional[Dict[str, Any]]: ...
    async def list_jobs(self, tenant_id: str, offset: int = 0, limit: int = 20) -> Dict[str, Any]: ...

def _snapshot(job: JobProgress) -> Dict[str, Any]:
    files: List[Dict[str, Any]] = []
    total_pages = 0
    done_pages = 0
    for file_id in sorted(job.files.keys()):
        fp = job.files[file_id]
        files.append(fp.to_dict())
        total_pages += fp.pages_total
        done_pages += fp.pages_done
    return {
        "job_id": job.job_id,
        "state": job.state,
        "tenant_id": job.tenant_id,
        "region": job.region,
        "files": files,
        "pages_total": total_pages,
        "pages_done": done_pages,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
        "error": job.error,
    }

def _summary(job: JobProgress) -> Dict[str, Any]:
    total_pages = sum(f.pages_total for f in job.files.values())
    done_pages = sum(f.pages_done for f in job.files.values())
    return {
        "job_id": job.job_id,
        "state": job.state,
        "pages_total": total_pages,
        "pages_done": done_pages,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
        "error": job.error,
        "tenant_id": job.tenant_id,
        "region": job.region,
    }

def _refresh(job: JobProgress) -> None:
    states = [f.state for f in job.files.values()]
    if any(state == "FAILED" for state in states):
        job.state = "FAILED"
        if not job.error:
            job.error = next((f.error for f in job.files.values() if f.error), None)
    elif states and all(state == "DONE" for state in states):
        job.state = "DONE"
    elif any(state == "RUNNING" for state in states):
        job.state = "RUNNING"
    else:
        job.state = "QUEUED"
    job.updated_at = time.time()

class InMemoryJobStore(JobStore):
    def __init__(self) -> None:
        self._jobs: Dict[str, JobProgress] = {}
        self._lock = threading.RLock()

    async def create_job(
        self, job_id: str, files: Iterable[Tuple[str, str]], *, tenant_id: str, region: str
    ) -> None:
        with self._lock:
            if job_id in self._jobs:
                raise ValueError(f"Job {job_id} already exists")
            job = JobProgress(job_id=job_id, tenant_id=tenant_id, region=region)
            for file_id, filename in files:
                job.files[file_id] = FileProgress(file_id=file_id, filename=filename)
            self._jobs[job_id] = job

    async def mark_job_running(self, job_id: str) -> None:
        with self._lock:
            job = self._require(job_id)
            if job.state == "QUEUED":
                job.state = "RUNNING"
            job.updated_at = time.time()

    async def mark_job_failed(self, job_id: str, error: str) -> None:
        with self._lock:
            job = self._require(job_id)
            job.state = "FAILED"
            job.error = error
            job.updated_at = time.time()

    async def update_file(
        self,
        job_id: str,
        file_id: str,
        *,
        state: Optional[str] = None,
        pages_total: Optional[int] = None,
        pages_done: Optional[int] = None,
        result_paths: Optional[Dict[str, str]] = None,
        error: Optional[str] = None,
    ) -> None:
        with self._lock:
            job = self._require(job_id)
            file_state = job.files.get(file_id)
            if not file_state:
                raise KeyError(f"File {file_id} not registered for job {job_id}")
            if state:
                file_state.state = state
            if pages_total is not None:
                file_state.pages_total = pages_total
            if pages_done is not None:
                file_state.pages_done = pages_done
            if result_paths is not None:
                file_state.result_paths = result_paths
            if error is not None:
                file_state.error = error
            _refresh(job)

    async def snapshot(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return None
            return _snapshot(job)

    async def list_jobs(self, tenant_id: str, offset: int = 0, limit: int = 20) -> Dict[str, Any]:
        with self._lock:
            ordered = sorted(
                [j for j in self._jobs.values() if j.tenant_id == tenant_id],
                key=lambda j: j.updated_at,
                reverse=True,
            )
            total = len(ordered)
            page = ordered[offset : offset + limit]
            items = [_summary(job) for job in page]
            next_offset = offset + len(page)
            if next_offset >= total:
                next_offset = None
            return {"items": items, "total": total, "next_offset": next_offset}

    def _require(self, job_id: str) -> JobProgress:
        job = self._jobs.get(job_id)
        if not job:
            raise KeyError(f"Job {job_id} not found")
        return job

class RedisJobStore(JobStore):
    def __init__(self, url: str, namespace: str, ttl_seconds: Optional[int] = None) -> None:
        if not redis_async:
            raise RuntimeError(
                "Redis backend requested but redis>=5 is not installed. "
                "Install with `pip install redis>=5`."
            )
        self._redis = redis_async.Redis.from_url(url, decode_responses=True)
        self._namespace = namespace
        self._ttl = ttl_seconds

    async def create_job(
        self, job_id: str, files: Iterable[Tuple[str, str]], *, tenant_id: str, region: str
    ) -> None:
        job = JobProgress(job_id=job_id, tenant_id=tenant_id, region=region)
        for file_id, filename in files:
            job.files[file_id] = FileProgress(file_id=file_id, filename=filename)
        payload = self._serialize(job)
        created = await self._redis.set(self._job_key(job_id), payload, nx=True, ex=self._ttl)
        if not created:
            raise ValueError(f"Job {job_id} already exists")
        await self._redis.zadd(self._index_key(), {job_id: job.created_at})
        await self._redis.zadd(self._tenant_index_key(tenant_id), {job_id: job.created_at})

    async def mark_job_running(self, job_id: str) -> None:
        job = await self._load(job_id)
        if job.state == "QUEUED":
            job.state = "RUNNING"
        job.updated_at = time.time()
        await self._persist(job)

    async def mark_job_failed(self, job_id: str, error: str) -> None:
        job = await self._load(job_id)
        job.state = "FAILED"
        job.error = error
        job.updated_at = time.time()
        await self._persist(job)

    async def update_file(
        self,
        job_id: str,
        file_id: str,
        *,
        state: Optional[str] = None,
        pages_total: Optional[int] = None,
        pages_done: Optional[int] = None,
        result_paths: Optional[Dict[str, str]] = None,
        error: Optional[str] = None,
    ) -> None:
        job = await self._load(job_id)
        file_state = job.files.get(file_id)
        if not file_state:
            raise KeyError(f"File {file_id} not registered for job {job_id}")
        if state:
            file_state.state = state
        if pages_total is not None:
            file_state.pages_total = pages_total
        if pages_done is not None:
            file_state.pages_done = pages_done
        if result_paths is not None:
            file_state.result_paths = result_paths
        if error is not None:
            file_state.error = error
        _refresh(job)
        await self._persist(job)

    async def snapshot(self, job_id: str) -> Optional[Dict[str, Any]]:
        try:
            job = await self._load(job_id)
        except KeyError:
            return None
        return _snapshot(job)

    async def list_jobs(self, tenant_id: str, offset: int = 0, limit: int = 20) -> Dict[str, Any]:
        index_key = self._tenant_index_key(tenant_id)
        total = await self._redis.zcard(index_key)
        ids = await self._redis.zrevrange(
            index_key, offset, offset + limit - 1
        )
        items: List[Dict[str, Any]] = []
        for job_id in ids:
            try:
                job = await self._load(job_id)
            except KeyError:
                continue
            items.append(_summary(job))
        next_offset = offset + len(ids)
        if next_offset >= total:
            next_offset = None
        return {"items": items, "total": total, "next_offset": next_offset}

    async def _persist(self, job: JobProgress) -> None:
        payload = self._serialize(job)
        await self._redis.set(self._job_key(job.job_id), payload, ex=self._ttl)
        await self._redis.zadd(self._index_key(), {job.job_id: job.updated_at})
        await self._redis.zadd(self._tenant_index_key(job.tenant_id), {job.job_id: job.updated_at})

    async def _load(self, job_id: str) -> JobProgress:
        payload = await self._redis.get(self._job_key(job_id))
        if not payload:
            raise KeyError(f"Job {job_id} not found")
        data = json.loads(payload)
        return JobProgress.from_dict(data)

    def _job_key(self, job_id: str) -> str:
        return f"{self._namespace}:job:{job_id}"

    def _index_key(self) -> str:
        return f"{self._namespace}:jobs"

    def _tenant_index_key(self, tenant_id: str) -> str:
        return f"{self._namespace}:tenant:{tenant_id}:jobs"

    @staticmethod
    def _serialize(job: JobProgress) -> str:
        return json.dumps(job.to_dict(), separators=(",", ":"))

def _build_store() -> JobStore:
    backend = (getattr(settings, "JOB_STORE_BACKEND", "memory") or "memory").lower()
    if backend == "redis":
        return RedisJobStore(
            getattr(settings, "REDIS_URL", "redis://localhost:6379/0"),
            getattr(settings, "JOB_STORE_NAMESPACE", "docstream"),
            getattr(settings, "JOB_TTL_SECONDS", 7 * 24 * 3600),
        )
    return InMemoryJobStore()

job_store: JobStore = _build_store()

__all__ = ["job_store", "JobStore", "InMemoryJobStore", "RedisJobStore", "JobProgress", "FileProgress"]
