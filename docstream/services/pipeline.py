from __future__ import annotations
import uuid
from typing import Dict, List, Optional, Sequence
from fastapi import UploadFile
from ..core.config import settings
from ..core.job_store import job_store
from ..core.task_queue import task_queue
from ..core.telemetry import telemetry
from ..core.database import record_job_state
from .storage import save_upload

async def submit_job(job_id: str, files: Sequence[UploadFile], tenant_id: str) -> None:
    if not files:
        raise ValueError("At least one file is required")
    if len(files) > settings.MAX_FILES_PER_JOB:
        raise ValueError(
            f"Too many files. Max per job is {settings.MAX_FILES_PER_JOB}"
        )

    saved: List[Dict[str, object]] = []
    for index, upload in enumerate(files):
        file_id = f"{index:04d}-{uuid.uuid4().hex[:6]}"
        saved_path = save_upload(job_id, file_id, upload.file, upload.filename)
        saved.append(
            {
                "file_id": file_id,
                "filename": upload.filename or f"upload_{index}",
                "path": str(saved_path),
            }
        )

    await job_store.create_job(
        job_id,
        [(s["file_id"], s["filename"]) for s in saved],
        tenant_id=tenant_id,
        region=settings.REGION,
    )
    await record_job_state(job_id, tenant_id, settings.REGION, state="QUEUED")
    telemetry.record_job_submitted()
    telemetry.record_files_enqueued(len(saved))
    for record in saved:
        payload = {
            "job_id": job_id,
            "tenant_id": tenant_id,
            "region": settings.REGION,
            **record,
        }
        await task_queue.enqueue(payload)
    await job_store.mark_job_running(job_id)
    await record_job_state(job_id, tenant_id, settings.REGION, state="RUNNING")

async def get_job_status(job_id: str, tenant_id: str) -> Optional[Dict[str, object]]:
    snapshot = await job_store.snapshot(job_id)
    if snapshot and snapshot["tenant_id"] == tenant_id:
        return snapshot
    return None

async def list_jobs(tenant_id: str, offset: int = 0, limit: int = 20) -> Dict[str, object]:
    return await job_store.list_jobs(tenant_id=tenant_id, offset=offset, limit=limit)
