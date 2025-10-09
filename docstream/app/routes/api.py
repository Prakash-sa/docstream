import uuid
from typing import List, Optional
from fastapi import APIRouter, UploadFile, File, HTTPException, Query, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from ...core.config import settings
from ...core.logging import log
from ...core.auth import TenantContext, get_current_tenant
from ...models.dto import JobListResponse, JobSummary
from ...services.pipeline import submit_job, get_job_status, list_jobs

router = APIRouter()

class IntakeResponse(BaseModel):
    job_id: str
    files: List[str]

@router.post("/intake", response_model=IntakeResponse)
async def intake(
    files: List[UploadFile] = File(...),
    tenant: TenantContext = Depends(get_current_tenant),
):
    if not files:
        raise HTTPException(status_code=400, detail="At least one file required")
    if len(files) > settings.MAX_FILES_PER_JOB:
        raise HTTPException(status_code=413, detail="Too many files in a single job")
    max_bytes = settings.MAX_FILE_MB * 1024 * 1024
    for upload in files:
        if getattr(upload, "size", None) and upload.size > max_bytes:
            raise HTTPException(status_code=413, detail="File too large")
    job_id = f"{settings.REGION}-{uuid.uuid4().hex}"
    try:
        await submit_job(job_id, files, tenant_id=tenant.tenant_id)
        return IntakeResponse(
            job_id=job_id,
            files=[upload.filename or "upload" for upload in files],
        )
    except Exception as e:
        log.exception("failed_intake", job_id=job_id, error=str(e))
        raise HTTPException(status_code=500, detail="Failed to submit job")

@router.get("/jobs/{job_id}")
async def job_status(
    job_id: str,
    tenant: TenantContext = Depends(get_current_tenant),
):
    status = await get_job_status(job_id, tenant.tenant_id)
    if not status:
        raise HTTPException(status_code=404, detail="Job not found")
    return JSONResponse(status)

@router.get("/jobs", response_model=JobListResponse)
async def job_index(
    cursor: Optional[int] = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=100),
    tenant: TenantContext = Depends(get_current_tenant),
):
    page = await list_jobs(tenant.tenant_id, offset=cursor or 0, limit=limit)
    return JobListResponse(
        items=[JobSummary(**item) for item in page["items"]],
        total=page["total"],
        next_cursor=page["next_offset"],
    )
