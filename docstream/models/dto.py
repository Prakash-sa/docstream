from pydantic import BaseModel
from typing import Any, Dict, List, Optional

class PageArtifact(BaseModel):
    page: int
    text: str
    redactions: List[Dict[str, Any]]  # [{'bbox': [x,y,w,h], 'label': 'EMAIL'}]

class FileStatus(BaseModel):
    file_id: str
    filename: str
    state: str
    pages_total: int = 0
    pages_done: int = 0
    result_paths: Optional[Dict[str, str]] = None
    error: Optional[str] = None

class JobStatus(BaseModel):
    job_id: str
    state: str  # QUEUED, RUNNING, DONE, FAILED
    pages_total: int = 0
    pages_done: int = 0
    files: List[FileStatus]
    error: Optional[str] = None
    created_at: float
    updated_at: float
    tenant_id: str
    region: str

class JobSummary(BaseModel):
    job_id: str
    state: str
    pages_total: int
    pages_done: int
    created_at: float
    updated_at: float
    error: Optional[str] = None
    tenant_id: str
    region: str

class JobListResponse(BaseModel):
    items: List[JobSummary]
    total: int
    next_cursor: Optional[int]
