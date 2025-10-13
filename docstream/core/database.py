from __future__ import annotations
import asyncio
import time
from sqlmodel import Field, SQLModel, Session, create_engine, select
from .config import settings

class JobRecord(SQLModel, table=True):
    job_id: str = Field(primary_key=True)
    tenant_id: str
    region: str
    state: str
    created_at: float = Field(default_factory=lambda: time.time())
    updated_at: float = Field(default_factory=lambda: time.time())

engine = create_engine(settings.DATABASE_URL, echo=False)
SQLModel.metadata.create_all(engine)

def _upsert_job(job_id: str, tenant_id: str, region: str, state: str) -> None:
    with Session(engine) as session:
        record = session.get(JobRecord, job_id)
        now = time.time()
        if record is None:
            record = JobRecord(
                job_id=job_id,
                tenant_id=tenant_id,
                region=region,
                state=state,
                created_at=now,
                updated_at=now,
            )
            session.add(record)
        else:
            record.state = state
            record.updated_at = now
        session.commit()

async def record_job_state(job_id: str, tenant_id: str, region: str, state: str) -> None:
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, _upsert_job, job_id, tenant_id, region, state)

async def list_job_records(tenant_id: str, limit: int = 100):
    loop = asyncio.get_running_loop()
    def _fetch():
        with Session(engine) as session:
            statement = (
                select(JobRecord)
                .where(JobRecord.tenant_id == tenant_id)
                .order_by(JobRecord.updated_at.desc())
                .limit(limit)
            )
            return session.exec(statement).all()
    return await loop.run_in_executor(None, _fetch)

__all__ = ["record_job_state", "list_job_records", "JobRecord"]
