from __future__ import annotations
import asyncio
import json
from pathlib import Path
from typing import Dict, List
from PIL import Image
from ..core.config import settings
from ..core.database import record_job_state
from ..core.job_store import job_store
from ..core.logging import log
from ..core.telemetry import telemetry, Timer
from ..workers.pool import process_pages_multiproc
from .pdf_utils import images_to_pdf, pdf_to_images
from .storage import file_paths, replicate_artifact

async def process_file_record(job_id: str, record: Dict[str, object]) -> None:
    file_id = str(record["file_id"])
    path = Path(record["path"])
    tenant_id = str(record.get("tenant_id", "unknown"))
    region = str(record.get("region", settings.REGION))
    await job_store.update_file(job_id, file_id, state="RUNNING")
    try:
        with Timer() as timer:
            images = await _load_images(path)
            await job_store.update_file(
                job_id,
                file_id,
                pages_total=len(images),
                pages_done=0,
            )

            redacted_images, page_artifacts = await process_pages_multiproc(images)
            await job_store.update_file(
                job_id,
                file_id,
                pages_done=len(redacted_images),
            )

            paths = file_paths(job_id, file_id)
            red_pdf = paths["proc"] / "redacted.pdf"
            artifacts = paths["artf"] / "pages.json"
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None, images_to_pdf, redacted_images, str(red_pdf)
            )
            artifacts.write_text(json.dumps(page_artifacts, indent=2))
            replicate_artifact(job_id, file_id, red_pdf, "processed")
            replicate_artifact(job_id, file_id, artifacts, "artifacts")

            await job_store.update_file(
                job_id,
                file_id,
                state="DONE",
                result_paths={
                    "redacted_pdf": str(red_pdf),
                    "artifacts": str(artifacts),
                },
            )
            telemetry.record_file_processed()
            telemetry.record_processing_latency(timer.duration_ms)
    except Exception as exc:  # pragma: no cover - logging side effect
        log.exception(
            "file_processing_failed",
            job_id=job_id,
            file_id=file_id,
            error=str(exc),
        )
        await job_store.update_file(
            job_id,
            file_id,
            state="FAILED",
            error=str(exc),
        )
        telemetry.record_file_failed()
    finally:
        snapshot = await job_store.snapshot(job_id)
        if snapshot:
            await record_job_state(job_id, tenant_id, region, snapshot["state"])

async def _load_images(path: Path) -> List[Image.Image]:
    loop = asyncio.get_running_loop()
    suffix = path.suffix.lower()
    if suffix == ".pdf":
        return await loop.run_in_executor(None, pdf_to_images, str(path))
    return await loop.run_in_executor(None, _load_single_image, str(path))

def _load_single_image(path: str) -> List[Image.Image]:
    img = Image.open(path)
    return [img]
