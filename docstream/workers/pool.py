from __future__ import annotations
import asyncio
from concurrent.futures import ProcessPoolExecutor
from io import BytesIO
import threading
from typing import Any, Dict, List, Tuple
from PIL import Image
from ..core.config import settings
from ..services.ocr import ocr_image, redact_on_image
from ..services.redaction import map_spans_to_boxes

_EXECUTOR: ProcessPoolExecutor | None = None
_EXECUTOR_LOCK = threading.Lock()

def _get_executor() -> ProcessPoolExecutor:
    global _EXECUTOR
    if _EXECUTOR is None:
        with _EXECUTOR_LOCK:
            if _EXECUTOR is None:
                _EXECUTOR = ProcessPoolExecutor(max_workers=settings.WORKERS)
    return _EXECUTOR

def _proc_page(image_bytes: bytes, index: int) -> Tuple[bytes, Dict[str, Any]]:
    img = Image.open(BytesIO(image_bytes))
    ocr = ocr_image(img)
    boxes = map_spans_to_boxes(ocr["text"], ocr["data"])
    red = redact_on_image(img, boxes)

    buf = BytesIO()
    red.save(buf, format="PNG")
    buf.seek(0)

    artifact = {
        "page": index,
        "text": ocr["text"],
        "redactions": [
            {"bbox": [x, y, w, h], "label": "PII"} for (x, y, w, h) in boxes
        ],
    }
    return buf.read(), artifact

async def process_pages_multiproc(images: List[Image.Image]):
    loop = asyncio.get_event_loop()
    executor = _get_executor()

    def to_bytes(img: Image.Image) -> bytes:
        stream = BytesIO()
        img.save(stream, format="PNG")
        return stream.getvalue()

    payloads = [(to_bytes(img), i) for i, img in enumerate(images)]
    tasks = [
        loop.run_in_executor(executor, _proc_page, payload, index)
        for payload, index in payloads
    ]

    results = await asyncio.gather(*tasks)
    results.sort(key=lambda item: item[1]["page"])
    redacted_images = [_image_from_bytes(buf) for buf, _ in results]
    page_artifacts = [artifact for _, artifact in results]
    return redacted_images, page_artifacts

def _image_from_bytes(data: bytes) -> Image.Image:
    img = Image.open(BytesIO(data))
    return img.convert("RGB")
