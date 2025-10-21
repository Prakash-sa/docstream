from __future__ import annotations
import re
import shutil
from pathlib import Path
from typing import BinaryIO, Optional
from ..core.config import settings

try:  # pragma: no cover - optional dependency
    import boto3
except ImportError:  # pragma: no cover
    boto3 = None

ROOT = Path(settings.STORAGE_ROOT)
ORIG = ROOT / "original"
PROC = ROOT / "processed"
ARTF = ROOT / "artifacts"

for p in [ORIG, PROC, ARTF]:
    p.mkdir(parents=True, exist_ok=True)

def job_dir(job_id: str) -> dict[str, Path]:
    d = {
        "root": ROOT,
        "orig": ORIG / job_id,
        "proc": PROC / job_id,
        "artf": ARTF / job_id,
    }
    for v in d.values():
        if isinstance(v, Path):
            v.mkdir(parents=True, exist_ok=True)
    return d

def file_paths(job_id: str, file_id: str) -> dict[str, Path]:
    base = job_dir(job_id)
    scoped = {
        "orig": base["orig"] / file_id,
        "proc": base["proc"] / file_id,
        "artf": base["artf"] / file_id,
    }
    for path in scoped.values():
        path.mkdir(parents=True, exist_ok=True)
    return scoped

def _safe_filename(name: str | None) -> str:
    candidate = Path(name or "upload").name
    sanitized = re.sub(r"[^A-Za-z0-9._-]", "_", candidate)
    return sanitized or "upload"

class StorageBackend:
    def save_upload(self, job_id: str, file_id: str, fileobj: BinaryIO, filename: str | None) -> Path:
        raise NotImplementedError

    def replicate(self, job_id: str, file_id: str, category: str, path: Path) -> None:
        return None

class LocalStorageBackend(StorageBackend):
    def save_upload(self, job_id: str, file_id: str, fileobj: BinaryIO, filename: str | None) -> Path:
        paths = file_paths(job_id, file_id)
        target = paths["orig"] / _safe_filename(filename)
        with open(target, "wb") as f:
            shutil.copyfileobj(fileobj, f)
        return target

class S3ReplicatingStorage(LocalStorageBackend):
    def __init__(self, bucket: str, prefix: str, kms_key: Optional[str] = None):
        if not boto3:
            raise RuntimeError("boto3 required for S3 storage backend. Install boto3.")
        self._bucket = bucket
        self._prefix = prefix.strip("/")
        self._kms_key = kms_key
        self._client = boto3.client("s3")

    def _key(self, job_id: str, file_id: str, category: str, filename: str) -> str:
        return f"{self._prefix}/{job_id}/{file_id}/{category}/{filename}"

    def replicate(self, job_id: str, file_id: str, category: str, path: Path) -> None:
        extra_args = {"ServerSideEncryption": "AES256"}
        if self._kms_key:
            extra_args = {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": self._kms_key}
        key = self._key(job_id, file_id, category, path.name)
        self._client.upload_file(str(path), self._bucket, key, ExtraArgs=extra_args)

def _build_backend() -> StorageBackend:
    backend = settings.STORAGE_BACKEND.lower()
    if backend == "s3":
        if not settings.S3_BUCKET:
            raise RuntimeError("S3_BUCKET must be set for S3 storage backend")
        return S3ReplicatingStorage(settings.S3_BUCKET, settings.S3_PREFIX, settings.S3_KMS_KEY_ID)
    return LocalStorageBackend()

_BACKEND = _build_backend()

def save_upload(job_id: str, file_id: str, fileobj: BinaryIO, filename: str | None) -> Path:
    path = _BACKEND.save_upload(job_id, file_id, fileobj, filename)
    replicate_artifact(job_id, file_id, path, "original")
    return path

def replicate_artifact(job_id: str, file_id: str, path: Path, category: str) -> None:
    try:
        _BACKEND.replicate(job_id, file_id, category, path)
    except Exception:
        # Replication best-effort; failures should not break processing pipeline
        pass
