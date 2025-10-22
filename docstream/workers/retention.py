from __future__ import annotations
import shutil
import time
from pathlib import Path
from ..core.config import settings
from ..core.logging import log
from ..services.storage import ROOT

def purge(path: Path, cutoff: float) -> None:
    if not path.exists():
        return
    for child in path.iterdir():
        try:
            if child.is_dir():
                if child.stat().st_mtime < cutoff:
                    shutil.rmtree(child, ignore_errors=True)
                    log.info("retention_removed_dir", path=str(child))
        except Exception as exc:
            log.error("retention_remove_failed", path=str(child), error=str(exc))

def run_retention() -> None:
    cutoff = time.time() - (settings.RETENTION_DAYS * 86400)
    for tier in ["original", "processed", "artifacts"]:
        purge(ROOT / tier, cutoff)

if __name__ == "__main__":
    run_retention()
