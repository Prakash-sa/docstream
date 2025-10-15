from __future__ import annotations
from time import perf_counter
from typing import Optional
try:  # pragma: no cover - optional dependency
    from opentelemetry import metrics
    from opentelemetry.metrics import Counter, Histogram, Meter
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import (
        ConsoleMetricExporter,
        PeriodicExportingMetricReader,
    )
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.resources import SERVICE_NAME as OT_SERVICE_NAME
    _OTEL_AVAILABLE = True
except ImportError:  # pragma: no cover
    metrics = None  # type: ignore
    Counter = Histogram = Meter = MeterProvider = None  # type: ignore
    ConsoleMetricExporter = PeriodicExportingMetricReader = Resource = None  # type: ignore
    OT_SERVICE_NAME = "service.name"  # type: ignore
    _OTEL_AVAILABLE = False

try:  # pragma: no cover - optional when settings unavailable
    from .config import settings  # type: ignore
except Exception:  # pragma: no cover
    settings = None  # type: ignore

class Telemetry:
    def __init__(self) -> None:
        self._initialized = False
        self._meter: Optional[Meter] = None
        self._jobs_submitted: Optional[Counter] = None
        self._files_enqueued: Optional[Counter] = None
        self._files_processed: Optional[Counter] = None
        self._files_failed: Optional[Counter] = None
        self._processing_latency: Optional[Histogram] = None

    def init(self, service_name: str) -> None:
        if (
            self._initialized
            or not getattr(settings, "ENABLE_METRICS", True)
            or not _OTEL_AVAILABLE
        ):
            return
        exporter = ConsoleMetricExporter()
        interval_ms = max(1, getattr(settings, "METRICS_INTERVAL_SECONDS", 10)) * 1000
        reader = PeriodicExportingMetricReader(
            exporter, export_interval_millis=interval_ms
        )
        provider = MeterProvider(
            resource=Resource.create({OT_SERVICE_NAME: f"docstream-{service_name}"}),
            metric_readers=[reader],
        )
        metrics.set_meter_provider(provider)
        self._meter = metrics.get_meter("docstream")
        self._jobs_submitted = self._meter.create_counter(
            "docstream.jobs.submitted", unit="1", description="Jobs submitted via intake"
        )
        self._files_enqueued = self._meter.create_counter(
            "docstream.files.enqueued", unit="1", description="Files queued for processing"
        )
        self._files_processed = self._meter.create_counter(
            "docstream.files.processed", unit="1", description="Files processed successfully"
        )
        self._files_failed = self._meter.create_counter(
            "docstream.files.failed", unit="1", description="Files that failed processing"
        )
        self._processing_latency = self._meter.create_histogram(
            "docstream.file.processing_ms",
            unit="ms",
            description="End-to-end processing time per file",
        )
        self._initialized = True

    def record_job_submitted(self, count: int = 1) -> None:
        if self._jobs_submitted:
            self._jobs_submitted.add(count)

    def record_files_enqueued(self, count: int) -> None:
        if self._files_enqueued and count:
            self._files_enqueued.add(count)

    def record_file_processed(self) -> None:
        if self._files_processed:
            self._files_processed.add(1)

    def record_file_failed(self) -> None:
        if self._files_failed:
            self._files_failed.add(1)

    def record_processing_latency(self, milliseconds: float) -> None:
        if self._processing_latency:
            self._processing_latency.record(milliseconds)

telemetry = Telemetry()

class Timer:
    def __enter__(self):
        self._start = perf_counter()
        return self
    def __exit__(self, exc_type, exc, tb):
        self.duration_ms = (perf_counter() - self._start) * 1000
        return False

__all__ = ["telemetry", "Timer"]
