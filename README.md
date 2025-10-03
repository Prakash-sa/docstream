# DocStream — Async Document Intake, OCR, and PII Redaction

Production-grade document intake & processing pipeline:
- **FastAPI** upload & job status endpoints
- **Async orchestration** with `asyncio`
- **Durable job ledger + queue** (Redis-ready) so API & workers can scale independently
- **Multiprocessing** workers for CPU-bound OCR & redaction
- **OCR** via Tesseract (`pytesseract`) on PDF/images
- **Regex-based PII detection** (email, phone, SSN, credit card), with bounding-box redaction
- **Pluggable storage** (local FS by default)
- **Structured logging** and configurable settings

## Quick Start (macOS & Linux)

```bash
# 1) System deps (Debian/Ubuntu example)
sudo apt-get update && sudo apt-get install -y tesseract-ocr libtesseract-dev poppler-utils

# macOS (Homebrew)
brew install tesseract poppler

# 2) Python deps
python -m venv .venv && source .venv/bin/activate
pip install -e .

# 3) Environment
cp .env.example .env

# 4) Run API (uses API key auth; update DOCSTREAM_API_KEYS or export X-API-Key header)
uvicorn docstream.app.main:app --reload

# 5) In a new shell, run the worker fleet (one process per machine/container)
python -m docstream.workers.runner

# 6) Upload one or many PDFs/images in a single batch (include your API key)
curl -F "files=@/path/to/sample.pdf" \
     -F "files=@/path/to/another.png" \
     -H "X-API-Key: local-dev-key" \
     http://localhost:8000/v1/intake

# 7) Check job status or list jobs
curl -H "X-API-Key: local-dev-key" http://localhost:8000/v1/jobs/<job_id>
curl -H "X-API-Key: local-dev-key" "http://localhost:8000/v1/jobs?limit=50"
```

Outputs land in `./var/` by default:
- `var/original/<job_id>/` original upload
- `var/processed/<job_id>/` redacted images + merged PDF
- `var/artifacts/<job_id>/` plain text + metadata JSON

## Why this design?
- Clean module boundaries (`services/`, `workers/`, `models/`)
- Async I/O in the API layer; CPU work in isolated worker processes
- Multi-tenant aware intake with per-file and per-page progress tracking
- Deterministic, resumable page processing; idempotent storage paths
- Job store, metadata DB, & task queue abstractions that can be swapped with Redis/Kafka/SQL for planetary scale
- Testable units with pure functions for PII detection/redaction

### Built for bursty Google-scale loads
- **Backpressure aware:** configurable API-side limits, worker concurrency, and queue depth keep uploads responsive even under billions of queued docs.
- **Shared worker pool:** long-lived `ProcessPoolExecutor` avoids forking per page and keeps CPU utilization near-constant.
- **Pluggable job ledger & queue:** swap the in-memory defaults for Redis/Kafka to coordinate thousands of API pods and worker fleets without code changes.
- **Per-file artifact isolation:** every upload gets its own directory (`var/*/<job>/<file_id>`), so a single noisy document never blocks the rest of the batch.
- **Horizontal workers:** stateless `docstream.workers.runner` processes pop tasks off the queue, so you can autoscale workers independently from the API tier.
- **Regional awareness:** every job ID is prefixed by region, and metadata is dual-written to Redis + SQL so you can fan out across multiple regions and replay in DR drills.

## Security & multi-tenancy
- Configure `DOCSTREAM_API_KEYS='{"tenant-a":"<key>", "admin":"<key>"}'` to issue keyed access. Every request must send `X-API-Key`.
- Jobs, storage paths, and metrics are tagged with `tenant_id` and `region`, and the `/v1/jobs*` endpoints enforce tenant scoping automatically.
- Extend scopes (e.g., admin, read-only) by parsing the `tenant.scopes` array provided by `docstream.core.auth`.

## Storage & durability
- Local disk remains the hot tier for OCR performance. Set `DOCSTREAM_STORAGE_BACKEND=s3` plus `DOCSTREAM_S3_BUCKET`, `DOCSTREAM_S3_PREFIX`, and optional `DOCSTREAM_S3_KMS_KEY_ID` to replicate originals + artifacts into object storage for cross-region restore.
- Metadata (job states) is mirrored to SQL via `DOCSTREAM_DATABASE_URL` (SQLite by default; point at Postgres/Cloud SQL for HA).
- `docstream.workers.retention` enforces `DOCSTREAM_RETENTION_DAYS` and purges on-disk copies once they age out (artifacts remain in S3).

## Queue backends
- Default in-memory queue is great for unit tests.
- `DOCSTREAM_TASK_QUEUE_BACKEND=redis` wires in Redis lists (with blocking pop) for regional HA.
- `DOCSTREAM_TASK_QUEUE_BACKEND=kafka` switches to Kafka (configure `DOCSTREAM_KAFKA_BOOTSTRAP_SERVERS`, `DOCSTREAM_KAFKA_TASK_TOPIC`, `DOCSTREAM_KAFKA_CONSUMER_GROUP`) so hundreds of worker pods can chew through billions of tasks with ordering & replay guarantees.

## Configuration
See `.env.example` for tunables (concurrency, storage root, log level).

Key knobs for high-throughput workloads:
- `DOCSTREAM_MAX_FILES_PER_JOB` — cap batch fan-in to keep memory bounded.
- `DOCSTREAM_MAX_ACTIVE_JOBS` — API-side guardrail; back pressure before exhausting RAM.
- `DOCSTREAM_MAX_INFLIGHT_FILES` — per-job concurrency for multi-file batches (worker-side).
- `DOCSTREAM_WORKERS` — number of OCR/redaction processes spawned per worker pod.
- `DOCSTREAM_WORKER_CONCURRENCY` — concurrent queue tasks handled per worker process.
- `DOCSTREAM_JOB_STORE_BACKEND` — `memory` (default) or `redis` for durable progress.
- `DOCSTREAM_TASK_QUEUE_BACKEND` — `memory` or `redis` for cross-node task distribution.
- `DOCSTREAM_REDIS_URL` — Redis connection string when the Redis backend is enabled.
- `DOCSTREAM_REDIS_QUEUE_KEY` — Redis list key for enqueued file tasks.
- `DOCSTREAM_KAFKA_BOOTSTRAP_SERVERS` / `DOCSTREAM_KAFKA_TASK_TOPIC` / `DOCSTREAM_KAFKA_CONSUMER_GROUP` — knobs for the Kafka task queue backend.
- `DOCSTREAM_JOB_TTL_SECONDS` — automatic expiry for completed job metadata.
- `DOCSTREAM_ENABLE_METRICS` / `DOCSTREAM_METRICS_EXPORTER` — turn OpenTelemetry metrics on/off or select exporter (console by default).
- `DOCSTREAM_METRICS_INTERVAL_SECONDS` — export interval for metrics readers.
- `DOCSTREAM_STORAGE_BACKEND` — `local` or `s3` (with `DOCSTREAM_S3_*` vars) for artifact replication.
- `DOCSTREAM_DATABASE_URL` — SQLModel-compatible connection string for the metadata ledger.
- `DOCSTREAM_API_KEYS` — JSON dict of `{tenant_id: api_key}` for zero-trust API access.
- `DOCSTREAM_RETENTION_DAYS` — how long to keep on-disk copies before `docstream.workers.retention` purges them.

To enable Redis-backed job tracking + queue:

```bash
export DOCSTREAM_JOB_STORE_BACKEND=redis
export DOCSTREAM_TASK_QUEUE_BACKEND=redis
export DOCSTREAM_REDIS_URL="redis://localhost:6379/0"
uvicorn docstream.app.main:app --reload
python -m docstream.workers.runner
```

To go full cloud-native (Redis + Kafka + S3):

```bash
export DOCSTREAM_JOB_STORE_BACKEND=redis
export DOCSTREAM_TASK_QUEUE_BACKEND=kafka
export DOCSTREAM_REDIS_URL="redis://redis.default.svc:6379/0"
export DOCSTREAM_KAFKA_BOOTSTRAP_SERVERS="kafka:9092"
export DOCSTREAM_STORAGE_BACKEND=s3
export DOCSTREAM_S3_BUCKET="my-docstream-bucket"
export DOCSTREAM_API_KEYS='{"tenant-a":"super-secret"}'
uvicorn docstream.app.main:app --host 0.0.0.0 --port 8080
python -m docstream.workers.runner
```

## Observability
- **Metrics:** OpenTelemetry counters & histograms (`docstream.*`) capture jobs submitted, files processed/failed, and per-file latency. By default they ship to stdout; point `DOCSTREAM_METRICS_EXPORTER` to your preferred backend by swapping the exporter implementation in `docstream/core/telemetry.py`.
- **Logging:** Structured via `structlog` so logs remain machine-parseable (JSON) across API & worker fleets.
- **Job listings:** `/v1/jobs?limit=...&cursor=...` gives paginated visibility into the backlog; useful for control-plane dashboards.
- **SQL metadata:** `docstream.core.database` writes every state transition to SQL so BI/analytics teams can join against billing, SLAs, or retention policies.

## Deployment
- **Kubernetes:** See `deploy/kubernetes/` for reference manifests (API Deployment + HPA, Worker Deployment, Redis, and Kafka Strimzi stub). Plug in your image registry + secrets, then `kubectl apply`.
- **Retention & chaos drills:** run `make retention` (or cron the module) to enforce data lifecycle, and wire your chaos tooling against Redis/Kafka to validate end-to-end retries.

## Running tests
```bash
pytest
```
