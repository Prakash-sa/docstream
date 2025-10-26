import asyncio
from docstream.core.job_store import InMemoryJobStore

def test_job_store_transitions():
    asyncio.run(_exercise_success())

def test_job_store_failure_bubbles_up():
    asyncio.run(_exercise_failure())

async def _exercise_success():
    store = InMemoryJobStore()
    await store.create_job("job-1", [("f1", "a.pdf"), ("f2", "b.png")], tenant_id="tenant-a", region="us-central1")
    await store.mark_job_running("job-1")
    await store.update_file("job-1", "f1", state="RUNNING", pages_total=2)
    await store.update_file("job-1", "f1", state="DONE", pages_done=2)
    await store.update_file("job-1", "f2", state="DONE", pages_total=1, pages_done=1)

    snapshot = await store.snapshot("job-1")
    assert snapshot is not None
    assert snapshot["state"] == "DONE"
    assert snapshot["pages_total"] == 3
    assert snapshot["pages_done"] == 3
    assert len(snapshot["files"]) == 2
    assert snapshot["tenant_id"] == "tenant-a"
    assert snapshot["region"] == "us-central1"

async def _exercise_failure():
    store = InMemoryJobStore()
    await store.create_job("job-2", [("f1", "c.pdf")], tenant_id="tenant-a", region="us-central1")
    await store.mark_job_running("job-2")
    await store.update_file("job-2", "f1", state="FAILED", error="boom")

    snapshot = await store.snapshot("job-2")
    assert snapshot is not None
    assert snapshot["state"] == "FAILED"
    assert snapshot["error"] == "boom"

def test_job_store_list_paginates():
    asyncio.run(_exercise_list())

async def _exercise_list():
    store = InMemoryJobStore()
    for idx in range(5):
        job_id = f"job-{idx}"
        await store.create_job(job_id, [(f"f{idx}", f"{idx}.pdf")], tenant_id="tenant-a", region="us-central1")
        await store.mark_job_running(job_id)
        await store.update_file(job_id, f"f{idx}", state="DONE", pages_total=1, pages_done=1)
    page = await store.list_jobs("tenant-a", limit=2)
    assert page["total"] == 5
    assert len(page["items"]) == 2
    assert page["next_offset"] == 2
    for item in page["items"]:
        assert item["tenant_id"] == "tenant-a"
