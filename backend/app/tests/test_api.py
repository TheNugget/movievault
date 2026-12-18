import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete

from app.db import SessionLocal
from app.importers.imdb import get_or_create_source
from app.main import app
from app.models import DatasetImportSetting, ImportError, ImportJob


@pytest.mark.asyncio
async def test_live_and_database_health():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        live = await client.get("/api/v1/health/live")
        ready = await client.get("/api/v1/health/ready")
    assert live.status_code == 200
    assert live.json() == {"status": "ok"}
    assert ready.status_code == 200
    assert ready.json()["database"] == "connected"


@pytest.mark.asyncio
async def test_dataset_batch_size_can_be_configured():
    async with SessionLocal() as db:
        previous = await db.get(DatasetImportSetting, "title.basics.tsv.gz")
        previous_batch_size = previous.batch_size if previous else None
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        updated = await client.put(
            "/api/v1/imports/datasets/title.basics.tsv.gz/settings",
            json={"batch_size": 1000000},
        )
        settings = await client.get("/api/v1/imports/settings")

    assert updated.status_code == 200
    assert updated.json()["batch_size"] == 1000000
    title_setting = next(
        item for item in settings.json()["data"]
        if item["dataset_name"] == "title.basics.tsv.gz"
    )
    assert title_setting["batch_size"] == 1000000

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        invalid = await client.put(
            "/api/v1/imports/datasets/title.basics.tsv.gz/settings",
            json={"batch_size": 10},
        )
        too_large = await client.put(
            "/api/v1/imports/datasets/title.basics.tsv.gz/settings",
            json={"batch_size": 1000001},
        )
    assert invalid.status_code == 422
    assert too_large.status_code == 422
    async with SessionLocal() as db:
        if previous_batch_size is None:
            await db.execute(
                delete(DatasetImportSetting).where(
                    DatasetImportSetting.dataset_name == "title.basics.tsv.gz"
                )
            )
        else:
            setting = await db.get(DatasetImportSetting, "title.basics.tsv.gz")
            setting.batch_size = previous_batch_size
        await db.commit()


@pytest.mark.asyncio
async def test_import_requires_an_existing_download(monkeypatch):
    monkeypatch.setattr("app.api.v1.router.get_downloaded_dataset", lambda _: None)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/api/v1/imports/datasets/title.akas.tsv.gz/import")

    assert response.status_code == 409
    assert response.json()["detail"] == "Download this dataset before starting its import."


@pytest.mark.asyncio
async def test_dataset_download_endpoint_returns_when_snapshot_is_ready(monkeypatch, tmp_path):
    snapshot = tmp_path / "name.basics.tsv.gz"
    snapshot.write_bytes(b"fixture data")

    async def fake_download(dataset: str):
        assert dataset == snapshot.name
        return snapshot

    monkeypatch.setattr("app.api.v1.router.download_dataset", fake_download)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/api/v1/imports/datasets/name.basics.tsv.gz/download")

    assert response.status_code == 200
    assert response.json()["data"] == {
        "dataset_name": snapshot.name,
        "downloaded": True,
        "size_bytes": len(b"fixture data"),
    }


@pytest.mark.asyncio
async def test_import_error_csv_is_downloadable():
    async with SessionLocal() as db:
        source = await get_or_create_source(db)
        job = ImportJob(source_id=source.id, dataset_name="title.basics.tsv.gz", status="failed")
        db.add(job)
        await db.flush()
        db.add(ImportError(
            job_id=job.id,
            dataset_name=job.dataset_name,
            line_number=12,
            external_key="tt123",
            phase="title_basics",
            error_code="INVALID_TSV_ROW",
            error_message="Expected 9 columns",
            raw_data='{"tconst":"tt123"}',
        ))
        await db.commit()
        job_id = job.id

    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get(f"/api/v1/imports/jobs/{job_id}/errors.csv")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/csv")
        assert "line_number" in response.text
        assert "tt123" in response.text
        assert "Expected 9 columns" in response.text
    finally:
        async with SessionLocal() as db:
            await db.execute(delete(ImportError).where(ImportError.job_id == job_id))
            await db.execute(delete(ImportJob).where(ImportJob.id == job_id))
            await db.commit()
