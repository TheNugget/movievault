import csv
import io
from math import ceil

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import SessionLocal, get_db
from app.importers.imdb import (
    DATASETS,
    DEFAULT_BATCH_SIZES,
    download_dataset,
    find_job_snapshot,
    get_downloaded_dataset,
    import_dataset,
)
from app.models import (
    Character,
    Credit,
    DatasetImportSetting,
    Episode,
    Genre,
    ImportError,
    ImportJob,
    Person,
    Rating,
    Source,
    Title,
    TitleAlias,
)
from app.schemas import (
    DashboardStats,
    DatasetImportSettingOut,
    DatasetImportSettingUpdate,
    ImportErrorOut,
    ImportJobOut,
    Page,
    Pagination,
    PersonOut,
    TitleOut,
)

router = APIRouter()


@router.get("/health/live")
async def live():
    return {"status": "ok"}


@router.get("/health/ready")
async def ready(db: AsyncSession = Depends(get_db)):
    await db.execute(select(1))
    return {"status": "ready", "database": "connected"}


@router.get("/dashboard/stats", response_model=DashboardStats)
async def dashboard(db: AsyncSession = Depends(get_db)):
    async def count(model):
        return (await db.execute(select(func.count()).select_from(model))).scalar_one()

    return DashboardStats(
        total_titles=await count(Title),
        total_movies=await count(Title) if False else (
            await db.execute(select(func.count()).select_from(Title).where(Title.title_type == "movie"))
        ).scalar_one(),
        total_tv_series=(await db.execute(
            select(func.count()).select_from(Title).where(Title.title_type == "tvSeries")
        )).scalar_one(),
        total_episodes=await count(Episode),
        total_people=await count(Person),
        total_characters=await count(Character),
        total_companies=0,
    )


@router.get("/titles/search", response_model=Page[TitleOut])
async def search_titles(
    search: str | None = None,
    title_type: str | None = Query(None, alias="type"),
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
):
    query = select(Title)
    if search:
        query = query.where(Title.primary_title.ilike(f"%{search}%"))
    if title_type:
        query = query.where(Title.title_type == title_type)

    total = (await db.execute(select(func.count()).select_from(query.subquery()))).scalar_one()
    result = await db.execute(query.order_by(Title.id).offset((page - 1) * page_size).limit(page_size))
    titles = result.scalars().all()
    return Page(
        data=[TitleOut.model_validate(title) for title in titles],
        pagination=Pagination(
            page=page,
            page_size=page_size,
            total=total,
            total_pages=ceil(total / page_size) if total else 0,
        ),
    )


@router.get("/people/search", response_model=Page[PersonOut])
async def search_people(
    search: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
):
    query = select(Person)
    if search:
        query = query.where(Person.primary_name.ilike(f"%{search}%"))
    total = (await db.execute(select(func.count()).select_from(query.subquery()))).scalar_one()
    result = await db.execute(query.order_by(Person.id).offset((page - 1) * page_size).limit(page_size))
    people = result.scalars().all()
    return Page(
        data=[PersonOut.model_validate(person) for person in people],
        pagination=Pagination(
            page=page,
            page_size=page_size,
            total=total,
            total_pages=ceil(total / page_size) if total else 0,
        ),
    )


@router.get("/titles/{title_id}")
async def title_detail(title_id: int, db: AsyncSession = Depends(get_db)):
    title = await db.get(Title, title_id)
    if title is None:
        raise HTTPException(status_code=404, detail="Title not found")
    aliases = (await db.execute(select(TitleAlias).where(TitleAlias.title_id == title_id).limit(100))).scalars().all()
    rating = (await db.execute(select(Rating).where(Rating.title_id == title_id).limit(1))).scalar_one_or_none()
    return {
        "data": {
            "title": TitleOut.model_validate(title),
            "genres": [genre.name for genre in title.genres],
            "alternate_titles": [
                {"title": alias.title, "region": alias.region, "language": alias.language}
                for alias in aliases
            ],
            "rating": {
                "average": float(rating.average_rating),
                "votes": rating.vote_count,
            } if rating else None,
        }
    }


@router.get("/people/{person_id}")
async def person_detail(person_id: int, db: AsyncSession = Depends(get_db)):
    person = await db.get(Person, person_id)
    if person is None:
        raise HTTPException(status_code=404, detail="Person not found")
    credits = (await db.execute(
        select(Credit).where(Credit.person_id == person_id).order_by(Credit.ordering).limit(500)
    )).scalars().all()
    return {
        "data": {
            "person": PersonOut.model_validate(person),
            "credits": [
                {
                    "title_id": credit.title_id,
                    "credit_type": credit.credit_type,
                    "department": credit.department,
                    "job": credit.job,
                }
                for credit in credits
            ],
        }
    }


@router.get("/genres")
async def genre_list(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Genre).order_by(Genre.name))
    return {"data": [{"id": genre.id, "name": genre.name} for genre in result.scalars().all()]}


@router.get("/characters")
async def character_list(
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
):
    query = select(Character).order_by(Character.id)
    total = (await db.execute(select(func.count()).select_from(query.subquery()))).scalar_one()
    result = await db.execute(query.offset((page - 1) * page_size).limit(page_size))
    items = [
        {"id": character.id, "canonical_name": character.canonical_name}
        for character in result.scalars().all()
    ]
    return {
        "data": items,
        "pagination": {
            "page": page,
            "page_size": page_size,
            "total": total,
            "total_pages": ceil(total / page_size) if total else 0,
        },
    }


@router.get("/imports/jobs", response_model=list[ImportJobOut])
async def import_history(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(ImportJob).order_by(ImportJob.id.desc()).limit(100))
    return [ImportJobOut.model_validate(job) for job in result.scalars().all()]


@router.get("/imports/jobs/{job_id}", response_model=ImportJobOut)
async def import_job_detail(job_id: int, db: AsyncSession = Depends(get_db)):
    job = await db.get(ImportJob, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Import job not found")
    return job


@router.get("/imports/settings")
async def import_settings(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(DatasetImportSetting))
    configured = {setting.dataset_name: setting.batch_size for setting in result.scalars().all()}
    return {
        "data": [
            {
                "dataset_name": dataset,
                "batch_size": configured.get(dataset, DEFAULT_BATCH_SIZES[dataset]),
            }
            for dataset in DATASETS
        ]
    }


@router.put(
    "/imports/datasets/{dataset}/settings",
    response_model=DatasetImportSettingOut,
)
async def update_import_settings(
    dataset: str,
    payload: DatasetImportSettingUpdate,
    db: AsyncSession = Depends(get_db),
):
    if dataset not in DATASETS:
        raise HTTPException(status_code=404, detail="Unknown IMDb dataset")
    statement = pg_insert(DatasetImportSetting).values(
        dataset_name=dataset,
        batch_size=payload.batch_size,
    )
    statement = statement.on_conflict_do_update(
        index_elements=[DatasetImportSetting.dataset_name],
        set_={"batch_size": statement.excluded.batch_size},
    )
    await db.execute(statement)
    await db.commit()
    result = await db.execute(
        select(DatasetImportSetting).where(DatasetImportSetting.dataset_name == dataset)
    )
    return result.scalar_one()


@router.get("/imports/datasets")
async def datasets(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(ImportJob.dataset_name, func.max(ImportJob.updated_at)).group_by(ImportJob.dataset_name))
    last_by_name = dict(result.all())
    return {
        "data": [
            {
                "name": name,
                "phase": phase,
                "last_activity": last_by_name.get(name),
                "downloaded": get_downloaded_dataset(name) is not None,
            }
            for name, phase in DATASETS.items()
        ]
    }


@router.post("/imports/datasets/{dataset}/download", status_code=200)
async def download_import_dataset(dataset: str, db: AsyncSession = Depends(get_db)):
    if dataset not in DATASETS:
        raise HTTPException(status_code=404, detail="Unknown IMDb dataset")
    active = await db.execute(
        select(ImportJob.id).where(
            ImportJob.dataset_name == dataset,
            ImportJob.status.in_(("queued", "running", "cancelling")),
        )
    )
    if active.scalar_one_or_none() is not None:
        raise HTTPException(status_code=409, detail="Cannot download while an import for this dataset is active")
    try:
        snapshot = await download_dataset(dataset)
    except (EOFError, httpx.HTTPError, OSError, ValueError) as error:
        raise HTTPException(status_code=502, detail=f"IMDb dataset download failed: {error}") from error
    return {
        "data": {
            "dataset_name": dataset,
            "downloaded": True,
            "size_bytes": snapshot.stat().st_size,
        }
    }


@router.post("/imports/datasets/{dataset}/import", status_code=202)
async def start_import(
    dataset: str,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
):
    if dataset not in DATASETS:
        raise HTTPException(status_code=404, detail="Unknown IMDb dataset")
    snapshot = get_downloaded_dataset(dataset)
    if snapshot is None:
        raise HTTPException(
            status_code=409,
            detail="Download this dataset before starting its import.",
        )
    active = await db.execute(
        select(ImportJob).where(
            ImportJob.dataset_name == dataset,
            ImportJob.status.in_(["queued", "running", "cancelling"]),
        )
    )
    if active.scalar_one_or_none():
        raise HTTPException(status_code=409, detail="An import for this dataset is already active")
    source = (await db.execute(select(Source).where(Source.code == "imdb"))).scalar_one_or_none()
    if source is None:
        source = Source(
            code="imdb",
            name="IMDb",
            home_url="https://www.imdb.com/",
            terms_url="https://developer.imdb.com/non-commercial-datasets/",
        )
        db.add(source)
        await db.flush()
    configured = await db.get(DatasetImportSetting, dataset)
    job = ImportJob(
        source_id=source.id,
        dataset_name=dataset,
        status="queued",
        batch_size=configured.batch_size if configured else DEFAULT_BATCH_SIZES[dataset],
        snapshot_path=str(snapshot),
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)
    background_tasks.add_task(import_dataset, job.id)
    return {"data": ImportJobOut.model_validate(job)}


@router.post("/imports/jobs/{job_id}/resume", status_code=202)
async def resume_import(
    job_id: int,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
):
    job = await db.get(ImportJob, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Import job not found")
    if job.status not in ("cancelled", "failed", "interrupted"):
        raise HTTPException(status_code=409, detail="Only cancelled, failed, or interrupted jobs can be resumed")
    active = await db.execute(
        select(ImportJob.id).where(
            ImportJob.dataset_name == job.dataset_name,
            ImportJob.status.in_(("queued", "running", "cancelling")),
        )
    )
    if active.scalar_one_or_none() is not None:
        raise HTTPException(status_code=409, detail="Another import for this dataset is active")
    if find_job_snapshot(job) is None:
        raise HTTPException(
            status_code=409,
            detail="The original downloaded snapshot is missing; download the dataset and start a new import instead.",
        )
    job.status = "queued"
    job.finished_at = None
    await db.commit()
    await db.refresh(job)
    background_tasks.add_task(import_dataset, job.id)
    return {"data": ImportJobOut.model_validate(job)}


@router.post("/imports/jobs/{job_id}/cancel")
async def cancel_import(job_id: int, db: AsyncSession = Depends(get_db)):
    job = await db.get(ImportJob, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Import job not found")
    if job.status not in ("queued", "running"):
        raise HTTPException(status_code=409, detail="Import job is not cancellable")
    if job.status == "queued":
        from datetime import datetime, timezone

        job.status = "cancelled"
        job.finished_at = datetime.now(timezone.utc)
    else:
        job.status = "cancelling"
    await db.commit()
    return {"data": ImportJobOut.model_validate(job)}


@router.get("/imports/jobs/{job_id}/errors")
async def import_errors(
    job_id: int,
    page: int = Query(1, ge=1),
    page_size: int = Query(100, ge=1, le=500),
    db: AsyncSession = Depends(get_db),
):
    if await db.get(ImportJob, job_id) is None:
        raise HTTPException(status_code=404, detail="Import job not found")
    base = select(ImportError).where(ImportError.job_id == job_id)
    total = (await db.execute(select(func.count()).select_from(base.subquery()))).scalar_one()
    result = await db.execute(
        base.order_by(ImportError.id).offset((page - 1) * page_size).limit(page_size)
    )
    return {
        "data": [ImportErrorOut.model_validate(error) for error in result.scalars().all()],
        "pagination": {
            "page": page,
            "page_size": page_size,
            "total": total,
            "total_pages": ceil(total / page_size) if total else 0,
        },
    }


@router.get("/imports/jobs/{job_id}/errors.csv")
async def download_import_errors(job_id: int, db: AsyncSession = Depends(get_db)):
    if await db.get(ImportJob, job_id) is None:
        raise HTTPException(status_code=404, detail="Import job not found")

    async def stream_csv():
        buffer = io.StringIO(newline="")
        writer = csv.writer(buffer)
        writer.writerow(["dataset", "line_number", "external_key", "phase", "error_code", "error_message", "raw_data"])
        yield buffer.getvalue()
        async with SessionLocal() as stream_db:
            result = await stream_db.stream_scalars(
                select(ImportError)
                .where(ImportError.job_id == job_id)
                .order_by(ImportError.id)
                .execution_options(yield_per=1000)
            )
            async for error in result:
                buffer.seek(0)
                buffer.truncate(0)
                writer.writerow([
                    error.dataset_name,
                    error.line_number,
                    error.external_key,
                    error.phase,
                    error.error_code,
                    error.error_message,
                    error.raw_data,
                ])
                yield buffer.getvalue()

    return StreamingResponse(
        stream_csv(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="movievault-import-{job_id}-errors.csv"'},
    )
