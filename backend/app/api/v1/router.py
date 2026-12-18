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
    CharacterAppearance,
    Credit,
    DatasetImportSetting,
    Episode,
    Genre,
    ImportError,
    ImportJob,
    Person,
    PersonProfession,
    Profession,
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
        escaped = search.replace("%", r"\%").replace("_", r"\_")
        query = query.where(Person.primary_name.ilike(f"{escaped}%"))
    total = (await db.execute(select(func.count()).select_from(query.subquery()))).scalar_one()
    result = await db.execute(query.order_by(Person.id).offset((page - 1) * page_size).limit(page_size))
    people = result.scalars().all()
    person_ids = [person.id for person in people]
    professions_by_person: dict[int, list[str]] = {}
    if person_ids:
        profession_result = await db.execute(
            select(PersonProfession.person_id, Profession.name)
            .join(Profession, Profession.id == PersonProfession.profession_id)
            .where(PersonProfession.person_id.in_(person_ids))
            .order_by(Profession.name)
        )
        for person_id, profession_name in profession_result.all():
            professions_by_person.setdefault(person_id, []).append(profession_name)
    return Page(
        data=[
            PersonOut(
                id=person.id,
                primary_name=person.primary_name,
                birth_year=person.birth_year,
                death_year=person.death_year,
                imdb_nconst=person.imdb_nconst,
                professions=professions_by_person.get(person.id, []),
            )
            for person in people
        ],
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
    profession_result = await db.execute(
        select(Profession.name)
        .join(PersonProfession, PersonProfession.profession_id == Profession.id)
        .where(PersonProfession.person_id == person_id)
        .order_by(Profession.name)
    )
    credits = (await db.execute(
        select(Credit).where(Credit.person_id == person_id).order_by(Credit.ordering).limit(500)
    )).scalars().all()
    return {
        "data": {
            "person": PersonOut(
                id=person.id,
                primary_name=person.primary_name,
                birth_year=person.birth_year,
                death_year=person.death_year,
                imdb_nconst=person.imdb_nconst,
                professions=list(profession_result.scalars().all()),
            ).model_dump(),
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


@router.get("/people/{person_id}/adjacency")
async def person_adjacency(
    person_id: int,
    page: int = Query(1, ge=1),
    page_size: int = Query(100, ge=1, le=500),
    db: AsyncSession = Depends(get_db),
):
    person = await db.get(Person, person_id)
    if person is None:
        raise HTTPException(status_code=404, detail="Person not found")

    title_query = (
        select(Credit.title_id)
        .where(Credit.person_id == person_id)
        .distinct()
        .order_by(Credit.title_id)
    )
    title_count_query = select(func.count()).select_from(title_query.subquery())
    total = (await db.execute(title_count_query)).scalar_one()
    title_result = await db.execute(
        title_query.offset((page - 1) * page_size).limit(page_size)
    )
    title_ids = list(title_result.scalars().all())
    if not title_ids:
        return {
            "data": [],
            "pagination": {
                "page": page,
                "page_size": page_size,
                "total": total,
                "total_pages": ceil(total / page_size) if total else 0,
            },
        }

    titles_result = await db.execute(select(Title).where(Title.id.in_(title_ids)))
    titles = {title.id: title for title in titles_result.scalars().all()}
    credits_result = await db.execute(
        select(Credit).where(Credit.title_id.in_(title_ids)).order_by(Credit.title_id, Credit.ordering)
    )
    credits = credits_result.scalars().all()

    person_ids = {credit.person_id for credit in credits}
    people_result = await db.execute(select(Person).where(Person.id.in_(person_ids)))
    people = {item.id: item for item in people_result.scalars().all()}

    appearances_result = await db.execute(
        select(CharacterAppearance.credit_id, Character.canonical_name)
        .join(Character, Character.id == CharacterAppearance.character_id)
        .where(CharacterAppearance.credit_id.in_([credit.id for credit in credits]))
    )
    characters_by_credit: dict[int, list[str]] = {}
    for credit_id, character_name in appearances_result.all():
        characters_by_credit.setdefault(credit_id, []).append(character_name)

    episode_result = await db.execute(
        select(Episode, Title)
        .join(Title, Title.id == Episode.series_title_id)
        .where(Episode.episode_title_id.in_(title_ids))
    )
    episode_context = {
        episode.episode_title_id: {
            "series_title": series.primary_title,
            "series_id": series.id,
            "season_number": episode.season_number,
            "episode_number": episode.episode_number,
        }
        for episode, series in episode_result.all()
    }

    neighbors: list[dict] = []
    seen: set[tuple[int, int, str, str]] = set()
    for title_id in title_ids:
        title = titles.get(title_id)
        if title is None:
            continue
        title_credits = [credit for credit in credits if credit.title_id == title_id]
        left_credits = [credit for credit in title_credits if credit.person_id == person_id]
        if not left_credits:
            continue
        for left_credit in left_credits:
            for right_credit in title_credits:
                if right_credit.person_id == person_id:
                    continue
                right_person = people.get(right_credit.person_id)
                if right_person is None:
                    continue
                dedupe_key = (
                    right_credit.person_id,
                    title_id,
                    left_credit.credit_type,
                    right_credit.credit_type,
                )
                if dedupe_key in seen:
                    continue
                seen.add(dedupe_key)
                context = episode_context.get(title_id)
                excluded_departments = {"self", "archive_footage"}
                neighbors.append({
                    "person": {
                        "id": right_person.id,
                        "name": right_person.primary_name,
                        "birth_year": right_person.birth_year,
                        "death_year": right_person.death_year,
                        "imdb_id": right_person.imdb_nconst,
                    },
                    "production": {
                        "id": title.id,
                        "title": title.primary_title,
                        "year": title.start_year,
                        "type": title.title_type,
                        "imdb_id": title.imdb_tconst,
                        **(context or {}),
                    },
                    "left_credit": {
                        "person_id": left_credit.person_id,
                        "credit_type": left_credit.credit_type,
                        "department": left_credit.department,
                        "job": left_credit.job,
                        "character": (
                            characters_by_credit.get(left_credit.id, [None])[0]
                            if characters_by_credit.get(left_credit.id)
                            else None
                        ),
                        "exclude": left_credit.department in excluded_departments,
                    },
                    "right_credit": {
                        "person_id": right_credit.person_id,
                        "credit_type": right_credit.credit_type,
                        "department": right_credit.department,
                        "job": right_credit.job,
                        "character": (
                            characters_by_credit.get(right_credit.id, [None])[0]
                            if characters_by_credit.get(right_credit.id)
                            else None
                        ),
                        "exclude": right_credit.department in excluded_departments,
                    },
                })

    return {
        "data": neighbors,
        "pagination": {
            "page": page,
            "page_size": page_size,
            "total": total,
            "total_pages": ceil(total / page_size) if total else 0,
        },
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
