import csv
import gzip
import hashlib
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import delete, func, select

from app.db import SessionLocal
from app.importers.imdb import (
    _process_aliases,
    _process_crew,
    _process_episodes,
    _process_people,
    _process_principals,
    _process_ratings,
    _process_titles,
    get_or_create_source,
    import_dataset,
    stream_tsv_batches,
)
from app.models import (
    Character,
    CharacterAppearance,
    Credit,
    Episode,
    Genre,
    ImportCheckpoint,
    ImportError,
    ImportJob,
    Person,
    PersonProfession,
    Rating,
    Season,
    Title,
    TitleAlias,
    TitleGenre,
)


@pytest.mark.asyncio
async def test_title_and_people_batches_are_idempotent():
    title_rows = [
        (2, 20, {
            "tconst": "ttmvtest001",
            "titleType": "movie",
            "primaryTitle": "MovieVault Batch Test",
            "originalTitle": "MovieVault Batch Test",
            "isAdult": "0",
            "startYear": "2024",
            "endYear": "\\N",
            "runtimeMinutes": "90",
            "genres": "mvtestgenre",
        }),
    ]
    people_rows = [
        (2, 20, {
            "nconst": "nmmvtest001",
            "primaryName": "MovieVault Batch Test Person",
            "birthYear": "\\N",
            "deathYear": "\\N",
            "primaryProfession": "mvtestprofession",
            "knownForTitles": "\\N",
        }),
    ]

    async with SessionLocal() as db:
        source = await get_or_create_source(db)
        await db.commit()
        try:
            job = SimpleNamespace(id=0, dataset_name="title.basics.tsv.gz")
            inserted, updated, failed, errors = await _process_titles(db, title_rows, job)
            assert (inserted, updated, failed, errors) == (1, 0, 0, [])
            await db.commit()
            inserted, updated, failed, errors = await _process_titles(db, title_rows, job)
            assert (inserted, updated, failed, errors) == (0, 1, 0, [])
            await db.commit()

            title = (await db.execute(
                select(Title).where(Title.imdb_tconst == "ttmvtest001")
            )).scalar_one()
            genre_count = (await db.execute(
                select(func.count()).select_from(TitleGenre).where(TitleGenre.title_id == title.id)
            )).scalar_one()
            assert genre_count == 1

            job = SimpleNamespace(id=0, dataset_name="name.basics.tsv.gz")
            inserted, updated, failed, errors = await _process_people(db, people_rows, job)
            assert (inserted, updated, failed, errors) == (1, 0, 0, [])
            await db.commit()
            inserted, updated, failed, errors = await _process_people(db, people_rows, job)
            assert (inserted, updated, failed, errors) == (0, 1, 0, [])
            await db.commit()

            person = (await db.execute(
                select(Person).where(Person.imdb_nconst == "nmmvtest001")
            )).scalar_one()
            profession_count = (await db.execute(
                select(func.count())
                .select_from(PersonProfession)
                .where(PersonProfession.person_id == person.id)
            )).scalar_one()
            assert profession_count == 1
        finally:
            await db.rollback()
            title = (await db.execute(
                select(Title).where(Title.imdb_tconst == "ttmvtest001")
            )).scalar_one_or_none()
            if title:
                await db.execute(delete(TitleGenre).where(TitleGenre.title_id == title.id))
                await db.execute(delete(Title).where(Title.id == title.id))
            person = (await db.execute(
                select(Person).where(Person.imdb_nconst == "nmmvtest001")
            )).scalar_one_or_none()
            if person:
                await db.execute(delete(PersonProfession).where(PersonProfession.person_id == person.id))
                await db.execute(delete(Person).where(Person.id == person.id))
            await db.execute(delete(Genre).where(Genre.normalized_name == "mvtestgenre"))
            await db.commit()


@pytest.mark.asyncio
async def test_remaining_dataset_batches_are_idempotent():
    series_tconst, episode_tconst = "ttmvseries1", "ttmvepisode1"
    actor_nconst, director_nconst = "nmmvactor1", "nmmvdirector1"
    async with SessionLocal() as db:
        source = await get_or_create_source(db)
        await db.commit()
        try:
            title_job = SimpleNamespace(id=0, dataset_name="title.basics.tsv.gz")
            title_rows = [
                (2, 20, {
                    "tconst": series_tconst, "titleType": "tvSeries",
                    "primaryTitle": "MovieVault Fixture Series", "originalTitle": "MovieVault Fixture Series",
                    "isAdult": "0", "startYear": "2020", "endYear": "\\N",
                    "runtimeMinutes": "\\N", "genres": "mvfixturegenre",
                }),
                (3, 40, {
                    "tconst": episode_tconst, "titleType": "tvEpisode",
                    "primaryTitle": "MovieVault Fixture Episode", "originalTitle": "MovieVault Fixture Episode",
                    "isAdult": "0", "startYear": "2020", "endYear": "\\N",
                    "runtimeMinutes": "30", "genres": "\\N",
                }),
            ]
            await _process_titles(db, title_rows, title_job)
            await db.commit()
            people_job = SimpleNamespace(id=0, dataset_name="name.basics.tsv.gz")
            people_rows = [
                (2, 20, {
                    "nconst": actor_nconst, "primaryName": "MovieVault Actor",
                    "birthYear": "\\N", "deathYear": "\\N", "primaryProfession": "actor",
                    "knownForTitles": "\\N",
                }),
                (3, 40, {
                    "nconst": director_nconst, "primaryName": "MovieVault Director",
                    "birthYear": "\\N", "deathYear": "\\N", "primaryProfession": "director",
                    "knownForTitles": "\\N",
                }),
            ]
            await _process_people(db, people_rows, people_job)
            await db.commit()

            title_id = (await db.execute(
                select(Title.id).where(Title.imdb_tconst == series_tconst)
            )).scalar_one()
            job = SimpleNamespace(id=0, dataset_name="title.ratings.tsv.gz")
            rating_rows = [(2, 20, {"tconst": series_tconst, "averageRating": "8.1", "numVotes": "12"})]
            assert (await _process_ratings(db, source, rating_rows, job))[:3] == (1, 0, 0)
            await db.commit()
            assert (await _process_ratings(db, source, rating_rows, job))[:3] == (0, 1, 0)
            await db.commit()

            job = SimpleNamespace(id=0, dataset_name="title.akas.tsv.gz")
            alias_rows = [(2, 20, {
                "titleId": series_tconst, "ordering": "1", "title": "Fixture Series Alias",
                "region": "US", "language": "en", "types": "\\N",
                "attributes": "\\N", "isOriginalTitle": "0",
            })]
            assert (await _process_aliases(db, alias_rows, job))[:3] == (1, 0, 0)
            await db.commit()
            assert (await _process_aliases(db, alias_rows, job))[:3] == (0, 1, 0)
            await db.commit()

            job = SimpleNamespace(id=0, dataset_name="title.crew.tsv.gz")
            crew_rows = [(2, 20, {
                "tconst": series_tconst, "directors": director_nconst, "writers": "\\N",
            })]
            assert (await _process_crew(db, source, crew_rows, job))[:3] == (1, 0, 0)
            await db.commit()
            assert (await _process_crew(db, source, crew_rows, job))[:3] == (0, 1, 0)
            await db.commit()

            job = SimpleNamespace(id=0, dataset_name="title.episode.tsv.gz")
            episode_rows = [(2, 20, {
                "tconst": episode_tconst, "parentTconst": series_tconst,
                "seasonNumber": "1", "episodeNumber": "1",
            })]
            assert (await _process_episodes(db, episode_rows, job))[:3] == (1, 0, 0)
            await db.commit()
            assert (await _process_episodes(db, episode_rows, job))[:3] == (0, 1, 0)
            await db.commit()

            job = SimpleNamespace(id=0, dataset_name="title.principals.tsv.gz")
            long_job = "segment director: " + "A" * 300
            principal_rows = [(2, 20, {
                "tconst": episode_tconst, "ordering": "1", "nconst": actor_nconst,
                "category": "actor", "job": long_job, "characters": '["Fixture Character"]',
            })]
            assert (await _process_principals(db, source, principal_rows, job))[:3] == (1, 0, 0)
            await db.commit()
            stored_job = (await db.execute(
                select(Credit.job).where(Credit.source_external_key == f"principal:{episode_tconst}:1")
            )).scalar_one()
            assert stored_job == long_job
            assert (await _process_principals(db, source, principal_rows, job))[:3] == (0, 1, 0)
            await db.commit()

            assert title_id > 0
        finally:
            await db.rollback()
            title_ids = (await db.execute(
                select(Title.id).where(Title.imdb_tconst.in_([series_tconst, episode_tconst]))
            )).scalars().all()
            person_ids = (await db.execute(
                select(Person.id).where(Person.imdb_nconst.in_([actor_nconst, director_nconst]))
            )).scalars().all()
            if title_ids:
                await db.execute(delete(CharacterAppearance).where(CharacterAppearance.title_id.in_(title_ids)))
                await db.execute(delete(Episode).where(Episode.series_title_id.in_(title_ids)))
                await db.execute(delete(Rating).where(Rating.title_id.in_(title_ids)))
                await db.execute(delete(TitleAlias).where(TitleAlias.title_id.in_(title_ids)))
                await db.execute(delete(TitleGenre).where(TitleGenre.title_id.in_(title_ids)))
                await db.execute(delete(Credit).where(Credit.title_id.in_(title_ids)))
                await db.execute(delete(Season).where(Season.series_title_id.in_(title_ids)))
                await db.execute(delete(Title).where(Title.id.in_(title_ids)))
            if person_ids:
                await db.execute(delete(PersonProfession).where(PersonProfession.person_id.in_(person_ids)))
                await db.execute(delete(Credit).where(Credit.person_id.in_(person_ids)))
                await db.execute(delete(Person).where(Person.id.in_(person_ids)))
            await db.execute(delete(Character).where(Character.source_external_key.like("principal:ttmvseries1:%")))
            await db.execute(delete(Character).where(Character.source_external_key.like("principal:ttmvepisode1:%")))
            await db.execute(delete(Genre).where(Genre.normalized_name == "mvfixturegenre"))
            await db.commit()


@pytest.mark.asyncio
async def test_import_job_resumes_from_checkpoint_and_reports_totals(tmp_path, monkeypatch):
    dataset = tmp_path / "resume-fixture.tsv.gz"
    records = [
        ["tconst", "titleType", "primaryTitle", "originalTitle", "isAdult", "startYear", "endYear", "runtimeMinutes", "genres"],
        ["ttmvresume1", "movie", "Resume One", "Resume One", "0", "2020", "\\N", "90", "mvresumegenre"],
        ["ttmvresume2", "movie", "Resume Two", "Resume Two", "0", "2021", "\\N", "91", "mvresumegenre"],
        ["ttmvresume3", "movie", '"Resume Three', '"Resume Three', "0", "2022", "\\N", "92", "mvresumegenre"],
        ["ttmvresume4", "movie", "Resume Four", "Resume Four", "0", "2023", "\\N", "93", "mvresumegenre"],
    ]
    with gzip.open(dataset, "wt", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        writer.writerows(records[:3])
        stream.write("\t".join(records[3]) + "\n")
        writer.writerow(records[4])
    digest = hashlib.sha256(dataset.read_bytes()).hexdigest()
    initial_batch = list(stream_tsv_batches(dataset, batch_size=3))[0]
    title_keys = [row[0] for row in records[1:]]
    batch_sizes = []

    def track_batch_size(path, batch_size, **kwargs):
        batch_sizes.append(batch_size)
        return stream_tsv_batches(path, batch_size, **kwargs)

    monkeypatch.setattr("app.importers.imdb.stream_tsv_batches", track_batch_size)

    async with SessionLocal() as db:
        source = await get_or_create_source(db)
        await db.commit()
        job_id = None
        try:
            await _process_titles(
                db,
                initial_batch[:2],
                SimpleNamespace(id=0, dataset_name="title.basics.tsv.gz"),
            )
            job = ImportJob(
                source_id=source.id,
                dataset_name="title.basics.tsv.gz",
                status="queued",
                batch_size=1000000,
                snapshot_path=str(dataset.resolve()),
                snapshot_sha256=digest,
                records_processed=3,
                records_inserted=2,
                records_failed=1,
                current_line=initial_batch[-1][0],
                current_byte_offset=initial_batch[-1][1],
            )
            db.add(job)
            await db.flush()
            job_id = job.id
            db.add(ImportCheckpoint(
                job_id=job.id,
                dataset_name=job.dataset_name,
                phase="title_basics",
                line_number=initial_batch[-1][0],
                byte_offset=initial_batch[-1][1],
                records_processed=3,
            ))
            db.add(ImportError(
                job_id=job.id,
                dataset_name=job.dataset_name,
                line_number=initial_batch[-1][0],
                phase="title_basics",
                error_code="INVALID_TSV_ROW",
                error_message="Expected 9 columns, found 8",
                raw_data=json.dumps({
                    "__parse_error__": "Expected 9 columns, found 8",
                    "__raw__": "\t".join(records[3]),
                }),
            ))
            await db.commit()

            await import_dataset(job.id)
            await db.refresh(job)

            assert batch_sizes == [1000000]
            assert job.status == "completed"
            assert job.records_processed == 4
            assert job.records_inserted == 4
            assert job.records_failed == 0
            assert job.records_total == 4
            assert job.current_line == 5
            assert (await db.execute(
                select(func.count()).select_from(ImportError).where(ImportError.job_id == job.id)
            )).scalar_one() == 0
            assert job.records_per_second is not None
            assert job.records_per_second > 0
        finally:
            await db.rollback()
            if job_id is not None:
                await db.execute(delete(ImportError).where(ImportError.job_id == job_id))
                await db.execute(delete(ImportCheckpoint).where(ImportCheckpoint.job_id == job_id))
                await db.execute(delete(ImportJob).where(ImportJob.id == job_id))
            title_ids = (await db.execute(
                select(Title.id).where(Title.imdb_tconst.in_(title_keys))
            )).scalars().all()
            if title_ids:
                await db.execute(delete(TitleGenre).where(TitleGenre.title_id.in_(title_ids)))
                await db.execute(delete(Title).where(Title.id.in_(title_ids)))
            await db.execute(delete(Genre).where(Genre.normalized_name == "mvresumegenre"))
            await db.commit()
