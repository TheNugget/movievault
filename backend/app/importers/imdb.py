import asyncio
import csv
import gzip
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence

import httpx
from sqlalchemy import select, tuple_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import PROJECT_ROOT, get_settings
from app.db import SessionLocal
from app.models import (
    Character,
    CharacterAppearance,
    Credit,
    DatasetImportSetting,
    Episode,
    Genre,
    ImportCheckpoint,
    ImportError,
    ImportJob,
    Person,
    PersonProfession,
    Profession,
    Rating,
    Season,
    Source,
    Title,
    TitleAlias,
    TitleGenre,
)


DATASETS = {
    "title.basics.tsv.gz": "title_basics",
    "title.akas.tsv.gz": "title_akas",
    "title.crew.tsv.gz": "title_crew",
    "title.episode.tsv.gz": "title_episode",
    "title.principals.tsv.gz": "title_principals",
    "title.ratings.tsv.gz": "title_ratings",
    "name.basics.tsv.gz": "name_basics",
}
BASE_URL = "https://datasets.imdbws.com"
DEFAULT_BATCH_SIZES = {
    "title.basics.tsv.gz": 5000,
    "title.akas.tsv.gz": 5000,
    "title.crew.tsv.gz": 5000,
    "title.episode.tsv.gz": 10000,
    "title.principals.tsv.gz": 5000,
    "title.ratings.tsv.gz": 10000,
    "name.basics.tsv.gz": 5000,
}
EXPECTED_HEADERS = {
    "title.basics.tsv.gz": "tconst titleType primaryTitle originalTitle isAdult startYear endYear runtimeMinutes genres",
    "title.akas.tsv.gz": "titleId ordering title region language types attributes isOriginalTitle",
    "title.crew.tsv.gz": "tconst directors writers",
    "title.episode.tsv.gz": "tconst parentTconst seasonNumber episodeNumber",
    "title.principals.tsv.gz": "tconst ordering nconst category job characters",
    "title.ratings.tsv.gz": "tconst averageRating numVotes",
    "name.basics.tsv.gz": "nconst primaryName birthYear deathYear primaryProfession knownForTitles",
}
_DOWNLOAD_LOCKS = {dataset: asyncio.Lock() for dataset in DATASETS}
InputRow = tuple[int, int, dict[str, str]]
RowError = dict[str, Any]


def _expected_header(dataset: str) -> str:
    return "\t".join(EXPECTED_HEADERS[dataset].split())


def _parse_tsv_values(line: str, headers: list[str]) -> dict[str, str]:
    values = next(csv.reader(
        [line],
        delimiter="\t",
        quoting=csv.QUOTE_NONE,
    ))
    if len(values) != len(headers):
        raise ValueError(f"Expected {len(headers)} columns, found {len(values)}")
    return dict(zip(headers, values))


def get_downloaded_dataset(dataset: str) -> Path | None:
    if dataset not in DATASETS:
        raise ValueError(f"Unsupported IMDb dataset: {dataset}")
    candidates = (
        get_settings().import_path / dataset,
        PROJECT_ROOT / "backend" / "data" / "imports" / dataset,
    )
    for path in candidates:
        if not path.is_file():
            continue
        try:
            with gzip.open(path, "rb") as stream:
                header = stream.readline().decode("utf-8").rstrip("\r\n")
        except (EOFError, OSError, UnicodeDecodeError):
            continue
        if header == _expected_header(dataset):
            return path.resolve()
    return None


def null_int(value: str | None) -> int | None:
    if not value or value == "\\N":
        return None
    try:
        return int(value)
    except ValueError:
        return None


def null_text(value: str | None) -> str | None:
    return None if not value or value == "\\N" else value


def _chunks(items: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    for index in range(0, len(items), size):
        yield items[index : index + size]


def _row_error(
    job_id: int,
    dataset: str,
    phase: str,
    line: int,
    row: dict[str, str],
    code: str,
    message: str,
    key: str | None = None,
) -> RowError:
    return {
        "job_id": job_id,
        "dataset_name": dataset,
        "line_number": line,
        "external_key": key or row.get("tconst") or row.get("nconst") or row.get("titleId"),
        "phase": phase,
        "error_code": code,
        "error_message": message,
        "raw_data": json.dumps(row, ensure_ascii=False),
    }


def stream_tsv_batches(
    path: Path,
    batch_size: int,
    start_line: int = 1,
    start_offset: int = 0,
) -> Iterator[list[InputRow]]:
    """Stream physical TSV records, checkpointing the uncompressed gzip offset.

    IMDb dataset records are one physical TSV line each. Using binary readline
    keeps gzip offsets seekable, unlike TextIOWrapper iteration cookies.
    """
    with gzip.open(path, "rb") as stream:
        header_bytes = stream.readline()
        if not header_bytes:
            raise ValueError("Dataset is empty")
        headers = next(csv.reader(
            [header_bytes.decode("utf-8").rstrip("\r\n")],
            delimiter="\t",
            quoting=csv.QUOTE_NONE,
        ))
        line_number = 1

        if start_offset > 0:
            stream.seek(start_offset)
            line_number = start_line
        elif start_line > 1:
            for _ in range(start_line - 1):
                if not stream.readline():
                    raise ValueError("Checkpoint is beyond the end of the dataset")
                line_number += 1

        batch: list[InputRow] = []
        while raw_line := stream.readline():
            line_number += 1
            offset = stream.tell()
            decoded = raw_line.decode("utf-8").rstrip("\r\n")
            try:
                row = _parse_tsv_values(decoded, headers)
            except (csv.Error, ValueError) as error:
                row = {"__parse_error__": str(error), "__raw__": decoded}
            batch.append((line_number, offset, row))
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch


async def get_or_create_source(db: AsyncSession) -> Source:
    source = (await db.execute(select(Source).where(Source.code == "imdb"))).scalar_one_or_none()
    if source:
        return source
    source = Source(
        code="imdb",
        name="IMDb",
        home_url="https://www.imdb.com/",
        terms_url="https://developer.imdb.com/non-commercial-datasets/",
    )
    db.add(source)
    await db.flush()
    return source


async def download_dataset(dataset: str) -> Path:
    if dataset not in DATASETS:
        raise ValueError(f"Unsupported IMDb dataset: {dataset}")
    async with _DOWNLOAD_LOCKS[dataset]:
        existing = get_downloaded_dataset(dataset)
        if existing:
            return existing
        target = get_settings().import_path / dataset
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(target.suffix + ".part")
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=120) as client:
                async with client.stream("GET", f"{BASE_URL}/{dataset}") as response:
                    response.raise_for_status()
                    with temporary.open("wb") as output:
                        async for chunk in response.aiter_bytes(1024 * 1024):
                            output.write(chunk)
            with gzip.open(temporary, "rb") as stream:
                header = stream.readline().decode("utf-8").rstrip("\r\n")
            if header != _expected_header(dataset):
                raise ValueError(f"Unexpected TSV header for {dataset}")
            temporary.replace(target)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
        return target.resolve()


async def _get_id_map(
    db: AsyncSession,
    model: Any,
    key_attribute: str,
    keys: Sequence[Any],
) -> dict[Any, int]:
    result: dict[Any, int] = {}
    column = getattr(model, key_attribute)
    unique_keys = list(set(keys))
    for key_chunk in _chunks(unique_keys, 5000):
        rows = await db.execute(select(column, model.id).where(column.in_(key_chunk)))
        result.update((key, identifier) for key, identifier in rows.all())
    return result


async def _get_existing_values(
    db: AsyncSession,
    model: Any,
    key_attribute: str,
    keys: Sequence[Any],
) -> set[Any]:
    result: set[Any] = set()
    column = getattr(model, key_attribute)
    unique_keys = list(set(keys))
    for key_chunk in _chunks(unique_keys, 5000):
        rows = await db.execute(select(column).where(column.in_(key_chunk)))
        result.update(value for (value,) in rows.all())
    return result


async def _execute_many(db: AsyncSession, statement: Any, values: list[dict[str, Any]]) -> None:
    if values:
        await db.execute(statement, values)


def _upsert(model: Any, conflict: list[Any], fields: list[str] | None = None) -> Any:
    table = model.__table__
    statement = pg_insert(table)
    conflict_columns = [table.c[column.key] for column in conflict]
    if fields:
        return statement.on_conflict_do_update(
            index_elements=conflict_columns,
            set_={field: statement.excluded[field] for field in fields},
        )
    return statement.on_conflict_do_nothing(index_elements=conflict_columns)


def _raw_import_errors(errors: list[RowError]) -> list[ImportError]:
    return [ImportError(**error) for error in errors]


async def _process_titles(db: AsyncSession, batch: list[InputRow], job: ImportJob) -> tuple[int, int, int, list[RowError]]:
    phase, dataset = "title_basics", job.dataset_name
    values_by_key: dict[str, dict[str, Any]] = {}
    errors: list[RowError] = []
    genre_names: set[str] = set()
    genres_by_title: dict[str, list[str]] = {}
    for line, _, row in batch:
        key = row.get("tconst")
        if row.get("__parse_error__"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_TSV_ROW", row["__parse_error__"]))
            continue
        if not key or not row.get("primaryTitle") or not row.get("titleType"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_REQUIRED_FIELD", "Title ID, title type, and primary title are required"))
            continue
        if key in values_by_key:
            errors.append(_row_error(job.id, dataset, phase, line, row, "DUPLICATE_SOURCE_ROW", "Duplicate title ID in the same batch", key))
            continue
        values_by_key[key] = {
            "imdb_tconst": key,
            "title_type": row["titleType"],
            "primary_title": row["primaryTitle"],
            "original_title": null_text(row.get("originalTitle")),
            "is_adult": row.get("isAdult") == "1",
            "start_year": null_int(row.get("startYear")),
            "end_year": null_int(row.get("endYear")),
            "runtime_minutes": null_int(row.get("runtimeMinutes")),
        }
        names = [] if row.get("genres") in (None, "\\N") else [name.strip() for name in row["genres"].split(",")]
        genres_by_title[key] = [name.lower() for name in names if name]
        genre_names.update(name.lower() for name in names if name)

    keys = list(values_by_key)
    existing = await _get_existing_values(db, Title, "imdb_tconst", keys)
    await _execute_many(
        db,
        _upsert(
            Title,
            [Title.imdb_tconst],
            ["title_type", "primary_title", "original_title", "is_adult", "start_year", "end_year", "runtime_minutes"],
        ),
        list(values_by_key.values()),
    )
    title_ids = await _get_id_map(db, Title, "imdb_tconst", keys)

    genre_values = [{"name": name, "normalized_name": name} for name in genre_names]
    await _execute_many(db, _upsert(Genre, [Genre.normalized_name]), genre_values)
    genre_ids = await _get_id_map(db, Genre, "normalized_name", list(genre_names))
    associations = [
        {"title_id": title_ids[tconst], "genre_id": genre_ids[genre]}
        for tconst, genres in genres_by_title.items()
        for genre in genres
        if tconst in title_ids and genre in genre_ids
    ]
    await _execute_many(db, _upsert(TitleGenre, [TitleGenre.title_id, TitleGenre.genre_id]), associations)
    return len(keys) - len(existing), len(existing), len(errors), errors


async def _process_people(db: AsyncSession, batch: list[InputRow], job: ImportJob) -> tuple[int, int, int, list[RowError]]:
    phase, dataset = "name_basics", job.dataset_name
    values_by_key: dict[str, dict[str, Any]] = {}
    professions_by_person: dict[str, set[str]] = {}
    errors: list[RowError] = []
    for line, _, row in batch:
        key = row.get("nconst")
        if row.get("__parse_error__"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_TSV_ROW", row["__parse_error__"]))
            continue
        if not key or not row.get("primaryName"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_REQUIRED_FIELD", "Person ID and primary name are required"))
            continue
        if key in values_by_key:
            errors.append(_row_error(job.id, dataset, phase, line, row, "DUPLICATE_SOURCE_ROW", "Duplicate person ID in the same batch", key))
            continue
        values_by_key[key] = {
            "imdb_nconst": key,
            "primary_name": row["primaryName"],
            "birth_year": null_int(row.get("birthYear")),
            "death_year": null_int(row.get("deathYear")),
        }
        profession_values = row.get("primaryProfession", "")
        professions_by_person[key] = set() if profession_values == "\\N" else {
            name.strip() for name in profession_values.split(",") if name.strip()
        }

    keys = list(values_by_key)
    existing = await _get_existing_values(db, Person, "imdb_nconst", keys)
    await _execute_many(
        db,
        _upsert(Person, [Person.imdb_nconst], ["primary_name", "birth_year", "death_year"]),
        list(values_by_key.values()),
    )
    person_ids = await _get_id_map(db, Person, "imdb_nconst", keys)
    profession_names = sorted({name for names in professions_by_person.values() for name in names})
    await _execute_many(db, _upsert(Profession, [Profession.name]), [{"name": name} for name in profession_names])
    profession_ids = await _get_id_map(db, Profession, "name", profession_names)
    associations = [
        {"person_id": person_ids[key], "profession_id": profession_ids[name]}
        for key, names in professions_by_person.items()
        for name in names
        if key in person_ids and name in profession_ids
    ]
    await _execute_many(
        db,
        _upsert(PersonProfession, [PersonProfession.person_id, PersonProfession.profession_id]),
        associations,
    )
    return len(keys) - len(existing), len(existing), len(errors), errors


async def _process_ratings(
    db: AsyncSession, source: Source, batch: list[InputRow], job: ImportJob
) -> tuple[int, int, int, list[RowError]]:
    phase, dataset = "title_ratings", job.dataset_name
    title_keys = [row.get("tconst", "") for _, _, row in batch]
    title_ids = await _get_id_map(db, Title, "imdb_tconst", title_keys)
    values_by_key: dict[int, dict[str, Any]] = {}
    errors: list[RowError] = []
    for line, _, row in batch:
        key = row.get("tconst")
        if row.get("__parse_error__"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_TSV_ROW", row["__parse_error__"]))
            continue
        if not key or key not in title_ids:
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_TITLE", "Rating references a title that has not been imported"))
            continue
        try:
            values_by_key[title_ids[key]] = {
                "title_id": title_ids[key],
                "source_id": source.id,
                "average_rating": float(row["averageRating"]),
                "vote_count": int(row["numVotes"]),
            }
        except (KeyError, ValueError) as error:
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_RATING", str(error), key))

    title_ids_to_write = list(values_by_key)
    existing = await _get_existing_values(db, Rating, "title_id", title_ids_to_write)
    await _execute_many(
        db,
        _upsert(Rating, [Rating.title_id, Rating.source_id], ["average_rating", "vote_count"]),
        list(values_by_key.values()),
    )
    return len(title_ids_to_write) - len(existing), len(existing), len(errors), errors


async def _process_aliases(
    db: AsyncSession, batch: list[InputRow], job: ImportJob
) -> tuple[int, int, int, list[RowError]]:
    phase, dataset = "title_akas", job.dataset_name
    title_keys = [row.get("titleId", "") for _, _, row in batch]
    title_ids = await _get_id_map(db, Title, "imdb_tconst", title_keys)
    values_by_key: dict[tuple[int, str], dict[str, Any]] = {}
    errors: list[RowError] = []
    for line, _, row in batch:
        external_id = row.get("titleId")
        if row.get("__parse_error__"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_TSV_ROW", row["__parse_error__"]))
            continue
        if not external_id or external_id not in title_ids:
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_TITLE", "Alternate title references a title that has not been imported"))
            continue
        if not row.get("title") or not row.get("ordering"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_REQUIRED_FIELD", "Alias title and ordering are required"))
            continue
        external_key = f"{external_id}:{row['ordering']}"
        values_by_key[(title_ids[external_id], external_key)] = {
            "title_id": title_ids[external_id],
            "source_external_key": external_key,
            "title": row["title"],
            "region": null_text(row.get("region")),
            "language": null_text(row.get("language")),
            "types": null_text(row.get("types")),
            "attributes": null_text(row.get("attributes")),
            "is_original_title": row.get("isOriginalTitle") == "1",
        }
    keys = list(values_by_key)
    existing = set()
    for key_chunk in _chunks(keys, 2000):
        result = await db.execute(
            select(TitleAlias.title_id, TitleAlias.source_external_key).where(
                tuple_(TitleAlias.title_id, TitleAlias.source_external_key).in_(key_chunk)
            )
        )
        existing.update(result.all())
    await _execute_many(
        db,
        _upsert(
            TitleAlias,
            [TitleAlias.title_id, TitleAlias.source_external_key],
            ["title", "region", "language", "types", "attributes", "is_original_title"],
        ),
        list(values_by_key.values()),
    )
    return len(keys) - len(existing), len(existing), len(errors), errors


async def _process_crew(
    db: AsyncSession, source: Source, batch: list[InputRow], job: ImportJob
) -> tuple[int, int, int, list[RowError]]:
    phase, dataset = "title_crew", job.dataset_name
    title_keys = [row.get("tconst", "") for _, _, row in batch]
    person_keys = [
        person_id
        for _, _, row in batch
        for column in ("directors", "writers")
        for person_id in (() if row.get(column) == "\\N" else row.get(column, "").split(","))
    ]
    title_ids = await _get_id_map(db, Title, "imdb_tconst", title_keys)
    person_ids = await _get_id_map(db, Person, "imdb_nconst", person_keys)
    values_by_key: dict[str, dict[str, Any]] = {}
    errors: list[RowError] = []
    for line, _, row in batch:
        if row.get("__parse_error__"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_TSV_ROW", row["__parse_error__"]))
            continue
        tconst = row.get("tconst")
        if not tconst or tconst not in title_ids:
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_TITLE", "Crew record references a title that has not been imported"))
            continue
        for column, credit_type in (("directors", "director"), ("writers", "writer")):
            people = [] if row.get(column) in (None, "\\N") else row[column].split(",")
            for nconst in people:
                if nconst not in person_ids:
                    errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_PERSON", f"Crew reference {nconst} has not been imported"))
                    continue
                external_key = f"crew:{tconst}:{credit_type}:{nconst}"
                values_by_key[external_key] = {
                    "title_id": title_ids[tconst],
                    "person_id": person_ids[nconst],
                    "source_id": source.id,
                    "source_external_key": external_key,
                    "credit_type": credit_type,
                    "department": credit_type,
                    "job": None,
                    "ordering": None,
                }
    keys = list(values_by_key)
    existing = await _get_existing_values(db, Credit, "source_external_key", keys)
    await _execute_many(
        db,
        _upsert(
            Credit,
            [Credit.source_id, Credit.source_external_key],
            ["title_id", "person_id", "credit_type", "department", "job", "ordering"],
        ),
        list(values_by_key.values()),
    )
    return len(keys) - len(existing), len(existing), len(errors), errors


async def _process_episodes(
    db: AsyncSession, batch: list[InputRow], job: ImportJob
) -> tuple[int, int, int, list[RowError]]:
    phase, dataset = "title_episode", job.dataset_name
    title_keys = [key for _, _, row in batch for key in (row.get("tconst", ""), row.get("parentTconst", ""))]
    title_ids = await _get_id_map(db, Title, "imdb_tconst", title_keys)
    parsed: dict[tuple[int, int], dict[str, Any]] = {}
    season_keys: set[tuple[int, int]] = set()
    errors: list[RowError] = []
    for line, _, row in batch:
        if row.get("__parse_error__"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_TSV_ROW", row["__parse_error__"]))
            continue
        episode_tconst, parent_tconst = row.get("tconst"), row.get("parentTconst")
        if episode_tconst not in title_ids or parent_tconst not in title_ids:
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_TITLE", "Episode or series title has not been imported"))
            continue
        season_number, episode_number = null_int(row.get("seasonNumber")), null_int(row.get("episodeNumber"))
        series_id, episode_id = title_ids[parent_tconst], title_ids[episode_tconst]
        key = (series_id, episode_id)
        parsed[key] = {
            "series_title_id": series_id,
            "episode_title_id": episode_id,
            "season_number": season_number,
            "episode_number": episode_number,
        }
        if season_number is not None:
            season_keys.add((series_id, season_number))
    for key_chunk in _chunks(list(season_keys), 2000):
        await _execute_many(
            db,
            _upsert(Season, [Season.series_title_id, Season.season_number]),
            [{"series_title_id": series_id, "season_number": number} for series_id, number in key_chunk],
        )
    season_map: dict[tuple[int, int], int] = {}
    if season_keys:
        series_ids = list({series_id for series_id, _ in season_keys})
        for series_chunk in _chunks(series_ids, 5000):
            result = await db.execute(select(Season.series_title_id, Season.season_number, Season.id).where(Season.series_title_id.in_(series_chunk)))
            season_map.update({(series_id, number): identifier for series_id, number, identifier in result.all()})
    for value in parsed.values():
        number = value["season_number"]
        value["season_id"] = season_map.get((value["series_title_id"], number)) if number is not None else None
    keys = list(parsed)
    existing: set[tuple[int, int]] = set()
    for key_chunk in _chunks(keys, 2000):
        result = await db.execute(
            select(Episode.series_title_id, Episode.episode_title_id).where(
                tuple_(Episode.series_title_id, Episode.episode_title_id).in_(key_chunk)
            )
        )
        existing.update(result.all())
    await _execute_many(
        db,
        _upsert(
            Episode,
            [Episode.series_title_id, Episode.episode_title_id],
            ["season_id", "season_number", "episode_number"],
        ),
        list(parsed.values()),
    )
    return len(keys) - len(existing), len(existing), len(errors), errors


def _principal_character_names(value: str | None) -> list[str]:
    if not value or value == "\\N":
        return []
    try:
        parsed = json.loads(value)
        if isinstance(parsed, list):
            return [str(name) for name in parsed if str(name)]
    except json.JSONDecodeError:
        pass
    return [value]


async def _process_principals(
    db: AsyncSession, source: Source, batch: list[InputRow], job: ImportJob
) -> tuple[int, int, int, list[RowError]]:
    phase, dataset = "title_principals", job.dataset_name
    title_keys = [row.get("tconst", "") for _, _, row in batch]
    person_keys = [row.get("nconst", "") for _, _, row in batch]
    title_ids = await _get_id_map(db, Title, "imdb_tconst", title_keys)
    person_ids = await _get_id_map(db, Person, "imdb_nconst", person_keys)
    credits: dict[str, dict[str, Any]] = {}
    character_rows: list[tuple[str, str, str, int, int, int]] = []
    errors: list[RowError] = []
    for line, _, row in batch:
        if row.get("__parse_error__"):
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_TSV_ROW", row["__parse_error__"]))
            continue
        tconst, nconst = row.get("tconst"), row.get("nconst")
        if tconst not in title_ids or nconst not in person_ids:
            errors.append(_row_error(job.id, dataset, phase, line, row, "MISSING_CREDIT_ENTITY", "Principal references a missing title or person"))
            continue
        ordering = null_int(row.get("ordering"))
        if ordering is None:
            errors.append(_row_error(job.id, dataset, phase, line, row, "INVALID_ORDERING", "Principal ordering must be an integer"))
            continue
        category = row.get("category", "")
        external_key = f"principal:{tconst}:{ordering}"
        credit_type = "cast" if category in ("actor", "actress") else "crew"
        credits[external_key] = {
            "title_id": title_ids[tconst],
            "person_id": person_ids[nconst],
            "source_id": source.id,
            "source_external_key": external_key,
            "credit_type": credit_type,
            "department": category,
            "job": null_text(row.get("job")),
            "ordering": ordering,
        }
        for index, name in enumerate(_principal_character_names(row.get("characters"))):
            character_key = f"{external_key}:character:{index}"
            character_rows.append((character_key, name, external_key, title_ids[tconst], person_ids[nconst], line))

    credit_keys = list(credits)
    existing_credits = await _get_existing_values(db, Credit, "source_external_key", credit_keys)
    await _execute_many(
        db,
        _upsert(
            Credit,
            [Credit.source_id, Credit.source_external_key],
            ["title_id", "person_id", "credit_type", "department", "job", "ordering"],
        ),
        list(credits.values()),
    )
    credit_ids = await _get_id_map(db, Credit, "source_external_key", credit_keys)

    character_values = [
        {
            "source_id": source.id,
            "source_external_key": key,
            "canonical_name": name,
        }
        for key, name, *_ in character_rows
    ]
    existing_characters = await _get_existing_values(db, Character, "source_external_key", [item["source_external_key"] for item in character_values])
    await _execute_many(
        db,
        _upsert(
            Character,
            [Character.source_id, Character.source_external_key],
            ["canonical_name"],
        ),
        character_values,
    )
    character_ids = await _get_id_map(db, Character, "source_external_key", [item["source_external_key"] for item in character_values])
    appearances = []
    for key, _, credit_key, title_id, person_id, _ in character_rows:
        if key in character_ids and credit_key in credit_ids:
            appearances.append({
                "character_id": character_ids[key],
                "credit_id": credit_ids[credit_key],
                "title_id": title_id,
                "person_id": person_id,
                "portrayal_type": "voice" if "voice" in credits[credit_key]["department"].lower() else "on_screen",
            })
    await _execute_many(
        db,
        _upsert(CharacterAppearance, [CharacterAppearance.credit_id, CharacterAppearance.character_id]),
        appearances,
    )
    return len(credit_keys) - len(existing_credits), len(existing_credits), len(errors), errors


async def _process_batch(
    db: AsyncSession,
    source: Source,
    batch: list[InputRow],
    job: ImportJob,
) -> tuple[int, int, int, list[RowError]]:
    phase = DATASETS[job.dataset_name]
    if phase == "title_basics":
        return await _process_titles(db, batch, job)
    if phase == "name_basics":
        return await _process_people(db, batch, job)
    if phase == "title_ratings":
        return await _process_ratings(db, source, batch, job)
    if phase == "title_akas":
        return await _process_aliases(db, batch, job)
    if phase == "title_crew":
        return await _process_crew(db, source, batch, job)
    if phase == "title_episode":
        return await _process_episodes(db, batch, job)
    if phase == "title_principals":
        return await _process_principals(db, source, batch, job)
    raise ValueError(f"Unsupported IMDb dataset phase: {phase}")


def find_job_snapshot(job: ImportJob) -> Path | None:
    if job.snapshot_path:
        stored = Path(job.snapshot_path)
        candidates = [stored] if stored.is_absolute() else [
            Path.cwd() / stored,
            PROJECT_ROOT / stored,
            PROJECT_ROOT / "backend" / stored,
        ]
        candidates.extend([
            get_settings().import_path / job.dataset_name,
            PROJECT_ROOT / "backend" / "data" / "imports" / job.dataset_name,
        ])
        for candidate in candidates:
            if candidate.is_file():
                return candidate.resolve()
    return None


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


async def _latest_checkpoint(db: AsyncSession, job_id: int) -> ImportCheckpoint | None:
    result = await db.execute(
        select(ImportCheckpoint)
        .where(ImportCheckpoint.job_id == job_id)
        .order_by(ImportCheckpoint.id.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()


async def _append_batch_errors(db: AsyncSession, errors: list[RowError]) -> None:
    if errors:
        db.add_all(_raw_import_errors(errors))


async def _retry_parse_errors(
    db: AsyncSession,
    source: Source,
    snapshot: Path,
    job: ImportJob,
) -> None:
    with gzip.open(snapshot, "rb") as stream:
        header_bytes = stream.readline()
    headers = next(csv.reader(
        [header_bytes.decode("utf-8").rstrip("\r\n")],
        delimiter="\t",
        quoting=csv.QUOTE_NONE,
    ))
    last_error_id = 0
    while True:
        result = await db.execute(
            select(ImportError)
            .where(
                ImportError.job_id == job.id,
                ImportError.error_code == "INVALID_TSV_ROW",
                ImportError.id > last_error_id,
            )
            .order_by(ImportError.id)
            .limit(100)
        )
        errors = result.scalars().all()
        if not errors:
            return
        for error in errors:
            last_error_id = error.id
            raw_data = json.loads(error.raw_data or "{}")
            raw_line = raw_data.get("__raw__")
            if raw_line is None:
                continue
            try:
                row = _parse_tsv_values(raw_line, headers)
            except (csv.Error, ValueError):
                continue
            inserted, updated, _, row_errors = await _process_batch(
                db,
                source,
                [(error.line_number or 0, 0, row)],
                job,
            )
            if row_errors:
                await db.rollback()
                job = await db.get(ImportJob, job.id)
                continue
            await db.delete(error)
            job.records_failed = max(0, job.records_failed - 1)
            job.records_inserted += inserted
            job.records_updated += updated
            await db.commit()
            job = await db.get(ImportJob, job.id)


async def _fail_batch(
    db: AsyncSession,
    job_id: int,
    dataset: str,
    phase: str,
    batch: list[InputRow],
    error: Exception,
) -> None:
    await db.rollback()
    job = await db.get(ImportJob, job_id)
    if job is None:
        return
    job.status = "failed"
    job.finished_at = datetime.now(timezone.utc)
    first_line = batch[0][0] if batch else None
    last_line = batch[-1][0] if batch else None
    db.add(ImportError(
        job_id=job_id,
        dataset_name=dataset,
        line_number=first_line,
        phase=phase,
        error_code="BATCH_TRANSACTION_FAILED",
        error_message=f"Batch at lines {first_line}-{last_line} was rolled back: {type(error).__name__}: {error}",
        raw_data=None,
    ))
    await db.commit()


async def import_dataset(job_id: int) -> None:
    async with SessionLocal() as db:
        job = await db.get(ImportJob, job_id)
        if job is None or job.status not in ("queued", "running"):
            return
        phase = DATASETS.get(job.dataset_name)
        if phase is None:
            job.status = "failed"
            job.finished_at = datetime.now(timezone.utc)
            await db.commit()
            return
        try:
            source = await get_or_create_source(db)
            await db.commit()
            snapshot = find_job_snapshot(job)
            if snapshot is None:
                raise FileNotFoundError(
                    "The downloaded dataset snapshot is missing. Download the dataset before starting an import."
                )
            actual_hash = _sha256(snapshot)
            if job.snapshot_sha256 and job.snapshot_sha256 != actual_hash:
                raise ValueError("Stored dataset checksum does not match this job; refusing to resume against changed data")
            job.snapshot_path = str(snapshot)
            job.snapshot_sha256 = actual_hash
            job.snapshot_size = snapshot.stat().st_size
            if job.started_at is None:
                job.started_at = datetime.now(timezone.utc)
            job.status = "running"
            job.finished_at = None
            await db.commit()

            await _retry_parse_errors(db, source, snapshot, job)
            await db.refresh(job)
            checkpoint = await _latest_checkpoint(db, job.id)
            start_line = checkpoint.line_number if checkpoint else 1
            start_offset = checkpoint.byte_offset if checkpoint else 0
            attempt_base = job.records_processed
            attempt_started = time.monotonic()
            for batch in stream_tsv_batches(
                snapshot,
                max(100, min(job.batch_size, 1000000)),
                start_line=start_line,
                start_offset=start_offset,
            ):
                await db.refresh(job)
                if job.status in ("cancelling", "cancelled"):
                    job.status = "cancelled"
                    job.finished_at = datetime.now(timezone.utc)
                    await db.commit()
                    return
                try:
                    inserted, updated, _, errors = await _process_batch(db, source, batch, job)
                    await _append_batch_errors(db, errors)
                    job.records_processed += len(batch)
                    job.records_inserted += inserted
                    job.records_updated += updated
                    fatal_codes = {
                        "INVALID_TSV_ROW",
                        "MISSING_REQUIRED_FIELD",
                        "INVALID_RATING",
                        "INVALID_ORDERING",
                    }
                    failed = sum(error["error_code"] in fatal_codes for error in errors)
                    job.records_failed += failed
                    job.records_skipped += len(errors) - failed
                    job.current_line = batch[-1][0]
                    job.current_byte_offset = batch[-1][1]
                    elapsed = max(time.monotonic() - attempt_started, 0.001)
                    job.records_per_second = (job.records_processed - attempt_base) / elapsed
                    db.add(ImportCheckpoint(
                        job_id=job.id,
                        dataset_name=job.dataset_name,
                        phase=phase,
                        line_number=job.current_line,
                        byte_offset=job.current_byte_offset,
                        records_processed=job.records_processed,
                    ))
                    await db.commit()
                except Exception as error:
                    await _fail_batch(db, job.id, job.dataset_name, phase, batch, error)
                    return

            await db.refresh(job)
            if job.status == "cancelling":
                job.status = "cancelled"
            else:
                job.status = "completed"
                job.records_total = job.records_processed
            job.finished_at = datetime.now(timezone.utc)
            await db.commit()
        except Exception as error:
            await db.rollback()
            job = await db.get(ImportJob, job_id)
            if job is None:
                return
            job.status = "failed"
            job.finished_at = datetime.now(timezone.utc)
            db.add(ImportError(
                job_id=job.id,
                dataset_name=job.dataset_name,
                phase=phase,
                error_code="IMPORT_SETUP_FAILED",
                error_message=f"{type(error).__name__}: {error}",
                raw_data=None,
            ))
            await db.commit()


async def mark_interrupted_jobs() -> None:
    async with SessionLocal() as db:
        now = datetime.now(timezone.utc)
        await db.execute(
            update(ImportJob)
            .where(ImportJob.status.in_(("running", "queued", "cancelling")))
            .values(status="interrupted", finished_at=now)
        )
        await db.commit()
