# Database Design

## Canonical tables

- `sources`
- `external_identifiers`
- `titles`
- `title_aliases`
- `genres` / `title_genres`
- `ratings`
- `seasons`
- `episodes`
- `people`
- `professions` / `person_professions`
- `characters`
- `credits`
- `character_appearances`
- `import_jobs`
- `import_checkpoints`
- `import_errors`
- `dataset_import_settings`

## Key rules

- Titles use internal IDs and unique IMDb `tconst` external IDs.
- People use internal IDs and unique IMDb `nconst` external IDs.
- Characters are separate from people and titles.
- Credits support cast and every crew department in a shared entity.
- Source-aware unique constraints protect idempotent imports.
- Timestamps and source links preserve provenance.
- Import jobs persist batch size, compressed snapshot size/checksum, totals, counters, current line/offset, throughput, status, and timing.
- Checkpoints store uncompressed gzip offsets as 64-bit integers so a job can resume after the last committed batch.
- Source external keys make aliases, credits, and principal character appearances safely upsertable on re-import.
- Import errors retain structured details and the source row for downloadable CSV reports.

## Relationships

A title may have genres, aliases, ratings, episode/season relationships, and credits. A person may have professions, known-for/title links, cast credits, and crew credits. A character may have multiple appearances for a person/title/credit combination.

Character identity is never inferred solely from matching names.

## Search indexes

Add GIN indexes for title/person `tsvector` fields and pg_trgm GIN indexes for primary, alternate, and person names. Filter indexes cover title type, year, genre, title/person relationship, and import status.
