# Import Strategy

## Sequence

Recommended sequence:

1. `name.basics.tsv.gz`
2. `title.basics.tsv.gz`
3. `title.ratings.tsv.gz`
4. `title.akas.tsv.gz`
5. `title.crew.tsv.gz`
6. `title.episode.tsv.gz`
7. `title.principals.tsv.gz`

## Processing

Imports are:

- streaming
- gzip-aware
- batch committed
- checkpointed
- idempotent
- retryable
- cancellation-aware

The Download action fetches the dataset to the configured import directory and validates its expected gzip/TSV header. Start import is enabled only after that snapshot is available, and the API rejects attempts to start without it. The importer records SHA-256 and compressed size, then streams one physical TSV line at a time. Each job persists its batch size. PostgreSQL upserts and relationship inserts run in one transaction per configured batch; title/person IDs are fetched in bounded `IN` queries rather than looked up row by row.

Default batch sizes are 5,000 for title basics, names, aliases, crew, and principals; and 10,000 for ratings and episodes. Each dataset can be configured from 100 to 1,000,000 rows. Larger batches require more memory, delay checkpoints and cancellation, and may not improve throughput. The batch-size setting is copied onto a job when it starts; changing the setting does not alter an active or resumable job.

After each committed batch, the job stores processed/inserted/updated/skipped/failed counts, current line and uncompressed gzip offset, throughput, and a checkpoint. The UI polls active jobs every two seconds. An exact percentage is shown when a total is known; otherwise progress is reported as processed rows, current line, elapsed time, and rows per second rather than inventing a percentage.

Malformed rows and unresolved references are recorded with their dataset, line, external key, error code/message, and raw row. `GET /api/v1/imports/jobs/{id}/errors.csv` streams the report without buffering the full error set in memory. Batch-level database failures roll back that batch and leave the checkpoint at the previous committed batch for retry.

## Refresh

IMDb TSV refreshes are complete snapshot files rather than a guaranteed public incremental feed. Each refresh downloads, validates, upserts, and reconciles. It does not wholesale delete canonical records.

## Recovery

An import checkpoint records phase, line, uncompressed byte offset, and processed count. Resume verifies the saved snapshot checksum, seeks to the checkpoint, and starts after the last committed batch. Legacy checkpoints without an offset are supported by scanning to their recorded line before continuing. Cancellation is cooperative at batch boundaries; application restarts mark running jobs interrupted so they can be explicitly resumed.

The downloaded snapshot must remain on disk for recovery. If it is missing or its checksum differs, resume is refused rather than applying a checkpoint to a different daily snapshot; download the dataset again and start a fresh job.
