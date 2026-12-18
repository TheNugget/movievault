# Architecture Decisions

## Decisions

- PostgreSQL is authoritative.
- SQLAlchemy/Alembic/FastAPI/Pydantic implement the backend.
- React/Vite/TypeScript implements the frontend.
- IMDb TSV files are the initial source.
- Internal IDs and source external IDs are separate.
- One normalized credit entity supports every department.
- Characters are separate source-aware portrayal records.
- Imports are streaming, checkpointed, and idempotent.
- Full snapshots are reconciled; canonical wholesale deletion is not the default.
- PostgreSQL search indexes are used before external search infrastructure.

## Deferred decisions

- exact private authentication mechanism
- update schedule
- character merge policy across future sources
- destructive reconciliation policy for source-absent entities
- hardware and throughput targets
