# MovieVault Architecture

## Runtime

MovieVault uses independent processes:

- FastAPI under `backend/`
- React/Vite/TypeScript under `frontend/`
- PostgreSQL as the authoritative database
- PostgreSQL-backed import jobs and checkpoints
- Local staging files under `data/imports`

No Docker, Redis, Elasticsearch, Neo4j, or graph database is required initially.

## Backend boundaries

- `api/v1`: HTTP contracts and status/error behavior
- `schemas`: Pydantic request/response models
- `models`: SQLAlchemy entities
- `db`: engine, sessions, and declarative base
- `importers`: streaming IMDb download and normalization
- `jobs`: persisted job state and lifecycle
- `search`: PostgreSQL FTS/trigram search extensions

The backend is a modular monolith. Domain boundaries remain explicit so a worker process or additional source adapter can be extracted later.

## Data flow

React calls `/api/v1`. FastAPI validates requests, queries SQLAlchemy, and returns paginated JSON. Import routes create PostgreSQL job records. A FastAPI background task downloads and streams a gzip TSV, then upserts canonical entities. All data mutations use explicit database sessions and transactions.

## Scalability

- Streaming gzip parsing
- bounded batches
- PostgreSQL staging/copy or batched upserts
- B-tree, GIN, FTS, and pg_trgm indexes
- bounded API page sizes
- aggregate refreshes instead of frontend aggregation

External search infrastructure is deferred until measured query behavior justifies it.
