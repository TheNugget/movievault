# MovieVault

MovieVault is a private, self-hosted movie and television metadata application using IMDb downloadable datasets. It exposes a versioned REST API for a React frontend and future separate applications.

## Requirements

- Python 3.10+
- PostgreSQL 14+
- Node.js 20+
- Linux server

## Setup

```bash
cd /docker/imdb/movievault
cp .env.example .env
python3 -m venv .venv
.venv/bin/pip install -e '.[test]'
```

Create the PostgreSQL role and database:

```bash
sudo -u postgres psql -c "CREATE ROLE movievault LOGIN PASSWORD 'movievault';"
sudo -u postgres createdb -O movievault movievault
```

Run migrations:

```bash
cd backend
../.venv/bin/alembic upgrade head
```

## Start development processes

Backend:

```bash
cd /docker/imdb/movievault/backend
../.venv/bin/uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

Frontend:

```bash
cd /docker/imdb/movievault/frontend
npm run dev
```

Open `http://127.0.0.1:5173` locally, or use the `Network` URL printed by Vite (for example, `http://192.168.1.121:5173`) from another device on the same LAN. In development, Vite proxies `/api/*` to the backend on the server, so the browser does not need to reach `127.0.0.1:8000` on the client device. API documentation is at `http://127.0.0.1:8000/docs` on the server.

## Tests

```bash
# Create this once, then apply the schema to the isolated test database.
sudo -u postgres createdb -O movievault movievault_test
cd /docker/imdb/movievault/backend
POSTGRES_DB=movievault_test ../.venv/bin/alembic upgrade head

cd /docker/imdb/movievault
POSTGRES_DB=movievault_test PYTHONPATH=backend .venv/bin/pytest
cd frontend
npm run build
```

## Imports

Download each official file from `https://datasets.imdbws.com/` using its Download button before starting an import. Files are stored under `data/imports/`, which is ignored by Git; Start import remains disabled until the backend confirms the downloaded snapshot.

- `GET /api/v1/imports/datasets`
- `POST /api/v1/imports/datasets/{dataset}/download`
- `GET /api/v1/imports/settings`
- `PUT /api/v1/imports/datasets/{dataset}/settings`
- `POST /api/v1/imports/datasets/{dataset}/import`
- `POST /api/v1/imports/jobs/{job_id}/cancel`
- `POST /api/v1/imports/jobs/{job_id}/resume`
- `GET /api/v1/imports/jobs`
- `GET /api/v1/imports/jobs/{job_id}/errors.csv`

Batch sizes are configurable per dataset from the Data Import page (100-1,000,000 rows). Large batches require more memory and take longer to checkpoint or cancel; they may not improve throughput. New jobs save the configured batch size; resumed jobs keep their original value. Job history refreshes with processed, inserted, updated, skipped, failed, current line, elapsed time, and rows/second.

Start import requires a completed, validated download and never downloads implicitly. Resume reuses the saved, checksum-verified snapshot and resumes at the most recently committed gzip checkpoint. Keep the downloaded `.tsv.gz` files until their imports complete. Row errors are retained in the database and streamed to a downloadable CSV report.

The importer currently supports:

- title basics
- name basics
- title ratings
- alternate titles
- crew credits
- episode relationships
- principal credits and character labels

Re-running an import upserts canonical records where the current dependency mapping exists. Malformed rows are recorded in `import_errors`.

## Privacy

IMDb data is retained privately. Do not commit `.env`, downloaded datasets, database dumps, or credentials. Review IMDb's non-commercial dataset terms before exposing or redistributing data.
