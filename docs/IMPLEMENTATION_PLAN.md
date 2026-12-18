# Implementation Plan

1. **Foundation:** configuration, virtual environment, frontend scaffold, documentation.
2. **Database:** migrations, models, constraints, indexes.
3. **FastAPI:** schemas, routers, errors, health/dashboard endpoints.
4. **Frontend:** shell, routing, API client, browse/dashboard pages.
5. **Importer:** download, stream, checkpoints, all seven dataset mappings.
6. **Import UI:** history, progress, cancellation, errors, schedule.
7. **Catalog UI:** movies, television, people, characters, seasons, episodes.
8. **Search:** PostgreSQL FTS, trigram, benchmark and tune.
9. **Data quality:** reconciliation and source coverage reports.
10. **Verification:** migration, API, importer, database, frontend, and integration tests.

At each phase, run targeted tests, type/lint checks, and fix failures before advancing.
