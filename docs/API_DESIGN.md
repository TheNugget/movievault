# API Design

## Conventions

- Base: `/api/v1`
- JSON success: `{ "data": ... }`
- JSON pages: `{ "data": [...], "pagination": { ... } }`
- JSON errors: `{ "error": { "code", "message", "details" } }`
- UTC ISO-8601 timestamps
- bounded page sizes
- allowlisted sort/filter fields

## Core endpoint groups

- `/health/*`
- `/dashboard/stats`
- `/titles/search`
- `/movies`
- `/tv/series`
- `/tv/series/{id}/seasons`
- `/tv/episodes/{id}`
- `/people/search`
- `/people/{id}`, `/people/{id}/filmography`
- `/characters`
- `/genres`
- `/imports/datasets`
- `/imports/datasets/{dataset}/download`
- `/imports/settings`
- `/imports/datasets/{dataset}/settings`
- `/imports/jobs`
- `/imports/jobs/{id}/cancel`
- `/imports/jobs/{id}/resume`
- `/imports/jobs/{id}/errors`
- `/imports/jobs/{id}/errors.csv`
- `/settings/import-schedule`

FastAPI generates `/openapi.json` and interactive docs.
