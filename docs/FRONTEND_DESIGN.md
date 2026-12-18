# Frontend Design

## Foundation

- React 18
- Vite
- TypeScript
- React Router
- TanStack Query
- Lucide icons

## Layout

A persistent left sidebar provides Dashboard, Movies, Television, People, Characters, Companies, Genres, Data Import, Data Quality, and Settings.

Companies and data-quality pages explicitly identify unavailable or future source capabilities instead of pretending to work.

## Data behavior

All real values come from `/api/v1`. Browse pages use server-side search/pagination. Detail pages are split into overview, genres/ratings, credits, aliases, episodes, and relationships.

Loading, error, empty, and pagination components are shared. Mobile navigation collapses to a narrow icon sidebar.

## Import administration

The Data Import page lets users download each dataset, configure a 100-1,000,000 row batch size, and start imports only after the backend confirms a complete download. It warns that large batches consume more memory and delay checkpoints and cancellation. It also monitors processed/inserted/updated/skipped/failed counts, current line, elapsed time, and rows per second. New jobs use the configured batch size; resumed jobs retain their stored value.

Cancelled, failed, and interrupted jobs have a Resume action. Error rows are downloadable as a streamed CSV report. Progress remains indeterminate when the full source row count is not known; the UI does not fabricate a percentage.
