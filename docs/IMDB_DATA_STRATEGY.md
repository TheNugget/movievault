# IMDb Data Strategy

## Source

IMDb downloadable TSV datasets are the initial source:

- `title.basics.tsv.gz`
- `title.akas.tsv.gz`
- `title.crew.tsv.gz`
- `title.episode.tsv.gz`
- `title.principals.tsv.gz`
- `title.ratings.tsv.gz`
- `name.basics.tsv.gz`

Official source: <https://datasets.imdbws.com/>.

## Field mapping

- `tconst` maps to title external identifier.
- `nconst` maps to person external identifier.
- `\N` maps to null or unavailable.
- genres/professions split on commas and map to normalized entities.
- principals create typed credits and source-aware character labels.
- episodes and crew preserve title/person relationships.

## Limitations

IMDb TSV files do not provide dependable complete plot summaries, biographies, production companies, posters, comprehensive character descriptions, or every international release field. The application never invents missing values and keeps source metadata visible.

## Licensing

Dataset files and database records remain private. UI/API documentation preserves attribution. IMDb non-commercial terms must be reviewed before redistribution or public exposure.
