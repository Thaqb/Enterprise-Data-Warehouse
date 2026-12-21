# ingest

Loads Hostfully API data into BigQuery with [dlt](https://dlthub.com/docs).

## Setup

Requires [uv](https://docs.astral.sh/uv/) and Python 3.12.

```bash
uv sync
```

This creates `.venv`, installs `ingest` in editable mode and the `dev` tools (pytest, ruff).

## Checks

```bash
uv run ruff check
uv run ruff format --check
uv run pytest
```

## Layout

```
.dlt/                 dlt config (config.toml committed, secrets.toml gitignored)
src/ingest/
  config/             environment and destination settings
  sources/hostfully/  Hostfully source: client/, resources/, enrichment/
  pipelines/          runnable pipeline jobs
  reporting/          end-of-run report
  utils/              shared helpers
tests/                unit/ and integration/ tests
docs/                 design notes and API specs
```

Run pipelines from this folder: dlt looks for `.dlt/` in the current working directory.
