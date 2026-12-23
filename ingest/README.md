# ingest

Loads Hostfully API data into the BigQuery `raw_*` tables with [dlt](https://dlthub.com/docs).

## Setup

Requires [uv](https://docs.astral.sh/uv/) and Python 3.12. Run everything from this folder: dlt looks for `.dlt/` in the current directory.

```bash
uv sync
```

Then create `.dlt/secrets.toml` (gitignored, never commit it):

```toml
[sources.hostfully]
api_key = "..."

[destination.bigquery.credentials]
project_id = "..."
client_email = "..."
private_key = "..."
```

## Run

```bash
uv run python -m ingest.pipelines.bookings
```

| Pipeline | Loads | How often |
|---|---|---|
| `bookings` | leads, orders, transactions, messages | every few hours |
| `payments_recheck` | transactions of recent, current and future stays | once a night |
| `properties` | properties and their details, owners, calendar, reviews | once a day |
| `agency` | agency, employees, promo codes | every 2 weeks |

- Run one pipeline at a time: they share the same saved bookmarks.
- If a Hostfully call fails, the run stops and nothing is loaded.

## Dev and prod

`.dlt/config.toml` holds the dev values: Hostfully sandbox and the `sandbox_hostfully` dataset. For prod, override these with environment variables. Sandbox data is refused in `prod_hostfully`.

- `DATASET_NAME`
- `SOURCES__HOSTFULLY__BASE_URL`
- `SOURCES__HOSTFULLY__INTERNAL_BASE_URL`
- `SOURCES__HOSTFULLY__AGENCY_UID`

The workflows in `.github/workflows/` set these. On `main` they load `prod_hostfully`, on any other branch `test_hostfully`, both from the real API.

The sandbox sometimes answers 401 on `property-rules`, which stops `properties`. Run it again.

## Checks

```bash
uv run ruff check
uv run ruff format --check
uv run pytest
```

## Layout

```
.dlt/                 settings (config.toml) and secrets (secrets.toml)
src/ingest/
  config/             reads and checks the settings
  pipelines/          one file per command, shared steps in run.py
  sources/hostfully/
    client/           API client: key, paging, retries
    resources/        the tables, shared pieces in common.py
tests/unit/           tests with a fake API
```
