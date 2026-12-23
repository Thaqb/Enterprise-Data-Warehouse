# Enterprise Data Warehouse

Loads data from the [Hostfully](https://www.hostfully.com/) property management API into BigQuery and turns it into tables for reports: bookings, payments, prices, guests, properties and reviews.

```mermaid
flowchart LR
    A[Hostfully API] -->|dlt| B[raw tables]
    B -->|dbt| C[staging views]
    C -->|dbt| D[marts]
    D -->|dbt| E[snapshots]
```

GitHub Actions runs everything. There is no server to maintain.

## Layout

| Folder | What |
|---|---|
| [`ingest/`](ingest) | Python package that loads the API data into the raw tables (dlt) |
| [`transform/`](transform) | dbt project with the staging views, marts, snapshots and tests |
| [`.github/workflows/`](.github/workflows) | the scheduled pipelines |

## Pipelines

| Workflow | Loads | When (Africa/Cairo) |
|---|---|---|
| `bookings` | leads, orders, payments, messages | every 4 hours |
| `payments-recheck` | payments again, to catch added and deleted ones | every night |
| `properties` | properties, calendar, reviews | every day |
| `agency` | agency, employees, promo codes | 1st and 15th of the month |

- Each workflow loads the data, then builds and tests the dbt models that depend on it. If the load fails, dbt doesn't run.
- Only one workflow runs at a time. The others wait in line.
- `dbt-full-build` rebuilds all models without loading new data. It is started by hand.

## Environments

| Branch | GitHub environment | Writes to |
|---|---|---|
| `main` | `prod` | the prod datasets |
| any other | `dev` | the `test_*` datasets |

The workflows log in to Google Cloud without a stored key (Workload Identity Federation). The only secret is `HOSTFULLY_API_KEY`, set in both GitHub environments.

## Run it locally

You need [uv](https://docs.astral.sh/uv/) and Python 3.12. The setup steps are in [`ingest/README.md`](ingest/README.md) and [`transform/README.md`](transform/README.md).
