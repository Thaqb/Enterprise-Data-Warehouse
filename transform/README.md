# transform

dbt project that turns the raw Hostfully tables in BigQuery into marts for reports. The raw tables are loaded by [`ingest/`](../ingest).

| Layer | Prod dataset | Dev dataset | What |
|---|---|---|---|
| staging | `staging` | `dev_staging` | one view per raw table, cleaned and typed |
| marts | `marts` | `dev_marts` | `dim_*` and `fct_*` tables for reports |
| snapshots | `snapshots` | `dev_snapshots` | history of changes |

## Run in dev
1. Copy `profiles.example.yml` to `profiles.yml`.
2. Save the key of the `dbt-dev` account as `dbt-dev-credentials.json`. Git ignores both files.
3. Run from this folder:
   ```
   uv sync
   uv run dbt deps
   uv run dbt build
   ```

Dev reads the real raw data in `prod_hostfully`, so the dev datasets hold real guest data. The `dbt-dev` account can't write to any prod dataset.

## Rules
- Only the target named `prod` writes to the prod datasets. Every other target gets the `dev_` prefix.
- Use `dbt build`, not `dbt run`: `fct_bookings` needs `snp_dim_properties` to run first.
- Never drop the prod snapshots. Their history can't be rebuilt.

## Good to know
- `dim_properties` holds only properties listed in Hostfully. Removed ones stay in `snp_dim_properties` (`dbt_valid_to is null` is the last known version).
- `fct_pricing` also holds the next 90 nights once `ingest` loads them. Limit the date to count past nights only.
- In `dim_property_policies`, an empty value means "not set in Hostfully", not "not allowed".
- In `snp_hostfully__transactions`, a payment without a current version was deleted in Hostfully.
