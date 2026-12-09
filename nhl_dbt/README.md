# nhl_dbt

dbt project that turns raw NHL API JSON (in Cloudflare R2, exposed through ClickHouse `raw.*` tables) into typed, tested models. See the [main README](../README.md) for the full architecture.

| Folder | ClickHouse database | Materialization | Purpose |
|---|---|---|---|
| `models/staging/` | `staging` | view | Parse JSON into typed, snake_case columns, one row per entity per pull |
| `models/marts/` | `marts` | table (MergeTree) | Deduplicated, analytics-ready models |
| `tests/` | n/a | n/a | Custom SQL tests (pass when they return zero rows) |

`macros/generate_schema_name.sql` makes custom schemas map directly to ClickHouse databases (`marts`, not `staging_marts`).

## Run

From the repo root, load credentials, then build:

```
set -a
```
```
source .env
```
```
set +a
```
```
cd nhl_dbt
```
```
dbt build --profiles-dir .
```
