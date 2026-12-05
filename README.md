# NHL Data Integrations Warehouse

Pulls data from the public NHL API (`api-web.nhle.com`), lands it as raw JSON in Cloudflare R2, and transforms it in ClickHouse with dbt. Orchestrated with open-source Dagster.

## Architecture

```
NHL API ──► Dagster (nhl_ingestion) ──► Cloudflare R2 ──► ClickHouse (S3 table engine) ──► dbt (nhl_dbt)
            extract & land raw JSON     data lake         reads R2 directly               staging → marts
```

| Layer | Tool | Location |
|---|---|---|
| Orchestration / extract | Dagster (open source) | `nhl_ingestion/` |
| Raw storage (data lake) | Cloudflare R2 (S3-compatible) | bucket `khb-integrations-staging` |
| Warehouse | ClickHouse (open source, Docker) | `compose.yaml` |
| Transform | dbt-clickhouse | `nhl_dbt/` (planned) |
| Dagster run storage | Postgres (Docker) | `compose.yaml` (planned) |

## R2 layout

Every API call is saved as one `.json` file, **byte-for-byte as the API returned it**. No flattening or renaming happens in Python; all parsing happens in dbt. The raw layer is an immutable, replayable record.

### Key convention

```
<source>/<endpoint>/<partition key=value>/.../<file>.json
```

1. **Lowercase snake_case** everywhere (`club_stats`, not `clubStats`).
2. **Endpoint folder = Dagster asset name minus `_raw`** (`nhl_standings_raw` → `nhl/standings/`).
3. **Partitions are Hive-style `key=value` folders** (`dt=2026-12-04`, `season=20262027`) so ClickHouse can expose them as columns (`use_hive_partitioning = 1`) and prune what it reads.
4. **Dates are `YYYY-MM-DD`; timestamps are UTC `YYYYMMDDTHHMMSSZ`** (sortable, no colons).
5. **Snapshots get a timestamp in the filename** (contents change over time; every pull is kept). **Immutable entities are named by their ID** (re-pulling overwrites, so no duplicates).

### Endpoints

| Endpoint | R2 key | Partition source |
|---|---|---|
| `/v1/standings/now` | `nhl/standings/dt=2026-12-04/standings_20261204T153000Z.json` | `date` field in the response |
| `/v1/club-stats/{team}/{season}/{game_type}` | `nhl/club_stats/season=20262027/game_type=2/dt=2026-12-04/TOR_20261204T153000Z.json` | season/game type from the request, `dt` = pull date |
| `/v1/schedule/{date}` *(planned)* | `nhl/schedule/dt=2026-12-04/schedule_20261204T153000Z.json` | requested date |
| `/v1/gamecenter/{game_id}/boxscore` *(planned)* | `nhl/boxscores/season=20262027/2026020412.json` | game ID (final box scores are immutable) |

Game types: `2` = regular season, `3` = playoffs.

### Object metadata

Each object is written with `Content-Type: application/json` and custom metadata:

| Key | Value |
|---|---|
| `source_url` | the exact API URL called |
| `pulled_at` | UTC ISO-8601 time of the request |

## ClickHouse access to R2

R2 credentials live in a ClickHouse **named collection** (`r2_nhl`), so table definitions never contain keys and `SHOW CREATE TABLE` stays clean. `clickhouse/users.d/named_collections.xml` (mounted in `compose.yaml`) gives the app user permission to manage named collections; secrets are hidden from `system.named_collections`.

Raw tables use the S3 engine and read R2 live on every query:

```sql
CREATE TABLE raw.standings_r2 (json String)
ENGINE = S3(r2_nhl, filename = 'nhl/standings/**/*.json', format = 'JSONAsString');
```

`_path` and `_file` virtual columns give each row's R2 key for lineage.

## Running locally

Requirements: Docker, Python 3.12.

```
docker compose up -d
```
```
source data_stack/.venv/bin/activate
```
```
dagster dev -m nhl_ingestion.definitions
```

Then open http://localhost:3000 and materialize the assets.

### Environment variables (`.env`, not committed)

| Variable | Purpose |
|---|---|
| `CH_USER`, `CH_PASSWORD` | ClickHouse login |
| `PG_USER`, `PG_PASSWORD` | Postgres login |
| `R2_ENDPOINT_URL` | `https://<ACCOUNT_ID>.r2.cloudflarestorage.com` (no bucket name) |
| `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | R2 API token, Object Read & Write, scoped to the bucket |
| `R2_BUCKET` | `khb-integrations-staging` |
