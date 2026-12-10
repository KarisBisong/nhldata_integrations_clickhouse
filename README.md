# NHL Data Platform

An end-to-end **ELT pipeline** that extracts data from the public NHL API, lands it unchanged in an object-storage **data lake** (Cloudflare R2), and models it into tested, analytics-ready tables in a **ClickHouse** warehouse with **dbt**. **Dagster** handles orchestration.

Everything runs locally on open-source tools (Dagster OSS, ClickHouse, dbt Core) plus R2's free tier.

```mermaid
flowchart LR
    API["NHL API<br/>api-web.nhle.com"] -->|"Dagster asset<br/>(Python)"| R2[("Cloudflare R2<br/>raw JSON lake")]
    R2 -->|"S3 table engine<br/>(reads in place)"| RAW["ClickHouse<br/>raw.*"]
    RAW -->|"dbt view"| STG["staging.*<br/>typed, one row per entity"]
    STG -->|"dbt table"| MART["marts.*<br/>deduplicated, analytics-ready"]
```

## What this project demonstrates

- **Lakehouse-style ELT:** raw data is stored once in object storage and queried in place by the warehouse. No separate load step and no duplicated raw copy.
- **Immutable, replayable raw layer:** every API response is kept exactly as returned, so any model can be rebuilt from history without calling the API again.
- **Layered dbt modeling:** `raw → staging → marts`, with materializations chosen per layer (S3 engine → view → MergeTree table).
- **Data quality as code:** 14 data tests (generic and custom) check nulls, accepted values, grain uniqueness and completeness (32 teams per day) on every build.
- **Secure credential handling:** no secrets in code, table definitions or git. They live in `.env` and a ClickHouse named collection.
- **Reproducible environment:** Docker Compose for infrastructure and an idempotent setup script for the warehouse's raw layer.

## Tech stack

| Layer | Tool | Why |
|---|---|---|
| Orchestration and extraction | **Dagster** (open source) | Asset-based orchestration, lineage graph, run metadata in the UI |
| Data lake | **Cloudflare R2** (S3-compatible) | Cheap, durable raw storage, no egress fees, standard S3 API via `boto3` |
| Warehouse | **ClickHouse** (Docker) | Fast columnar engine that can query S3/R2 files directly |
| Transformation | **dbt Core** + `dbt-clickhouse` | SQL-based models, dependency graph, tests and docs in version control |
| Language | Python 3.12, SQL | |

## How data flows

1. **Extract and land (Dagster).** The `nhl_standings_raw` asset calls `/v1/standings/now`, then writes the response to R2 unchanged, with metadata recording the source URL and pull time. Each run is visible in the Dagster UI with its R2 key and row counts.
2. **Expose (ClickHouse).** `raw.standings_r2` is an **S3-engine table**. It stores nothing; each query reads the matching JSON files from R2 directly. New files are visible immediately.
3. **Stage (dbt, view).** `stg_standings` splits each file's 32-team array into one row per team, extracts typed columns from the JSON and renames them to snake_case. It also records lineage (`source_file`, `pulled_at`).
4. **Model (dbt, table).** `fct_standings_daily` keeps only the latest pull per team per day and adds derived metrics (records, per-game rates, 82-game points pace). It's stored as a ClickHouse **MergeTree** table, so analytics queries never touch R2.

dbt doesn't move data itself: it compiles SQL and sends it to ClickHouse, which does all the reading, computing and storing.

### Orchestration and alerting

- **One job, one graph.** `dagster-dbt` loads the dbt project as Dagster assets, so `nhl_daily_job` runs the API pull and then `dbt build` in dependency order. The dbt tests show up as Dagster asset checks.
- **Daily schedule** at 6:00am Toronto time (`America/Toronto`, so it stays at 6am across daylight saving), after the previous night's games.
- **Retries:** the API pull retries up to 3 times with exponential backoff (30s, 60s, 120s) before the run fails.
- **Email alerts** after every run, sent by Dagster run-status sensors over SMTP:

| Subject | Sent when |
|---|---|
| `stg-nhl-ingestion-clickhouse-success` | The run succeeded and every check passed |
| `stg-nhl-ingestion-clickhouse-warning` | The run succeeded but one or more checks warned |
| `stg-nhl-ingestion-clickhouse-failure` | The run failed (the email includes the root-cause error) |

Each email lists the run's duration, the assets it materialized, the check results and a link to the run in the Dagster UI.

## Data model

| Layer | Object | Materialization | Grain | Reads R2? |
|---|---|---|---|---|
| Raw | `raw.standings_r2` | S3 engine | one row per JSON file | Yes, on every query |
| Staging | `staging.stg_standings` | view | one row per team per pull | Yes, through raw |
| Mart | `marts.fct_standings_daily` | table (MergeTree, ordered by `standings_date, team_abbrev`) | one row per team per standings date | **No**, only during `dbt run` |

**Sample output from `marts.fct_standings_daily`:**

| standings_date | team_abbrev | record | points | last_10_record | streak | points_pace_82 |
|---|---|---|---|---|---|---|
| 2026-12-04 | MIN | 20-5-6 | 46 | 6-2-2 | W2 | 122 |
| 2026-12-04 | CAR | 21-4-3 | 45 | 8-1-1 | L1 | 132 |
| 2026-12-04 | EDM | 20-7-4 | 44 | 5-4-1 | W3 | 116 |

### Data tests

| Model | Tests |
|---|---|
| `stg_standings` | `not_null` on keys and lineage columns; `accepted_values` on conference; **custom:** one row per team per pull |
| `fct_standings_daily` | `not_null` on keys; `accepted_values` on conference and division; **custom:** one row per team per date (checks the deduplication); **custom:** exactly 32 teams per date (checks completeness) |

## Key design decisions

| Decision | Reasoning |
|---|---|
| **Store raw responses unchanged** | The raw layer is the source of truth. Parsing bugs are fixed in SQL and rebuilt from history; the API is never called again for past data. |
| **Query R2 in place instead of loading it** | ClickHouse's S3 engine removes a load step and avoids a second raw copy. Only the curated marts are stored in the warehouse. |
| **Parse JSON in dbt, not Python** | Keeps extraction simple and puts all business logic in version-controlled, tested SQL. |
| **View for staging, table for marts** | Staging is always current and costs nothing to rebuild. Marts are stored for fast analytics and protect R2 from repeated reads. |
| **Deduplicate in the mart** | Standings can be pulled many times a day. Staging keeps every pull for auditing; the mart keeps the latest per day (ClickHouse `LIMIT 1 BY`). |
| **Partitioning in the object keys** | `dt=` and `season=` folders make R2 easy to browse, and ClickHouse can read them as columns and skip unneeded files. |
| **Credentials in a ClickHouse named collection** | Table DDL never contains keys, and `SHOW CREATE TABLE` and query logs show `[HIDDEN]`. |
| **One repo, separate pipelines** | Ingestion (`nhl_ingestion/`) and transformation (`nhl_dbt/`) run independently but change together when the raw format changes. |

## R2 layout

Every API call is saved as one `.json` file, exactly as the API returned it.

```
<source>/<endpoint>/<partition key=value>/.../<file>.json
```

1. **Lowercase snake_case** everywhere (`club_stats`, not `clubStats`).
2. **The endpoint folder is the Dagster asset name without `_raw`** (`nhl_standings_raw` → `nhl/standings/`).
3. **Partitions use Hive-style `key=value` folders** (`dt=2026-12-04`, `season=20262027`).
4. **Dates are `YYYY-MM-DD`; timestamps are UTC `YYYYMMDDTHHMMSSZ`** (sortable, no colons).
5. **Snapshots get a timestamp in the filename**, so every pull is kept. **Data that never changes is named by its ID**, so re-pulling overwrites it instead of creating duplicates.

| Endpoint | R2 key | Status |
|---|---|---|
| `/v1/standings/now` | `nhl/standings/dt=2026-12-04/standings_20261204T153000Z.json` | ✅ Live |
| `/v1/club-stats/{team}/{season}/{game_type}` | `nhl/club_stats/season=20262027/game_type=2/dt=2026-12-04/TOR_20261204T153000Z.json` | Planned |
| `/v1/schedule/{date}` | `nhl/schedule/dt=2026-12-04/schedule_20261204T153000Z.json` | Planned |
| `/v1/gamecenter/{game_id}/play-by-play` | `nhl/play_by_play/season=20262027/2026020412.json` | ✅ Live (read by [nhl_rag_pipeline](../nhl_rag_pipeline)) |
| `/v1/gamecenter/{game_id}/boxscore` | `nhl/boxscores/season=20262027/2026020412.json` | Planned |

Each object also carries `Content-Type: application/json` and custom metadata: `source_url` (the API URL called) and `pulled_at` (UTC request time).

## Project structure

```
.
├── compose.yaml                     # ClickHouse + Postgres containers
├── requirements.txt                 # pinned Python dependencies
├── .env.example                     # required environment variables (copy to .env)
├── clickhouse/
│   └── users.d/named_collections.xml  # lets the app user manage named collections
├── scripts/
│   └── setup_clickhouse_raw.sh      # creates the R2 named collection and raw.* tables (idempotent)
├── nhl_ingestion/                   # Pipeline 1: Dagster, NHL API → R2
│   ├── definitions.py               # Dagster entry point: assets, job, schedule, sensors
│   ├── r2.py                        # shared R2 upload helper
│   ├── notifications.py             # email alerts (success / warning / failure)
│   └── assets/
│       ├── standings.py             # nhl_standings_raw asset
│       ├── play_by_play.py          # nhl_play_by_play_raw asset (finished games, yesterday by default)
│       └── dbt_models.py            # dbt models loaded as Dagster assets
└── nhl_dbt/                         # Pipeline 2: dbt, raw → staging → marts
    ├── dbt_project.yml
    ├── profiles.yml                 # reads credentials from environment variables
    ├── macros/generate_schema_name.sql
    ├── models/
    │   ├── staging/                 # _sources.yml, stg_standings.sql, tests
    │   └── marts/                   # fct_standings_daily.sql, tests
    └── tests/                       # custom SQL data tests
```

## Running it locally

**Requirements:** Docker, Python 3.12, and a Cloudflare R2 bucket with an API token (Object Read & Write).

**1. Configure.** Copy `.env.example` to `.env` and fill in your values.

**2. Start the warehouse.**
```
docker compose up -d
```

**3. Install Python dependencies.**
```
python3.12 -m venv data_stack/.venv
```
```
source data_stack/.venv/bin/activate
```
```
pip install -r requirements.txt
```

**4. Extract:** run Dagster, open http://localhost:3000 and materialize `nhl_standings_raw`.
```
dagster dev -m nhl_ingestion.definitions
```

**5. Create the raw layer in ClickHouse** (once; safe to re-run).
```
./scripts/setup_clickhouse_raw.sh
```

**6. Transform and test.**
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

**7. Query.** In any ClickHouse client (DBeaver, `clickhouse-client`), on `localhost:8123`:
```sql
select standings_date, team_abbrev, record, points, last_10_record, streak
from marts.fct_standings_daily
order by standings_date desc, points desc;
```

### Environment variables

| Variable | Purpose |
|---|---|
| `CH_USER`, `CH_PASSWORD` | ClickHouse login (used by Docker, dbt and the setup script) |
| `PG_USER`, `PG_PASSWORD` | Postgres login (reserved for Dagster run storage) |
| `R2_ENDPOINT_URL` | `https://<ACCOUNT_ID>.r2.cloudflarestorage.com` (without the bucket name) |
| `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | R2 API token, scoped to the bucket |
| `R2_BUCKET` | R2 bucket name |
| `SMTP_HOST`, `SMTP_PORT` | Mail server for alerts (e.g. `smtp.mail.me.com`, `587` for iCloud) |
| `SMTP_USER`, `SMTP_PASSWORD` | Mail account and app-specific password |
| `ALERT_EMAIL_TO` | Where alert emails are sent |

## Roadmap

- [x] Standings: API → R2 → ClickHouse → staging → mart, with tests
- [ ] More endpoints: club stats (32 calls per run, team list derived from standings), schedule, box scores
- [x] Dagster schedule for daily runs
- [x] dbt in Dagster via `dagster-dbt`, so models appear downstream of the ingestion assets in one lineage graph
- [x] Email alerts for success, warning and failure
- [ ] Persistent Dagster instance (`DAGSTER_HOME` with Postgres run storage)
- [x] Incremental mart model (`fct_standings_daily` only processes new R2 files)
- [ ] `dim_teams` and player-level marts
- [ ] CI: `dbt build` on pull requests
