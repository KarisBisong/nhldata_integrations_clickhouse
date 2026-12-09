#!/usr/bin/env bash
# Creates the ClickHouse raw layer that reads Cloudflare R2:
#   - named collection r2_nhl (R2 endpoint + keys, read from .env)
#   - raw.* S3-engine tables, one per API endpoint
# Safe to re-run: every statement is IF NOT EXISTS.
# SQL is piped over stdin so keys never appear in the process list or shell history.
set -euo pipefail

cd "$(dirname "$0")/.."
set -a
source .env
set +a

docker exec -i clickhouse clickhouse-client \
  --user "$CH_USER" --password "$CH_PASSWORD" --multiquery <<SQL
CREATE NAMED COLLECTION IF NOT EXISTS r2_nhl AS
    url = '${R2_ENDPOINT_URL}/${R2_BUCKET}/',
    access_key_id = '${R2_ACCESS_KEY_ID}',
    secret_access_key = '${R2_SECRET_ACCESS_KEY}';

CREATE DATABASE IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.standings_r2 (json String)
ENGINE = S3(r2_nhl, filename = 'nhl/standings/**/*.json', format = 'JSONAsString')
COMMENT 'NHL /v1/standings/now raw JSON files in R2, one row per file';
SQL

echo "ClickHouse raw layer ready."
