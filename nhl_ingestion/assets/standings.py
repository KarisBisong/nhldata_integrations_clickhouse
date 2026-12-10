from datetime import datetime, timezone

import dagster as dg
import requests

from nhl_ingestion.r2 import put_json

URL = "https://api-web.nhle.com/v1/standings/now"


# Retry transient failures (API timeouts, 5xx, R2 hiccups) before failing the run:
# up to 3 retries, waiting 30s, 60s, then 120s.
RETRY_POLICY = dg.RetryPolicy(
    max_retries=3,
    delay=30,
    backoff=dg.Backoff.EXPONENTIAL,
)


@dg.asset(group_name="nhl_raw", retry_policy=RETRY_POLICY)
def nhl_standings_raw(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    pulled_at = datetime.now(timezone.utc)

    resp = requests.get(URL, timeout=30)
    resp.raise_for_status()
    data = resp.json()

    standings_date = data["standings"][0]["date"]
    key = f"nhl/standings/dt={standings_date}/standings_{pulled_at:%Y%m%dT%H%M%SZ}.json"
    put_json(key, data, source_url=URL, pulled_at=pulled_at)

    teams = len(data["standings"])
    context.log.info(f"Wrote {teams} teams to {key}")
    return dg.MaterializeResult(
        metadata={
            "r2_key": key,
            "teams": teams,
            "standings_date": standings_date,
        }
    )
