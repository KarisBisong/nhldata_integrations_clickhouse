from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import dagster as dg
import requests

from nhl_ingestion.assets.standings import RETRY_POLICY
from nhl_ingestion.r2 import put_json

BASE_URL = "https://api-web.nhle.com/v1"
# Game states the NHL API uses once a game is over.
FINAL_STATES = {"OFF", "FINAL"}


class PlayByPlayConfig(dg.Config):
    # Date of the games to pull (YYYY-MM-DD). Empty means yesterday in Toronto,
    # which is what the daily schedule wants. Set it to backfill a past date.
    game_date: str = ""


@dg.asset(group_name="nhl_raw", retry_policy=RETRY_POLICY)
def nhl_play_by_play_raw(
    context: dg.AssetExecutionContext, config: PlayByPlayConfig
) -> dg.MaterializeResult:
    """Every event of each finished game, landed unchanged in R2.

    A finished game's play-by-play only changes when the NHL corrects it
    (e.g. a scoring change), so files are named by game ID and a re-pull
    overwrites the old file. Downstream pipelines (nhl_rag_pipeline) detect
    changes through the object's ETag.
    """
    game_date = config.game_date or (
        datetime.now(ZoneInfo("America/Toronto")).date() - timedelta(days=1)
    ).isoformat()

    score_url = f"{BASE_URL}/score/{game_date}"
    resp = requests.get(score_url, timeout=30)
    resp.raise_for_status()
    games = resp.json().get("games", [])
    finished = [g for g in games if g.get("gameState") in FINAL_STATES]

    keys = []
    for game in finished:
        url = f"{BASE_URL}/gamecenter/{game['id']}/play-by-play"
        pulled_at = datetime.now(timezone.utc)
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        key = f"nhl/play_by_play/season={game['season']}/{game['id']}.json"
        put_json(key, r.json(), source_url=url, pulled_at=pulled_at)
        keys.append(key)

    context.log.info(f"{game_date}: wrote {len(keys)} games, skipped {len(games) - len(finished)} unfinished")
    return dg.MaterializeResult(
        metadata={
            "game_date": game_date,
            "games_written": len(keys),
            "games_not_final": len(games) - len(finished),
            "r2_keys": dg.MetadataValue.json(keys),
        }
    )
