import requests
import dagster as dg


@dg.asset
def nhl_standings_raw(context: dg.AssetExecutionContext) -> dict:
    url = "https://api-web.nhle.com/v1/standings/now"
    data = requests.get(url, timeout=30).json()
    context.log.info(f"Pulled {len(data['standings'])} teams")
    return data


defs = dg.Definitions(assets=[nhl_standings_raw])