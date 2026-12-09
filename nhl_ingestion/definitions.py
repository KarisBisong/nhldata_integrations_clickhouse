import dagster as dg
from dotenv import load_dotenv

from nhl_ingestion.assets.standings import nhl_standings_raw

load_dotenv()

defs = dg.Definitions(assets=[nhl_standings_raw])
