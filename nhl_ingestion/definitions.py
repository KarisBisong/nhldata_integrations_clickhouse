import dagster as dg
from dagster_dbt import DbtCliResource

from nhl_ingestion.assets.dbt_models import nhl_dbt_models, nhl_dbt_project
from nhl_ingestion.assets.play_by_play import nhl_play_by_play_raw
from nhl_ingestion.assets.standings import nhl_standings_raw
from nhl_ingestion.notifications import email_on_run_failure, email_on_run_success

# One job that runs everything in dependency order:
# API -> R2 (standings, play-by-play), then dbt build (staging -> marts).
nhl_daily_job = dg.define_asset_job(
    name="nhl_daily_job",
    selection=dg.AssetSelection.all(),
)

# Every day at 6:00am Toronto time, after the previous night's games.
# Using the named time zone keeps it at 6am through daylight saving changes
# (a fixed UTC hour would drift to 7am in summer).
nhl_daily_schedule = dg.ScheduleDefinition(
    job=nhl_daily_job,
    cron_schedule="0 6 * * *",
    execution_timezone="America/Toronto",
)

defs = dg.Definitions(
    assets=[nhl_standings_raw, nhl_play_by_play_raw, nhl_dbt_models],
    jobs=[nhl_daily_job],
    schedules=[nhl_daily_schedule],
    sensors=[email_on_run_success, email_on_run_failure],
    resources={"dbt": DbtCliResource(project_dir=nhl_dbt_project)},
)