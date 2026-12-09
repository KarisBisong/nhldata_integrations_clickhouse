from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

# This file is nhl_ingestion/assets/dbt_models.py, so parents[2] is the repo root.
DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "nhl_dbt"

# Where dbt_project.yml and profiles.yml are.
nhl_dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    profiles_dir=DBT_PROJECT_DIR,
)

# During `dagster dev`, runs `dbt parse` to create nhl_dbt/target/manifest.json.
nhl_dbt_project.prepare_if_dev()


# One Dagster asset per dbt model; running them runs `dbt build`.
@dbt_assets(manifest=nhl_dbt_project.manifest_path)
def nhl_dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()