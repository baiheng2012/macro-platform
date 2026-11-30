"""Single entry point that Dagster loads: assets, checks, job, schedule and resources."""

from __future__ import annotations

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)
from dagster_dbt import DbtCliResource

from ingestion import config
from orchestration.assets import raw_data_is_fresh, raw_statcan_observations, raw_valet_observations
from orchestration.dbt_assets import dbt_models, dbt_project
from orchestration.resources import DatabaseResource

# One job that refreshes the whole pipeline: ingestion -> dbt build -> all checks
daily_refresh_job = define_asset_job(
    name="daily_refresh",
    selection=AssetSelection.all() | AssetSelection.all_asset_checks(),
    description="Ingest from Valet, validate, run dbt models and tests, check freshness.",
)

# Weekdays at 08:30 Toronto time. Markets are closed on weekends, so no data arrives then.
daily_refresh_schedule = ScheduleDefinition(
    job=daily_refresh_job,
    cron_schedule="30 8 * * 1-5",
    execution_timezone=config.TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)

defs = Definitions(
    assets=[raw_valet_observations, raw_statcan_observations, dbt_models],
    asset_checks=[raw_data_is_fresh],
    jobs=[daily_refresh_job],
    schedules=[daily_refresh_schedule],
    resources={
        "database": DatabaseResource(database_url=config.DATABASE_URL),
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)
