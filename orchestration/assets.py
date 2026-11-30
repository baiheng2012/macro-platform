"""Python-defined assets: the raw ingestion step and its freshness check.

dbt models are defined separately in `dbt_assets.py`.
"""

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    Failure,
    MaterializeResult,
    MetadataValue,
    asset,
    asset_check,
)

from ingestion import config
from ingestion.db import get_latest_dates, init_db
from ingestion.freshness import evaluate_freshness, today_local
from ingestion.run import ingest_all
from ingestion.valet_client import ValetClient
from orchestration.resources import DatabaseResource


# The key ["raw", "valet_observations"] matches the dbt source declared in
# dbt_project/models/sources.yml, so Dagster draws the lineage automatically.
@asset(
    key=["raw", "valet_observations"],
    group_name="ingestion",
    description=(
        "Bank of Canada Valet observations, loaded incrementally and validated with pandera. "
        "Invalid rows are written to raw.valet_quarantine instead of the raw table."
    ),
)
def raw_valet_observations(
    context: AssetExecutionContext, database: DatabaseResource
) -> MaterializeResult:
    """Run the full incremental ingestion and report per-series statistics."""
    engine = database.get_engine()
    init_db(engine)
    summary = ingest_all(engine, ValetClient())

    metadata = {
        "rows_loaded": summary.total_loaded,
        "rows_quarantined": summary.total_quarantined,
        "per_series": MetadataValue.json(
            {
                series_id: {"loaded": r.loaded, "quarantined": r.quarantined}
                for series_id, r in summary.results.items()
            }
        ),
    }

    if summary.total_quarantined:
        context.log.warning("%d rows were quarantined", summary.total_quarantined)

    # Fail fast: if any series failed, downstream dbt models must not run on partial data.
    if summary.failed:
        raise Failure(
            description=f"Ingestion failed for series: {', '.join(summary.failed)}",
            metadata=metadata,
        )
    return MaterializeResult(metadata=metadata)


@asset_check(
    asset=raw_valet_observations,
    description=f"Every series must have an observation within {config.MAX_STALENESS_DAYS} days.",
)
def raw_data_is_fresh(database: DatabaseResource) -> AssetCheckResult:
    """Fail when any series has not received new data recently."""
    report = evaluate_freshness(
        get_latest_dates(database.get_engine()),
        list(config.SERIES),
        today_local(),
        config.MAX_STALENESS_DAYS,
    )
    stale = [r.series_id for r in report if r.is_stale]
    return AssetCheckResult(
        passed=not stale,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "stale_series": MetadataValue.json(stale),
            "lag_days_by_series": MetadataValue.json({r.series_id: r.lag_days for r in report}),
            "max_allowed_lag_days": config.MAX_STALENESS_DAYS,
        },
    )
