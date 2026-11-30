"""Entry point: ingest all configured series into the raw layer.

Usage:
    python -m ingestion.run

Per series: fetch -> validate (pandera) -> upsert valid rows -> quarantine bad rows.

Valet (daily, incremental):
  * no data yet      -> start from DEFAULT_START_DATE (full history load)
  * data exists      -> start from (latest stored date - OVERLAP_DAYS)
StatCan (monthly, small): the latest N months are re-fetched on every run.
In both cases the idempotent upsert makes re-fetching harmless.

`ingest_valet` / `ingest_statcan` hold the reusable logic; the CLI (`main`) and the
Dagster assets call them.
"""

from __future__ import annotations

import logging
import sys
from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import Engine

from ingestion import config
from ingestion.db import (
    STATCAN_TABLE,
    VALET_TABLE,
    get_engine,
    get_latest_obs_date,
    init_db,
    quarantine_observations,
    upsert_observations,
)
from ingestion.statcan_client import StatCanClient
from ingestion.valet_client import Observation, ValetClient
from ingestion.validation import validate_observations

logger = logging.getLogger("ingestion.run")


@dataclass(frozen=True)
class LoadResult:
    """Outcome of loading one batch."""

    loaded: int
    quarantined: int


@dataclass(frozen=True)
class IngestionSummary:
    """Outcome of a full ingestion run over all series of one source."""

    results: dict[str, LoadResult]  # successful series only
    failed: list[str]  # series ids that raised an exception

    @property
    def total_loaded(self) -> int:
        return sum(r.loaded for r in self.results.values())

    @property
    def total_quarantined(self) -> int:
        return sum(r.quarantined for r in self.results.values())


def load_observations(
    engine: Engine, observations: list[Observation], table: str = VALET_TABLE
) -> LoadResult:
    """Validate a batch, write valid rows to `table` and bad rows to quarantine."""
    valid, rejected = validate_observations(observations)
    loaded = upsert_observations(engine, valid, table=table)
    quarantined = quarantine_observations(engine, rejected)
    if rejected:
        logger.warning("Quarantined %d rows, first reason: %s", len(rejected), rejected[0].reason)
    return LoadResult(loaded=loaded, quarantined=quarantined)


def ingest_series(engine: Engine, client: ValetClient, series_id: str) -> LoadResult:
    """Incrementally ingest one Valet series and return the load result."""
    latest = get_latest_obs_date(engine, series_id, table=VALET_TABLE)
    start = (
        config.DEFAULT_START_DATE
        if latest is None
        else latest - timedelta(days=config.OVERLAP_DAYS)
    )
    observations = client.fetch_observations(series_id, start_date=start)
    return load_observations(engine, observations, table=VALET_TABLE)


def _run_each(series_ids: list[str], job) -> IngestionSummary:
    """Run `job(series_id) -> LoadResult` for every series, isolating failures.

    One failing series does not stop the others; failures are collected and
    returned so the caller (CLI or orchestrator) can decide how to react.
    """
    results: dict[str, LoadResult] = {}
    failed: list[str] = []
    for series_id in series_ids:
        try:
            results[series_id] = job(series_id)
            logger.info(
                "Series %s: loaded %d rows, quarantined %d",
                series_id,
                results[series_id].loaded,
                results[series_id].quarantined,
            )
        except Exception:
            logger.exception("Series %s failed", series_id)
            failed.append(series_id)
    return IngestionSummary(results=results, failed=failed)


def ingest_valet(engine: Engine, client: ValetClient) -> IngestionSummary:
    """Ingest every configured Bank of Canada Valet series."""
    return _run_each(list(config.SERIES), lambda sid: ingest_series(engine, client, sid))


def ingest_statcan(engine: Engine, client: StatCanClient) -> IngestionSummary:
    """Ingest every configured StatCan series (latest N periods each)."""

    def job(series_id: str) -> LoadResult:
        observations = client.fetch_latest(series_id, config.STATCAN_SERIES[series_id])
        return load_observations(engine, observations, table=STATCAN_TABLE)

    return _run_each(list(config.STATCAN_SERIES), job)


def main() -> int:
    """CLI entry point. Returns a process exit code (0 = all ok)."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    engine = get_engine()
    init_db(engine)
    summaries = [
        ingest_valet(engine, ValetClient()),
        ingest_statcan(engine, StatCanClient()),
    ]

    failed = [sid for s in summaries for sid in s.failed]
    if failed:
        logger.error("Failed series: %s", ", ".join(failed))
        return 1
    logger.info("Ingestion finished successfully")
    return 0


if __name__ == "__main__":
    sys.exit(main())
