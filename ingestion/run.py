"""Entry point: ingest all configured series into the raw layer.

Usage:
    python -m ingestion.run

Per series: fetch -> validate (pandera) -> upsert valid rows -> quarantine bad rows.

Incremental logic per series:
  * no data yet      -> start from DEFAULT_START_DATE (full history load)
  * data exists      -> start from (latest stored date - OVERLAP_DAYS)
The overlap window re-fetches recent days so late corrections are captured;
the idempotent upsert makes the overlap harmless.

`ingest_all` holds the reusable logic; both the CLI (`main`) and the Dagster asset call it.
"""

from __future__ import annotations

import logging
import sys
from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import Engine

from ingestion import config
from ingestion.db import (
    get_engine,
    get_latest_obs_date,
    init_db,
    quarantine_observations,
    upsert_observations,
)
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
    """Outcome of a full ingestion run over all series."""

    results: dict[str, LoadResult]  # successful series only
    failed: list[str]  # series ids that raised an exception

    @property
    def total_loaded(self) -> int:
        return sum(r.loaded for r in self.results.values())

    @property
    def total_quarantined(self) -> int:
        return sum(r.quarantined for r in self.results.values())


def load_observations(engine: Engine, observations: list[Observation]) -> LoadResult:
    """Validate a batch, write valid rows to raw and bad rows to quarantine."""
    valid, rejected = validate_observations(observations)
    loaded = upsert_observations(engine, valid)
    quarantined = quarantine_observations(engine, rejected)
    if rejected:
        logger.warning("Quarantined %d rows, first reason: %s", len(rejected), rejected[0].reason)
    return LoadResult(loaded=loaded, quarantined=quarantined)


def ingest_series(engine: Engine, client: ValetClient, series_id: str) -> LoadResult:
    """Incrementally ingest one series and return the load result."""
    latest = get_latest_obs_date(engine, series_id)
    start = (
        config.DEFAULT_START_DATE
        if latest is None
        else latest - timedelta(days=config.OVERLAP_DAYS)
    )
    observations = client.fetch_observations(series_id, start_date=start)
    return load_observations(engine, observations)


def ingest_all(engine: Engine, client: ValetClient) -> IngestionSummary:
    """Ingest every configured series.

    One failing series does not stop the others; failures are collected and
    returned so the caller (CLI or orchestrator) can decide how to react.
    """
    results: dict[str, LoadResult] = {}
    failed: list[str] = []
    for series_id in config.SERIES:
        try:
            results[series_id] = ingest_series(engine, client, series_id)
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


def main() -> int:
    """CLI entry point. Returns a process exit code (0 = all ok)."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    engine = get_engine()
    init_db(engine)
    summary = ingest_all(engine, ValetClient())

    if summary.failed:
        logger.error("Failed series: %s", ", ".join(summary.failed))
        return 1
    logger.info("Ingestion finished successfully")
    return 0


if __name__ == "__main__":
    sys.exit(main())
