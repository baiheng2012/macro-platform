"""Ingestion pipeline for GCP: Valet API -> pandera validation -> BigQuery.

Reuses ingestion.valet_client and ingestion.validation unchanged; only the storage layer
differs from the local Postgres version.

Run locally (from the gcp/ folder, so that `ingestion` is importable):
    PYTHONPATH=.. GCP_PROJECT=macro-platform-demo uv run python pipeline.py
"""

from __future__ import annotations

import logging
import os
from datetime import timedelta

import bq_store
from google.cloud import bigquery

from ingestion import config
from ingestion.valet_client import ValetClient
from ingestion.validation import validate_observations

logger = logging.getLogger("pipeline")


def run_ingestion() -> dict:
    """Incrementally ingest every configured series. Failures are isolated per series.

    Returns {"results": {series_id: {"loaded": n, "quarantined": n}}, "failed": [series_id]}.
    """
    project = os.environ["GCP_PROJECT"]
    dataset = os.getenv("BQ_DATASET", "macro_raw")

    client = bigquery.Client(project=project)
    bq_store.ensure_tables(client, project, dataset)
    latest = bq_store.get_latest_dates(client, project, dataset)
    valet = ValetClient()

    results: dict[str, dict[str, int]] = {}
    failed: list[str] = []
    for series_id in config.SERIES:
        try:
            last = latest.get(series_id)
            start = (
                config.DEFAULT_START_DATE
                if last is None
                else last - timedelta(days=config.OVERLAP_DAYS)
            )
            observations = valet.fetch_observations(series_id, start_date=start)
            valid, rejected = validate_observations(observations)
            results[series_id] = {
                "loaded": bq_store.upsert_observations(client, project, dataset, valid),
                "quarantined": bq_store.quarantine_observations(client, project, dataset, rejected),
            }
            logger.info("Series %s: %s", series_id, results[series_id])
        except Exception:
            logger.exception("Series %s failed", series_id)
            failed.append(series_id)
    return {"results": results, "failed": failed}


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s"
    )
    print(run_ingestion())
