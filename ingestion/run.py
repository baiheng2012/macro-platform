"""Entry point: ingest all configured series into the raw layer.

Usage:
    python -m ingestion.run

Incremental logic per series:
  * no data yet      -> start from DEFAULT_START_DATE (full history load)
  * data exists      -> start from (latest stored date - OVERLAP_DAYS)
The overlap window re-fetches recent days so late corrections are captured;
the idempotent upsert makes the overlap harmless.
"""

from __future__ import annotations

import logging
import sys
from datetime import timedelta

from ingestion import config
from ingestion.db import get_engine, get_latest_obs_date, init_db, upsert_observations
from ingestion.valet_client import ValetClient

logger = logging.getLogger("ingestion.run")


def main() -> int:
    """Run ingestion for every series. Returns a process exit code (0 = all ok)."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    engine = get_engine()
    init_db(engine)
    client = ValetClient()

    failed: list[str] = []
    for series_id in config.SERIES:
        try:
            latest = get_latest_obs_date(engine, series_id)
            start = (
                config.DEFAULT_START_DATE
                if latest is None
                else latest - timedelta(days=config.OVERLAP_DAYS)
            )
            observations = client.fetch_observations(series_id, start_date=start)
            rows = upsert_observations(engine, observations)
            logger.info("Series %s: upserted %d rows", series_id, rows)
        except Exception:
            # One bad series should not stop the others; report at the end.
            logger.exception("Series %s failed", series_id)
            failed.append(series_id)

    if failed:
        logger.error("Failed series: %s", ", ".join(failed))
        return 1
    logger.info("Ingestion finished successfully")
    return 0


if __name__ == "__main__":
    sys.exit(main())
