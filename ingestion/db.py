"""Database access for the raw layer.

The raw layer stores source data as-is plus technical columns. Writes are
idempotent: running the same load twice never creates duplicate rows.
"""

from __future__ import annotations

import logging
from datetime import date

from sqlalchemy import Engine, create_engine, text

from ingestion import config
from ingestion.valet_client import Observation
from ingestion.validation import RejectedObservation

logger = logging.getLogger(__name__)

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

CREATE TABLE IF NOT EXISTS raw.valet_observations (
    series_id    TEXT        NOT NULL,
    obs_date     DATE        NOT NULL,
    value_raw    TEXT        NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (series_id, obs_date)
);

-- Rows that failed validation. UNIQUE keeps the overlap window from inserting
-- the same bad row again on every run.
CREATE TABLE IF NOT EXISTS raw.valet_quarantine (
    id             BIGSERIAL   PRIMARY KEY,
    series_id      TEXT        NOT NULL,
    obs_date       DATE        NOT NULL,
    value_raw      TEXT        NOT NULL,
    reason         TEXT        NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (series_id, obs_date, reason)
);
"""

# ON CONFLICT makes the insert idempotent. The WHERE clause means a row is only
# rewritten when the value actually changed (i.e. a source revision), so
# `ingested_at` is not bumped needlessly on identical re-loads.
UPSERT_SQL = """
INSERT INTO raw.valet_observations (series_id, obs_date, value_raw)
VALUES (:series_id, :obs_date, :value_raw)
ON CONFLICT (series_id, obs_date) DO UPDATE
SET value_raw = EXCLUDED.value_raw,
    ingested_at = now()
WHERE raw.valet_observations.value_raw IS DISTINCT FROM EXCLUDED.value_raw;
"""


def get_engine(database_url: str | None = None) -> Engine:
    """Create a SQLAlchemy engine. `pool_pre_ping` drops dead connections safely."""
    return create_engine(database_url or config.DATABASE_URL, pool_pre_ping=True)


def init_db(engine: Engine) -> None:
    """Create schemas and the raw table if they do not exist yet."""
    with engine.begin() as conn:
        conn.execute(text(DDL))
    logger.info("Database initialised")


def get_latest_obs_date(engine: Engine, series_id: str) -> date | None:
    """Return the most recent stored observation date for a series, or None."""
    with engine.connect() as conn:
        result = conn.execute(
            text("SELECT max(obs_date) FROM raw.valet_observations WHERE series_id = :sid"),
            {"sid": series_id},
        )
        return result.scalar()


def upsert_observations(engine: Engine, observations: list[Observation]) -> int:
    """Insert or update observations. Returns the number of rows submitted.

    Note: the return value is the number of rows sent to the database, not the
    number actually changed (executemany does not report that reliably).
    """
    if not observations:
        return 0
    params = [
        {"series_id": o.series_id, "obs_date": o.obs_date, "value_raw": o.value_raw}
        for o in observations
    ]
    with engine.begin() as conn:  # begin() = one transaction, auto commit/rollback
        conn.execute(text(UPSERT_SQL), params)
    return len(params)


def count_rows(engine: Engine, series_id: str | None = None) -> int:
    """Count rows in the raw table, optionally for one series (useful for tests)."""
    sql = "SELECT count(*) FROM raw.valet_observations"
    params: dict = {}
    if series_id:
        sql += " WHERE series_id = :sid"
        params["sid"] = series_id
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


QUARANTINE_SQL = """
INSERT INTO raw.valet_quarantine (series_id, obs_date, value_raw, reason)
VALUES (:series_id, :obs_date, :value_raw, :reason)
ON CONFLICT (series_id, obs_date, reason) DO NOTHING;
"""


def quarantine_observations(engine: Engine, rejected: list[RejectedObservation]) -> int:
    """Store rejected observations with the reason. Returns rows submitted."""
    if not rejected:
        return 0
    params = [
        {
            "series_id": r.observation.series_id,
            "obs_date": r.observation.obs_date,
            "value_raw": r.observation.value_raw,
            "reason": r.reason,
        }
        for r in rejected
    ]
    with engine.begin() as conn:
        conn.execute(text(QUARANTINE_SQL), params)
    return len(params)


def get_latest_dates(engine: Engine) -> dict[str, date]:
    """Return the latest stored observation date for every series that has data.

    Series without any rows are simply absent from the result.
    """
    sql = "SELECT series_id, max(obs_date) FROM raw.valet_observations GROUP BY series_id"
    with engine.connect() as conn:
        return {row[0]: row[1] for row in conn.execute(text(sql))}
