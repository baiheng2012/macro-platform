"""Database access for the raw layer.

The raw layer stores source data as-is plus technical columns. Writes are
idempotent: running the same load twice never creates duplicate rows.

Two raw tables share one structure (one per data source). Functions take a `table`
argument that is checked against a whitelist, because table names cannot be bound
as SQL parameters and must never come from user input.
"""

from __future__ import annotations

import logging
from datetime import date

from sqlalchemy import Engine, create_engine, text

from ingestion import config
from ingestion.valet_client import Observation
from ingestion.validation import RejectedObservation

logger = logging.getLogger(__name__)

VALET_TABLE = "raw.valet_observations"
STATCAN_TABLE = "raw.statcan_observations"
ALLOWED_TABLES = frozenset({VALET_TABLE, STATCAN_TABLE})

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

CREATE TABLE IF NOT EXISTS raw.statcan_observations (
    series_id    TEXT        NOT NULL,
    obs_date     DATE        NOT NULL,
    value_raw    TEXT        NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (series_id, obs_date)
);

-- Rows that failed validation (shared by all sources; series_id tells them apart).
-- UNIQUE keeps the overlap window from inserting the same bad row on every run.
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
# rewritten when the value actually changed (a source revision), so `ingested_at`
# is not bumped needlessly on identical re-loads. {table} is whitelisted, see _check_table.
UPSERT_TEMPLATE = """
INSERT INTO {table} (series_id, obs_date, value_raw)
VALUES (:series_id, :obs_date, :value_raw)
ON CONFLICT (series_id, obs_date) DO UPDATE
SET value_raw = EXCLUDED.value_raw,
    ingested_at = now()
WHERE {table}.value_raw IS DISTINCT FROM EXCLUDED.value_raw;
"""

QUARANTINE_SQL = """
INSERT INTO raw.valet_quarantine (series_id, obs_date, value_raw, reason)
VALUES (:series_id, :obs_date, :value_raw, :reason)
ON CONFLICT (series_id, obs_date, reason) DO NOTHING;
"""


def _check_table(table: str) -> str:
    """Return the table name if it is whitelisted, otherwise raise ValueError."""
    if table not in ALLOWED_TABLES:
        raise ValueError(f"Unknown raw table: {table!r}")
    return table


def get_engine(database_url: str | None = None) -> Engine:
    """Create a SQLAlchemy engine. `pool_pre_ping` drops dead connections safely."""
    return create_engine(database_url or config.DATABASE_URL, pool_pre_ping=True)


def init_db(engine: Engine) -> None:
    """Create schemas and the raw tables if they do not exist yet."""
    with engine.begin() as conn:
        conn.execute(text(DDL))
    logger.info("Database initialised")


def get_latest_obs_date(engine: Engine, series_id: str, table: str = VALET_TABLE) -> date | None:
    """Return the most recent stored observation date for a series, or None."""
    sql = f"SELECT max(obs_date) FROM {_check_table(table)} WHERE series_id = :sid"
    with engine.connect() as conn:
        return conn.execute(text(sql), {"sid": series_id}).scalar()


def get_latest_dates(engine: Engine, table: str = VALET_TABLE) -> dict[str, date]:
    """Return the latest stored observation date for every series that has data.

    Series without any rows are simply absent from the result.
    """
    sql = f"SELECT series_id, max(obs_date) FROM {_check_table(table)} GROUP BY series_id"
    with engine.connect() as conn:
        return {row[0]: row[1] for row in conn.execute(text(sql))}


def upsert_observations(
    engine: Engine, observations: list[Observation], table: str = VALET_TABLE
) -> int:
    """Insert or update observations. Returns the number of rows submitted.

    Note: the return value is the number of rows sent to the database, not the
    number actually changed (executemany does not report that reliably).
    """
    if not observations:
        return 0
    sql = UPSERT_TEMPLATE.format(table=_check_table(table))
    params = [
        {"series_id": o.series_id, "obs_date": o.obs_date, "value_raw": o.value_raw}
        for o in observations
    ]
    with engine.begin() as conn:  # begin() = one transaction, auto commit/rollback
        conn.execute(text(sql), params)
    return len(params)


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


def count_rows(engine: Engine, series_id: str | None = None, table: str = VALET_TABLE) -> int:
    """Count rows in a raw table, optionally for one series (useful for tests)."""
    sql = f"SELECT count(*) FROM {_check_table(table)}"
    params: dict = {}
    if series_id:
        sql += " WHERE series_id = :sid"
        params["sid"] = series_id
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()
