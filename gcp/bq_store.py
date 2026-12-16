"""BigQuery storage for the raw layer (the GCP counterpart of ingestion/db.py).

Writes are idempotent: rows are loaded into a temporary table and then MERGEd into the
target table, so re-running the same load never creates duplicates and a row is only
rewritten when its value actually changed (a source revision).
"""

from __future__ import annotations

import logging
import uuid
from datetime import date

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from ingestion.valet_client import Observation
from ingestion.validation import RejectedObservation

logger = logging.getLogger(__name__)

LOCATION = "US"

# Safety cap: a single query may never bill more than 100 MB (our tables are tiny)
MAX_BYTES_BILLED = 100 * 1024 * 1024

OBS_SCHEMA = [
    bigquery.SchemaField("series_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("obs_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("value_raw", "STRING", mode="REQUIRED"),
]
QUARANTINE_SCHEMA = [*OBS_SCHEMA, bigquery.SchemaField("reason", "STRING", mode="REQUIRED")]


def _run(client: bigquery.Client, sql: str):
    """Run a query with a billing cap and wait for the result."""
    config = bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED)
    return client.query(sql, job_config=config, location=LOCATION).result()


def ensure_tables(client: bigquery.Client, project: str, dataset: str) -> None:
    """Create the dataset and the raw/quarantine tables if they do not exist yet."""
    ref = f"{project}.{dataset}"
    try:
        client.get_dataset(ref)
    except NotFound:
        new_dataset = bigquery.Dataset(ref)
        new_dataset.location = LOCATION
        client.create_dataset(new_dataset)
        logger.info("Created dataset %s", ref)

    _run(
        client,
        f"""
        CREATE TABLE IF NOT EXISTS `{ref}.valet_observations` (
            series_id   STRING    NOT NULL,
            obs_date    DATE      NOT NULL,
            value_raw   STRING    NOT NULL,
            ingested_at TIMESTAMP NOT NULL
        )""",
    )
    _run(
        client,
        f"""
        CREATE TABLE IF NOT EXISTS `{ref}.valet_quarantine` (
            series_id      STRING    NOT NULL,
            obs_date       DATE      NOT NULL,
            value_raw      STRING    NOT NULL,
            reason         STRING    NOT NULL,
            quarantined_at TIMESTAMP NOT NULL
        )""",
    )


def get_latest_dates(client: bigquery.Client, project: str, dataset: str) -> dict[str, date]:
    """Latest stored observation date per series (series without data are absent)."""
    rows = _run(
        client,
        f"""SELECT series_id, MAX(obs_date) AS latest
            FROM `{project}.{dataset}.valet_observations` GROUP BY series_id""",
    )
    return {row.series_id: row.latest for row in rows}


def _load_temp_table(
    client: bigquery.Client,
    project: str,
    dataset: str,
    rows: list[dict],
    schema: list[bigquery.SchemaField],
) -> str:
    """Load rows into a uniquely named temporary table and return its id."""
    table_id = f"{project}.{dataset}.tmp_{uuid.uuid4().hex[:10]}"
    job_config = bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_TRUNCATE")
    client.load_table_from_json(rows, table_id, job_config=job_config, location=LOCATION).result()
    return table_id


def upsert_observations(
    client: bigquery.Client, project: str, dataset: str, observations: list[Observation]
) -> int:
    """MERGE observations into the raw table. Returns the number of rows submitted."""
    if not observations:
        return 0
    rows = [
        {"series_id": o.series_id, "obs_date": o.obs_date.isoformat(), "value_raw": o.value_raw}
        for o in observations
    ]
    tmp = _load_temp_table(client, project, dataset, rows, OBS_SCHEMA)
    try:
        _run(
            client,
            f"""
            MERGE `{project}.{dataset}.valet_observations` AS t
            USING `{tmp}` AS s
            ON t.series_id = s.series_id AND t.obs_date = s.obs_date
            WHEN MATCHED AND t.value_raw != s.value_raw THEN
                UPDATE SET value_raw = s.value_raw, ingested_at = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN
                INSERT (series_id, obs_date, value_raw, ingested_at)
                VALUES (s.series_id, s.obs_date, s.value_raw, CURRENT_TIMESTAMP())""",
        )
    finally:
        client.delete_table(tmp, not_found_ok=True)
    return len(rows)


def quarantine_observations(
    client: bigquery.Client, project: str, dataset: str, rejected: list[RejectedObservation]
) -> int:
    """MERGE rejected rows (with reasons) into the quarantine table."""
    if not rejected:
        return 0
    rows = [
        {
            "series_id": r.observation.series_id,
            "obs_date": r.observation.obs_date.isoformat(),
            "value_raw": r.observation.value_raw,
            "reason": r.reason,
        }
        for r in rejected
    ]
    tmp = _load_temp_table(client, project, dataset, rows, QUARANTINE_SCHEMA)
    try:
        _run(
            client,
            f"""
            MERGE `{project}.{dataset}.valet_quarantine` AS t
            USING `{tmp}` AS s
            ON t.series_id = s.series_id AND t.obs_date = s.obs_date AND t.reason = s.reason
            WHEN NOT MATCHED THEN
                INSERT (series_id, obs_date, value_raw, reason, quarantined_at)
                VALUES (s.series_id, s.obs_date, s.value_raw, s.reason, CURRENT_TIMESTAMP())""",
        )
    finally:
        client.delete_table(tmp, not_found_ok=True)
    return len(rows)
