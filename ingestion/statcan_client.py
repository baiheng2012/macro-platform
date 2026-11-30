"""HTTP client for the Statistics Canada Web Data Service (WDS).

Mirrors valet_client.py: a pure parsing function (unit-testable without network)
plus a thin client class. Both return the same `Observation` objects, so the
validation and loading code is shared with the Valet pipeline.
"""

from __future__ import annotations

import logging
from datetime import date

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingestion import config
from ingestion.valet_client import Observation

logger = logging.getLogger(__name__)


def build_session() -> requests.Session:
    """Session with retries. POST is allowed because this endpoint is read-only."""
    retry = Retry(
        total=config.MAX_RETRIES,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "macro-platform/0.1 (portfolio project)"})
    return session


def parse_vector_response(series_id: str, payload: list[dict]) -> list[Observation]:
    """Convert a getDataFromVectorsAndLatestNPeriods response into Observations.

    Expected shape:
        [{"status": "SUCCESS",
          "object": {"vectorId": 41690973,
                     "vectorDataPoint": [{"refPer": "2024-01-01", "value": "158.3"}, ...]}}]

    Raises:
        RuntimeError: if StatCan reports a non-SUCCESS status for the request.
    Data points without a value are skipped.
    """
    observations: list[Observation] = []
    for item in payload:
        if item.get("status") != "SUCCESS":
            raise RuntimeError(f"StatCan returned status {item.get('status')!r} for {series_id}")
        for point in item["object"].get("vectorDataPoint", []):
            value = point.get("value")
            if value is None or value == "":
                continue
            observations.append(
                Observation(
                    series_id=series_id,
                    obs_date=date.fromisoformat(point["refPer"]),
                    value_raw=str(value),
                )
            )
    return observations


class StatCanClient:
    """Thin wrapper around the StatCan WDS REST API."""

    def __init__(self, session: requests.Session | None = None) -> None:
        self._session = session or build_session()

    def fetch_latest(
        self, series_id: str, vector_id: int, latest_n: int | None = None
    ) -> list[Observation]:
        """Fetch the latest N periods of one vector."""
        n = latest_n or config.STATCAN_LATEST_N_PERIODS
        url = f"{config.STATCAN_BASE_URL}/getDataFromVectorsAndLatestNPeriods"
        logger.info("Fetching %s (vector %s, latest %d periods)", series_id, vector_id, n)
        response = self._session.post(
            url,
            json=[{"vectorId": vector_id, "latestN": n}],
            timeout=config.REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        observations = parse_vector_response(series_id, response.json())
        logger.info("Fetched %d observations for %s", len(observations), series_id)
        return observations
