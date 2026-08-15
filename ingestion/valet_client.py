"""HTTP client for the Bank of Canada Valet API.

Responsibilities:
  * Build a requests Session with automatic retries and backoff.
  * Fetch observations for one series, optionally bounded by a start date.
  * Parse the raw JSON payload into typed `Observation` objects.

Parsing is kept in a pure function (`parse_observations`) so it can be unit
tested without any network access.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingestion import config

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Observation:
    """One data point of one series.

    `value_raw` is intentionally kept as the original string from the API.
    Type casting is the job of the dbt staging layer, so the raw layer stays
    a faithful copy of the source.
    """

    series_id: str
    obs_date: date
    value_raw: str


def build_session() -> requests.Session:
    """Create a Session that retries transient failures with exponential backoff.

    Retries on HTTP 429 and 5xx. `backoff_factor=1` waits roughly 1s, 2s, 4s...
    between attempts.
    """
    retry = Retry(
        total=config.MAX_RETRIES,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "macro-platform/0.1 (portfolio project)"})
    return session


def parse_observations(series_id: str, payload: dict) -> list[Observation]:
    """Convert a Valet `observations` JSON payload into Observation objects.

    Expected payload shape:
        {"observations": [{"d": "2024-05-01", "<series_id>": {"v": "1.375"}}, ...]}

    Rows without a value for the series (missing key or empty string) are
    skipped, because the raw layer only stores actual observations.
    """
    observations: list[Observation] = []
    for row in payload.get("observations", []):
        cell = row.get(series_id)
        if not cell:
            continue
        value = cell.get("v")
        if value is None or value == "":
            continue
        observations.append(
            Observation(
                series_id=series_id,
                obs_date=date.fromisoformat(row["d"]),
                value_raw=str(value),
            )
        )
    return observations


class ValetClient:
    """Thin wrapper around the Valet REST API."""

    def __init__(self, session: requests.Session | None = None) -> None:
        self._session = session or build_session()

    def fetch_observations(
        self, series_id: str, start_date: date | str | None = None
    ) -> list[Observation]:
        """Fetch observations for one series.

        Args:
            series_id: Valet series name, e.g. "FXUSDCAD".
            start_date: Only return observations on/after this date. If None,
                the API returns the full history.

        Raises:
            requests.HTTPError: for non-2xx responses after retries are exhausted.
        """
        url = f"{config.VALET_BASE_URL}/observations/{series_id}/json"
        params = {}
        if start_date is not None:
            params["start_date"] = str(start_date)

        logger.info("Fetching %s (start_date=%s)", series_id, params.get("start_date"))
        response = self._session.get(url, params=params, timeout=config.REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        observations = parse_observations(series_id, response.json())
        logger.info("Fetched %d observations for %s", len(observations), series_id)
        return observations
