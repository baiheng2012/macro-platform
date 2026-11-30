"""Data freshness evaluation for the raw layer.

The decision logic (`evaluate_freshness`) is a pure function so it can be unit
tested without a database or the current date. The CLI at the bottom wires it to
the real database and exits with code 1 when anything is stale, which makes it
usable from cron, CI or any orchestrator.

Usage:
    python -m ingestion.freshness
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo

from ingestion import config
from ingestion.db import get_engine, get_latest_dates


@dataclass(frozen=True)
class SeriesFreshness:
    """Freshness status of one series."""

    series_id: str
    latest_date: date | None  # None = the series has never been loaded
    lag_days: int | None
    is_stale: bool


def today_local() -> date:
    """Today's date in the configured business timezone (not the server's)."""
    return datetime.now(ZoneInfo(config.TIMEZONE)).date()


def evaluate_freshness(
    latest_dates: dict[str, date],
    series_ids: list[str],
    today: date,
    max_lag_days: int,
) -> list[SeriesFreshness]:
    """Compare each series' latest date with `today`.

    A series is stale when it has no data at all, or when its lag is strictly
    greater than `max_lag_days`. A lag equal to the limit is still fresh.
    """
    report: list[SeriesFreshness] = []
    for series_id in series_ids:
        latest = latest_dates.get(series_id)
        if latest is None:
            report.append(SeriesFreshness(series_id, None, None, True))
            continue
        lag = (today - latest).days
        report.append(SeriesFreshness(series_id, latest, lag, lag > max_lag_days))
    return report


def main() -> int:
    """Print a freshness table. Exit code 1 if any series is stale."""
    report = evaluate_freshness(
        get_latest_dates(get_engine()),
        list(config.SERIES),
        today_local(),
        config.MAX_STALENESS_DAYS,
    )
    print(f"{'series_id':<22}{'latest':<14}{'lag_days':<10}status")
    for r in report:
        status = "STALE" if r.is_stale else "ok"
        print(f"{r.series_id:<22}{r.latest_date!s:<14}{r.lag_days!s:<10}{status}")
    return 1 if any(r.is_stale for r in report) else 0


if __name__ == "__main__":
    sys.exit(main())
