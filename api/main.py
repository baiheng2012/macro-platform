"""FastAPI application: read-only access to the marts layer.

Run locally:
    uv run uvicorn api.main:app --reload
Interactive docs: http://localhost:8000/docs
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query
from sqlalchemy import Engine, text

from api.schemas import (
    DailyRate,
    HealthOut,
    MonthlyMacro,
    SeriesFreshnessOut,
    SeriesInfo,
    SpreadPoint,
)
from ingestion import config
from ingestion.db import get_engine, get_latest_dates
from ingestion.freshness import evaluate_freshness, today_local

app = FastAPI(
    title="Macro Platform API",
    description="Read-only API over Bank of Canada rates, FX and yield-curve metrics.",
    version="0.1.0",
)

# Columns exposed by /rates (explicit whitelist: user input never goes into SQL text)
RATE_COLUMNS = [
    "rate_date",
    "policy_rate_pct",
    "corra_pct",
    "usdcad",
    "yield_2y_pct",
    "yield_5y_pct",
    "yield_10y_pct",
    "yield_long_pct",
    "spread_2s10s_bps",
    "is_curve_inverted",
]

_engine: Engine | None = None


def get_db_engine() -> Iterator[Engine]:
    """FastAPI dependency: one shared engine (it manages its own connection pool).

    Tests override this dependency to point at a different database.
    """
    global _engine
    if _engine is None:
        _engine = get_engine()
    yield _engine


EngineDep = Annotated[Engine, Depends(get_db_engine)]


def _check_date_range(start: date | None, end: date | None) -> None:
    """Reject requests where start is after end."""
    if start and end and start > end:
        raise HTTPException(status_code=422, detail="start must be on or before end")


@app.get("/health", response_model=HealthOut, tags=["system"])
def health(engine: EngineDep) -> HealthOut:
    """Liveness plus a database connectivity check."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        raise HTTPException(status_code=503, detail="database unreachable") from exc
    return HealthOut(status="ok", database="ok")


@app.get("/series", response_model=list[SeriesInfo], tags=["series"])
def list_series(engine: EngineDep) -> list[SeriesInfo]:
    """List all series with metadata and load coverage."""
    sql = "SELECT * FROM marts.dim_series ORDER BY series_id"
    with engine.connect() as conn:
        rows = conn.execute(text(sql)).mappings().all()
    return [SeriesInfo(**row) for row in rows]


@app.get("/rates", response_model=list[DailyRate], tags=["rates"])
def get_rates(
    engine: EngineDep,
    start: Annotated[date | None, Query(description="Inclusive start date")] = None,
    end: Annotated[date | None, Query(description="Inclusive end date")] = None,
    limit: Annotated[int, Query(ge=1, le=5000, description="Page size")] = 500,
    offset: Annotated[int, Query(ge=0, description="Rows to skip")] = 0,
) -> list[DailyRate]:
    """Daily wide table, newest first, with optional date range and pagination."""
    _check_date_range(start, end)
    sql = f"""
        SELECT {", ".join(RATE_COLUMNS)}
        FROM marts.fct_daily_rates
        WHERE (CAST(:start AS date) IS NULL OR rate_date >= :start)
          AND (CAST(:end AS date) IS NULL OR rate_date <= :end)
        ORDER BY rate_date DESC
        LIMIT :limit OFFSET :offset
    """  # noqa: S608 - only whitelisted column names are interpolated
    params = {"start": start, "end": end, "limit": limit, "offset": offset}
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()
    return [DailyRate(**row) for row in rows]


@app.get("/rates/latest", response_model=DailyRate, tags=["rates"])
def get_latest_rates(engine: EngineDep) -> DailyRate:
    """The most recent row of the daily wide table."""
    sql = (
        f"SELECT {', '.join(RATE_COLUMNS)} "
        "FROM marts.fct_daily_rates ORDER BY rate_date DESC LIMIT 1"
    )

    with engine.connect() as conn:
        row = conn.execute(text(sql)).mappings().first()
    if row is None:
        raise HTTPException(status_code=404, detail="no data available")
    return DailyRate(**row)


@app.get("/spread/2s10s", response_model=list[SpreadPoint], tags=["rates"])
def get_spread(
    engine: EngineDep,
    start: Annotated[date | None, Query()] = None,
    end: Annotated[date | None, Query()] = None,
    inverted_only: Annotated[bool, Query(description="Only dates with an inverted curve")] = False,
) -> list[SpreadPoint]:
    """2s10s spread in basis points, oldest first. Rows without a spread are skipped."""
    _check_date_range(start, end)
    sql = """
        SELECT rate_date, spread_2s10s_bps, is_curve_inverted
        FROM marts.fct_daily_rates
        WHERE spread_2s10s_bps IS NOT NULL
          AND (CAST(:start AS date) IS NULL OR rate_date >= :start)
          AND (CAST(:end AS date) IS NULL OR rate_date <= :end)
          AND (NOT :inverted_only OR is_curve_inverted)
        ORDER BY rate_date
    """
    params = {"start": start, "end": end, "inverted_only": inverted_only}
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()
    return [SpreadPoint(**row) for row in rows]


MACRO_COLUMNS = [
    "month_start",
    "policy_rate_pct",
    "yield_2y_pct",
    "yield_10y_pct",
    "spread_2s10s_bps",
    "usdcad",
    "cpi_index",
    "cpi_yoy_pct",
    "real_policy_rate_pct",
]


@app.get("/macro/monthly", response_model=list[MonthlyMacro], tags=["rates"])
def get_monthly_macro(
    engine: EngineDep,
    start: Annotated[date | None, Query(description="Inclusive start date")] = None,
    end: Annotated[date | None, Query(description="Inclusive end date")] = None,
) -> list[MonthlyMacro]:
    """Monthly rates and inflation, oldest first, with an optional date range."""
    _check_date_range(start, end)
    sql = f"""
        SELECT {", ".join(MACRO_COLUMNS)}
        FROM marts.fct_monthly_macro
        WHERE (CAST(:start AS date) IS NULL OR month_start >= :start)
          AND (CAST(:end AS date) IS NULL OR month_start <= :end)
        ORDER BY month_start
    """
    with engine.connect() as conn:
        rows = conn.execute(text(sql), {"start": start, "end": end}).mappings().all()
    return [MonthlyMacro(**row) for row in rows]


@app.get("/freshness", response_model=list[SeriesFreshnessOut], tags=["system"])
def get_freshness(engine: EngineDep) -> list[SeriesFreshnessOut]:
    """Freshness of every series, using the same logic as the Dagster check."""
    report = evaluate_freshness(
        get_latest_dates(engine),
        list(config.SERIES),
        today_local(),
        config.MAX_STALENESS_DAYS,
    )
    return [
        SeriesFreshnessOut(
            series_id=r.series_id,
            latest_date=r.latest_date,
            lag_days=r.lag_days,
            is_stale=r.is_stale,
        )
        for r in report
    ]
