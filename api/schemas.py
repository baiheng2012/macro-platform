"""Pydantic response models: they define and document the API contract."""

from datetime import date

from pydantic import BaseModel


class SeriesInfo(BaseModel):
    """Metadata and load coverage of one series (row of marts.dim_series)."""

    series_id: str
    series_name: str
    category: str
    unit: str
    observation_count: int
    first_obs_date: date | None
    last_obs_date: date | None


class DailyRate(BaseModel):
    """One row of the daily wide table. Missing values are null."""

    rate_date: date
    policy_rate_pct: float | None
    corra_pct: float | None
    usdcad: float | None
    yield_2y_pct: float | None
    yield_5y_pct: float | None
    yield_10y_pct: float | None
    yield_long_pct: float | None
    spread_2s10s_bps: float | None
    is_curve_inverted: bool | None


class SpreadPoint(BaseModel):
    """2s10s spread for one date."""

    rate_date: date
    spread_2s10s_bps: float
    is_curve_inverted: bool


class SeriesFreshnessOut(BaseModel):
    """Freshness status of one series."""

    series_id: str
    latest_date: date | None
    lag_days: int | None
    is_stale: bool


class HealthOut(BaseModel):
    """Service health: API is up and database is reachable."""

    status: str
    database: str


class MonthlyMacro(BaseModel):
    """One month of market rates and inflation. CPI is null until it is published."""

    month_start: date
    policy_rate_pct: float | None
    yield_2y_pct: float | None
    yield_10y_pct: float | None
    spread_2s10s_bps: float | None
    usdcad: float | None
    cpi_index: float | None
    cpi_yoy_pct: float | None
    real_policy_rate_pct: float | None
