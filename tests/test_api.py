"""API tests using FastAPI's TestClient against the real local database."""

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from api.main import app
from ingestion.db import get_engine


@pytest.fixture(scope="module")
def client():
    # Skip when Postgres is down or dbt marts have not been built yet
    try:
        with get_engine().connect() as conn:
            conn.execute(text("SELECT 1 FROM marts.fct_daily_rates LIMIT 1"))
    except Exception:
        pytest.skip("Postgres or marts tables not available")
    return TestClient(app)


@pytest.mark.integration
def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": "ok"}


@pytest.mark.integration
def test_list_series_returns_seven(client):
    data = client.get("/series").json()
    assert len(data) == 7
    assert {"series_id", "unit", "last_obs_date"} <= set(data[0])


@pytest.mark.integration
def test_rates_pagination_and_order(client):
    data = client.get("/rates", params={"limit": 3}).json()
    assert len(data) == 3
    dates = [row["rate_date"] for row in data]
    assert dates == sorted(dates, reverse=True)


@pytest.mark.integration
def test_rates_date_filter(client):
    data = client.get("/rates", params={"start": "2024-01-01", "end": "2024-01-31"}).json()
    assert data
    assert all("2024-01-01" <= row["rate_date"] <= "2024-01-31" for row in data)


@pytest.mark.integration
def test_rates_rejects_bad_range(client):
    params = {"start": "2024-02-01", "end": "2024-01-01"}
    assert client.get("/rates", params=params).status_code == 422


@pytest.mark.integration
def test_rates_rejects_bad_limit(client):
    assert client.get("/rates", params={"limit": 0}).status_code == 422
    assert client.get("/rates", params={"limit": 999999}).status_code == 422


@pytest.mark.integration
def test_latest_rates(client):
    assert client.get("/rates/latest").status_code == 200


@pytest.mark.integration
def test_inverted_only_filter(client):
    data = client.get("/spread/2s10s", params={"inverted_only": True}).json()
    assert all(row["is_curve_inverted"] for row in data)


@pytest.mark.integration
def test_freshness_lists_all_series(client):
    assert len(client.get("/freshness").json()) == 7


@pytest.mark.integration
def test_monthly_macro(client):
    data = client.get("/macro/monthly", params={"start": "2023-01-01"}).json()
    assert data
    assert {"cpi_yoy_pct", "real_policy_rate_pct"} <= set(data[0])
    months = [row["month_start"] for row in data]
    assert months == sorted(months)
