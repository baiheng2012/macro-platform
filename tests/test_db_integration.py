"""Integration tests for the raw layer. Skipped automatically if Postgres is down."""

from datetime import date

import pytest
from sqlalchemy import text

from ingestion.db import (
    count_rows,
    get_engine,
    get_latest_obs_date,
    init_db,
    upsert_observations,
)
from ingestion.valet_client import Observation

TEST_SERIES = "TEST.SERIES"


@pytest.fixture()
def engine():
    eng = get_engine()
    try:
        init_db(eng)
    except Exception:
        pytest.skip("Postgres is not reachable")
    # Clean up test rows before and after each test
    with eng.begin() as conn:
        conn.execute(
            text("DELETE FROM raw.valet_observations WHERE series_id = :s"), {"s": TEST_SERIES}
        )
    yield eng
    with eng.begin() as conn:
        conn.execute(
            text("DELETE FROM raw.valet_observations WHERE series_id = :s"), {"s": TEST_SERIES}
        )


@pytest.mark.integration
def test_upsert_is_idempotent(engine):
    obs = [
        Observation(TEST_SERIES, date(2024, 1, 1), "1.0"),
        Observation(TEST_SERIES, date(2024, 1, 2), "2.0"),
    ]
    upsert_observations(engine, obs)
    upsert_observations(engine, obs)  # second identical load
    assert count_rows(engine, TEST_SERIES) == 2


@pytest.mark.integration
def test_upsert_applies_revision(engine):
    upsert_observations(engine, [Observation(TEST_SERIES, date(2024, 1, 1), "1.0")])
    upsert_observations(engine, [Observation(TEST_SERIES, date(2024, 1, 1), "1.5")])
    with engine.connect() as conn:
        value = conn.execute(
            text("SELECT value_raw FROM raw.valet_observations WHERE series_id = :s"),
            {"s": TEST_SERIES},
        ).scalar_one()
    assert value == "1.5"
    assert count_rows(engine, TEST_SERIES) == 1


@pytest.mark.integration
def test_get_latest_obs_date(engine):
    assert get_latest_obs_date(engine, TEST_SERIES) is None
    upsert_observations(
        engine,
        [
            Observation(TEST_SERIES, date(2024, 1, 1), "1.0"),
            Observation(TEST_SERIES, date(2024, 3, 1), "2.0"),
        ],
    )
    assert get_latest_obs_date(engine, TEST_SERIES) == date(2024, 3, 1)
