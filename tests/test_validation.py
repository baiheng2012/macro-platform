"""Unit tests for the pandera validation gate (no database needed)."""

from datetime import date, timedelta

from ingestion.valet_client import Observation
from ingestion.validation import validate_observations


def obs(series="FXUSDCAD", d=date(2024, 5, 1), v="1.37"):
    return Observation(series, d, v)


def test_all_valid_rows_pass():
    valid, rejected = validate_observations([obs(), obs(d=date(2024, 5, 2), v="1.38")])
    assert len(valid) == 2
    assert rejected == []


def test_non_numeric_value_is_rejected():
    valid, rejected = validate_observations([obs(), obs(d=date(2024, 5, 2), v="abc")])
    assert len(valid) == 1
    assert len(rejected) == 1
    assert rejected[0].observation.value_raw == "abc"


def test_out_of_range_value_is_rejected():
    valid, rejected = validate_observations([obs(v="99.9")])  # USD/CAD of 99.9 is absurd
    assert valid == []
    assert "range" in rejected[0].reason


def test_future_date_is_rejected():
    future = date.today() + timedelta(days=30)
    valid, rejected = validate_observations([obs(d=future)])
    assert valid == []
    assert len(rejected) == 1


def test_unknown_series_is_rejected():
    valid, rejected = validate_observations([obs(series="NOT.A.SERIES")])
    assert valid == []
    assert len(rejected) == 1


def test_duplicate_key_in_batch_is_rejected():
    valid, rejected = validate_observations([obs(), obs(v="1.40")])
    assert len(rejected) >= 1


def test_empty_input():
    assert validate_observations([]) == ([], [])
