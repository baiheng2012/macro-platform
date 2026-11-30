"""Unit tests for the freshness decision logic (no database needed)."""

from datetime import date

from ingestion.freshness import evaluate_freshness

TODAY = date(2026, 11, 30)


def test_recent_data_is_fresh():
    report = evaluate_freshness({"A": date(2026, 11, 27)}, ["A"], TODAY, max_lag_days=5)
    assert report[0].lag_days == 3
    assert report[0].is_stale is False


def test_old_data_is_stale():
    report = evaluate_freshness({"A": date(2026, 11, 10)}, ["A"], TODAY, max_lag_days=5)
    assert report[0].lag_days == 20
    assert report[0].is_stale is True


def test_lag_equal_to_limit_is_still_fresh():
    report = evaluate_freshness({"A": date(2026, 11, 25)}, ["A"], TODAY, max_lag_days=5)
    assert report[0].lag_days == 5
    assert report[0].is_stale is False


def test_series_without_data_is_stale():
    report = evaluate_freshness({}, ["A"], TODAY, max_lag_days=5)
    assert report[0].latest_date is None
    assert report[0].is_stale is True


def test_each_series_is_judged_independently():
    latest = {"A": date(2026, 11, 28), "B": date(2026, 10, 1)}
    report = evaluate_freshness(latest, ["A", "B"], TODAY, max_lag_days=5)
    assert [r.is_stale for r in report] == [False, True]
