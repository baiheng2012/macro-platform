"""Unit tests for StatCan parsing and the client (network is mocked)."""

from datetime import date

import pytest
import requests
import responses

from ingestion import config
from ingestion.statcan_client import StatCanClient, parse_vector_response
from ingestion.valet_client import Observation

SAMPLE = [
    {
        "status": "SUCCESS",
        "object": {
            "vectorId": 41690973,
            "vectorDataPoint": [
                {"refPer": "2024-01-01", "value": "158.3"},
                {"refPer": "2024-02-01", "value": "159.8"},
                {"refPer": "2024-03-01", "value": ""},  # empty -> skipped
            ],
        },
    }
]


def test_parse_happy_path():
    assert parse_vector_response("CPI_ALL_ITEMS", SAMPLE) == [
        Observation("CPI_ALL_ITEMS", date(2024, 1, 1), "158.3"),
        Observation("CPI_ALL_ITEMS", date(2024, 2, 1), "159.8"),
    ]


def test_parse_raises_on_failed_status():
    with pytest.raises(RuntimeError):
        parse_vector_response("CPI_ALL_ITEMS", [{"status": "FAILED"}])


@responses.activate
def test_fetch_latest_posts_vector_and_period_count():
    url = f"{config.STATCAN_BASE_URL}/getDataFromVectorsAndLatestNPeriods"
    responses.add(responses.POST, url, json=SAMPLE, status=200)

    result = StatCanClient().fetch_latest("CPI_ALL_ITEMS", 41690973, latest_n=24)

    assert len(result) == 2
    assert responses.calls[0].request.body is not None
    assert b'"latestN": 24' in responses.calls[0].request.body


@responses.activate
def test_fetch_latest_raises_on_http_error():
    url = f"{config.STATCAN_BASE_URL}/getDataFromVectorsAndLatestNPeriods"
    responses.add(responses.POST, url, status=500)

    client = StatCanClient(session=requests.Session())  # no retries -> fails fast
    with pytest.raises(requests.HTTPError):
        client.fetch_latest("CPI_ALL_ITEMS", 41690973)
