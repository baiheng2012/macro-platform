"""Unit tests for Valet parsing and the HTTP client (network is mocked)."""

from datetime import date

import pytest
import requests
import responses

from ingestion import config
from ingestion.valet_client import Observation, ValetClient, parse_observations

SAMPLE_PAYLOAD = {
    "observations": [
        {"d": "2024-05-01", "FXUSDCAD": {"v": "1.3750"}},
        {"d": "2024-05-02", "FXUSDCAD": {"v": "1.3801"}},
        {"d": "2024-05-03", "FXUSDCAD": {"v": ""}},  # empty value -> skipped
        {"d": "2024-05-04"},  # series key missing -> skipped
    ]
}


def test_parse_observations_happy_path():
    result = parse_observations("FXUSDCAD", SAMPLE_PAYLOAD)
    assert result == [
        Observation("FXUSDCAD", date(2024, 5, 1), "1.3750"),
        Observation("FXUSDCAD", date(2024, 5, 2), "1.3801"),
    ]


def test_parse_observations_empty_payload():
    assert parse_observations("FXUSDCAD", {}) == []


@responses.activate
def test_fetch_observations_sends_start_date():
    url = f"{config.VALET_BASE_URL}/observations/FXUSDCAD/json"
    responses.add(responses.GET, url, json=SAMPLE_PAYLOAD, status=200)

    result = ValetClient().fetch_observations("FXUSDCAD", start_date="2024-05-01")

    assert len(result) == 2
    assert "start_date=2024-05-01" in responses.calls[0].request.url


@responses.activate
def test_fetch_observations_raises_on_http_error():
    url = f"{config.VALET_BASE_URL}/observations/BAD/json"
    # Use a plain Session (no retry adapter) so the test fails fast
    responses.add(responses.GET, url, status=404)

    client = ValetClient(session=requests.Session())
    with pytest.raises(requests.HTTPError):
        client.fetch_observations("BAD")
