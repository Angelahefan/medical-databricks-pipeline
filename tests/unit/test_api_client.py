"""Unit tests for the API client with a fake opener (no network)."""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.parse
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from clinical_trials.api_client import (  # noqa: E402
    ApiError,
    ClinicalTrialsClient,
    build_studies_url,
)


def _study(nct_id: str) -> dict:
    return {"protocolSection": {"identificationModule": {"nctId": nct_id}}}


class FakeOpener:
    """Returns queued payloads/exceptions and records requested URLs."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.urls: list[str] = []

    def __call__(self, url: str, timeout: float) -> bytes:
        self.urls.append(url)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return json.dumps(response).encode("utf-8")


def test_build_studies_url_encodes_incremental_filter():
    url = build_studies_url(since_date="2026-12-01", page_size=1000)
    parsed = urllib.parse.urlparse(url)
    params = urllib.parse.parse_qs(parsed.query)
    assert parsed.path.endswith("/studies")
    assert params["filter.advanced"] == ["AREA[LastUpdatePostDate]RANGE[2026-12-01,MAX]"]
    assert params["pageSize"] == ["1000"]
    assert params["countTotal"] == ["true"]
    # Brackets must be percent-encoded in the raw query string.
    assert "%5B" in parsed.query and "[" not in parsed.query


def test_build_studies_url_full_load_has_no_filter():
    url = build_studies_url()
    params = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert "filter.advanced" not in params
    assert "pageToken" not in params


def test_build_studies_url_rejects_oversized_page():
    with pytest.raises(ValueError):
        build_studies_url(page_size=1001)


def test_pagination_follows_next_page_token():
    opener = FakeOpener(
        [
            {"studies": [_study("NCT00000001")], "totalCount": 2, "nextPageToken": "tok2"},
            {"studies": [_study("NCT00000002")], "totalCount": 2},
        ]
    )
    client = ClinicalTrialsClient(opener=opener, sleep=lambda _: None)
    pages = list(client.iter_study_pages(since_date="2026-12-01", page_size=1))
    assert [len(page[0]) for page in pages] == [1, 1]
    assert pages[0][1] is None  # first page fetched without a token
    assert pages[1][1] == "tok2"  # second page provenance
    assert pages[0][2] == 2
    # Raw page payload is yielded verbatim for the ADLS landing file.
    assert pages[0][3]["nextPageToken"] == "tok2"
    assert pages[0][3]["studies"][0]["protocolSection"]["identificationModule"] == {
        "nctId": "NCT00000001"
    }
    assert pages[1][3] == {"studies": [_study("NCT00000002")], "totalCount": 2}
    second_params = urllib.parse.parse_qs(urllib.parse.urlparse(opener.urls[1]).query)
    assert second_params["pageToken"] == ["tok2"]


def test_get_version_returns_data_timestamp():
    opener = FakeOpener([{"dataTimestamp": "2026-12-12T14:00:00Z"}])
    client = ClinicalTrialsClient(opener=opener, sleep=lambda _: None)
    assert client.get_version()["dataTimestamp"] == "2026-12-12T14:00:00Z"
    assert opener.urls[0].endswith("/version")


def test_retry_on_503_then_success():
    http_503 = urllib.error.HTTPError("url", 503, "unavailable", None, None)
    opener = FakeOpener([http_503, {"studies": [], "totalCount": 0}])
    sleeps: list[float] = []
    client = ClinicalTrialsClient(opener=opener, sleep=sleeps.append, backoff_seconds=0.5)
    pages = list(client.iter_study_pages())
    assert pages == [([], None, 0, {"studies": [], "totalCount": 0})]
    assert sleeps == [0.5]


def test_retry_exhaustion_raises_api_error():
    http_429 = urllib.error.HTTPError("url", 429, "too many", None, None)
    opener = FakeOpener([http_429, http_429, http_429])
    client = ClinicalTrialsClient(opener=opener, max_retries=2, sleep=lambda _: None)
    with pytest.raises(ApiError):
        list(client.iter_study_pages())
    assert len(opener.urls) == 3  # initial attempt + 2 retries


def test_non_retryable_http_error_raises_immediately():
    http_400 = urllib.error.HTTPError("url", 400, "bad request", None, None)
    opener = FakeOpener([http_400])
    client = ClinicalTrialsClient(opener=opener, sleep=lambda _: None)
    with pytest.raises(ApiError):
        client.get_version()
    assert len(opener.urls) == 1


def test_timeout_is_retried():
    opener = FakeOpener([TimeoutError("slow"), {"dataTimestamp": "2026-12-12"}])
    client = ClinicalTrialsClient(opener=opener, sleep=lambda _: None)
    assert client.get_version()["dataTimestamp"] == "2026-12-12"
