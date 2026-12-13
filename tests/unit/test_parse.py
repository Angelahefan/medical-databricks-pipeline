"""Unit tests for pure extraction and partial-date parsing."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from clinical_trials.parse import (  # noqa: E402
    extract_last_update_post_date,
    extract_nct_id,
    is_valid_nct_id,
    max_update_date,
    parse_partial_date,
)
from clinical_trials.tables import studies_to_bronze_rows  # noqa: E402

FULL_STUDY = {
    "protocolSection": {
        "identificationModule": {"nctId": "NCT01234567"},
        "statusModule": {"lastUpdatePostDateStruct": {"date": "2026-12-10"}},
    }
}


def test_extract_nct_id_and_update_date():
    assert extract_nct_id(FULL_STUDY) == "NCT01234567"
    assert extract_last_update_post_date(FULL_STUDY) == "2026-12-10"


def test_extract_tolerates_missing_sections():
    assert extract_nct_id({}) is None
    assert extract_nct_id({"protocolSection": None}) is None
    assert extract_nct_id({"protocolSection": {"identificationModule": {}}}) is None
    assert extract_last_update_post_date({}) is None
    assert extract_last_update_post_date({"protocolSection": {"statusModule": {}}}) is None
    assert extract_nct_id({"protocolSection": {"identificationModule": {"nctId": 42}}}) is None


def test_is_valid_nct_id():
    assert is_valid_nct_id("NCT01234567")
    assert not is_valid_nct_id("NCT123")
    assert not is_valid_nct_id("nct01234567")
    assert not is_valid_nct_id(None)


def test_parse_partial_date_full():
    assert parse_partial_date("2026-12-10") == ("2026-12-10", date(2026, 12, 10), "day")


def test_parse_partial_date_month_and_year_not_coerced():
    assert parse_partial_date("2026-12") == ("2026-12", None, "month")
    assert parse_partial_date("2026") == ("2026", None, "year")


def test_parse_partial_date_invalid():
    assert parse_partial_date(None) == (None, None, None)
    assert parse_partial_date("") == (None, None, None)
    assert parse_partial_date("2026-13-01") == ("2026-13-01", None, None)
    assert parse_partial_date("2026-13") == ("2026-13", None, None)
    assert parse_partial_date("10/12/2026") == ("10/12/2026", None, None)


def test_max_update_date_ignores_partial_values():
    assert max_update_date(["2026-12-01", "2027", "2026-12-10", None]) == "2026-12-10"
    assert max_update_date(["2027", None]) is None
    assert max_update_date([]) is None


def test_studies_to_bronze_rows():
    landing = "abfss://ct-dev@stctdev2026b.dfs.core.windows.net/landing/run_date=2026-12-14/page-0001.json"
    rows = studies_to_bronze_rows([FULL_STUDY, {}], page_token="tok", landing_path=landing)
    assert rows[0]["nct_id"] == "NCT01234567"
    assert rows[0]["last_update_post_date"] == "2026-12-10"
    assert rows[0]["source_page_token"] == "tok"
    assert rows[0]["landing_path"] == landing
    assert rows[1]["landing_path"] == landing
    assert "NCT01234567" in rows[0]["raw_json"]
    # Malformed study still lands, with NULL keys.
    assert rows[1]["nct_id"] is None
    assert rows[1]["raw_json"] == "{}"
