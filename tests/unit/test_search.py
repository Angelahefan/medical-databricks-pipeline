"""Step 3: parser validation, filters, count, cosine, citations, routing."""

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "app" / "trial_chat"))

from search import (  # noqa: E402
    ParseError,
    answer_question,
    apply_filters,
    check_citations,
    count_trials,
    parse_question,
    search_trials,
    validate_parsed,
)


def _df() -> pd.DataFrame:
    return pd.DataFrame([
        {"nct_id": "NCT00000001", "brief_title": "Metformin T2D",
         "cohorts": ["diabetes"], "chunk_text": "metformin diabetes",
         "embedding": [1.0, 0.0], "phase": "PHASE1/PHASE2",
         "overall_status": "RECRUITING", "countries": ["Australia"],
         "min_age_years": 65.0, "max_age_years": None, "sex": "ALL"},
        {"nct_id": "NCT00000002", "brief_title": "Alzheimer drug",
         "cohorts": ["alzheimer"], "chunk_text": "alzheimer memory",
         "embedding": [0.0, 1.0], "phase": "PHASE3",
         "overall_status": "COMPLETED", "countries": ["United States"],
         "min_age_years": 50.0, "max_age_years": 80.0, "sex": "FEMALE"},
        {"nct_id": "NCT00000003", "brief_title": "Prediabetes diet",
         "cohorts": ["diabetes"], "chunk_text": "prediabetes diet",
         "embedding": [0.9, 0.1], "phase": "NA",
         "overall_status": "RECRUITING", "countries": ["Australia"],
         "min_age_years": None, "max_age_years": 40.0, "sex": "ALL"},
    ])


def _llm_returning(payload: dict):
    return lambda prompt: json.dumps(payload)


def test_validate_parsed_rejects_bad_values() -> None:
    with pytest.raises(ParseError):
        validate_parsed({"intent": "delete"})
    with pytest.raises(ParseError):
        validate_parsed({"intent": "search", "cohort": "cancer"})
    with pytest.raises(ParseError):
        validate_parsed({"intent": "search", "age": 999})


def test_parse_question_extracts_json() -> None:
    parsed = parse_question("q", lambda p: 'noise {"intent": "count", '
                                           '"cohort": "diabetes"} tail')
    assert parsed["intent"] == "count" and parsed["cohort"] == "diabetes"


def test_filters_phase_split_age_country_sex() -> None:
    df = _df()
    base = {"intent": "search", "cohort": None, "phase": None,
            "overall_status": None, "country": None, "age": None, "sex": None}
    assert list(apply_filters(df, {**base, "phase": "PHASE2"})["nct_id"]) == [
        "NCT00000001"]
    assert list(apply_filters(df, {**base, "age": 70})["nct_id"]) == [
        "NCT00000001", "NCT00000002"]
    assert count_trials(df, {**base, "cohort": "diabetes",
                              "country": "australia"}) == 2
    assert list(apply_filters(df, {**base, "sex": "MALE"})["nct_id"]) == [
        "NCT00000001", "NCT00000003"]


def test_search_cosine_and_nct_lookup() -> None:
    df = _df()
    base = {"intent": "search", "cohort": None, "phase": None,
            "overall_status": None, "country": None, "age": None, "sex": None}
    hits = search_trials(df, base, "metformin", lambda q: [1.0, 0.0])
    assert hits.iloc[0]["nct_id"] == "NCT00000001"
    hit = search_trials(df, base, "what is NCT00000002?", lambda q: [1.0, 0.0])
    assert list(hit["nct_id"]) == ["NCT00000002"]


def test_citation_check() -> None:
    assert check_citations("see NCT00000001", {"NCT00000001"})
    assert not check_citations("see NCT99999999", {"NCT00000001"})


def test_answer_routing_count_refuse_search() -> None:
    df = _df()
    count = answer_question(
        df, "how many diabetes?",
        _llm_returning({"intent": "count", "cohort": "diabetes"}),
        lambda q: [1.0, 0.0], "2026-12-18")
    assert count["kind"] == "count" and count["text"].startswith("There are 2 matching trials")

    refuse = answer_question(
        df, "hypertension?",
        _llm_returning({"intent": "refuse"}),
        lambda q: [1.0, 0.0], "2026-12-18")
    assert refuse["kind"] == "refuse"

    calls = iter([json.dumps({"intent": "search", "cohort": "diabetes"}),
                  "Metformin trial (NCT00000001)."])
    search = answer_question(df, "metformin", lambda p: next(calls),
                             lambda q: [1.0, 0.0], "2026-12-18")
    assert search["kind"] == "search"
    assert "NCT00000001" in search["retrieved_ids"]

    bad_calls = iter([json.dumps({"intent": "search"}),
                      "Invented (NCT99999999)."])
    bad = answer_question(df, "x", lambda p: next(bad_calls),
                          lambda q: [1.0, 0.0], "2026-12-18")
    assert "discarded" in bad["text"]


def test_validate_all_known_statuses_and_bool_age():
    from search import ParseError, validate_parsed
    for status in ("UNKNOWN", "WITHHELD", "ENROLLING_BY_INVITATION"):
        assert validate_parsed({"intent": "count", "overall_status": status})[
            "overall_status"] == status
    try:
        validate_parsed({"intent": "search", "age": True})
        raise AssertionError("bool age accepted")
    except ParseError:
        pass


def test_cosine_skips_null_embeddings():
    from search import cosine_top_k
    df = _df()
    df.loc[0, "embedding"] = None
    hits = cosine_top_k(df, [1.0, 0.0])
    assert "NCT00000001" not in list(hits["nct_id"])
