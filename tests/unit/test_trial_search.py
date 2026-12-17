"""Step 2: cohort rule, chunk composition, hash, generated SQL shape."""

from clinical_trials.trial_search import (
    CHUNK_CHAR_CAP,
    cohort_for_conditions,
    cohort_staging_sql,
    compose_chunk_text,
    content_hash,
    delete_left_cohort_sql,
    merge_sql,
    snapshot_path,
    trial_search_ddl,
)


def test_cohort_diabetes_incl_prediabetes_excl_insipidus() -> None:
    assert cohort_for_conditions(["Type 2 Diabetes Mellitus"]) == ["diabetes"]
    assert cohort_for_conditions(["Prediabetes"]) == ["diabetes"]
    assert cohort_for_conditions(["Diabetes Insipidus"]) == []
    assert cohort_for_conditions(["Diabetes Insipidus", "Type 1 Diabetes"]) == ["diabetes"]
    assert cohort_for_conditions(["Alzheimer's Disease"]) == ["alzheimer"]
    assert cohort_for_conditions(["Diabetes", "Alzheimer Disease"]) == [
        "diabetes",
        "alzheimer",
    ]
    assert cohort_for_conditions(["Hypertension"]) == []


def test_chunk_text_order_and_cap() -> None:
    text = compose_chunk_text(
        brief_title="Metformin trial",
        conditions=["Type 2 Diabetes"],
        interventions=["Metformin"],
        phase="PHASE2",
        overall_status="RECRUITING",
        countries=["Australia"],
        min_age_years=65,
        max_age_years=None,
        sex="ALL",
        brief_summary="x" * 5000,
    )
    assert len(text) <= CHUNK_CHAR_CAP
    assert text.index("Title:") < text.index("Summary:")
    assert "minimum age 65 years" in text


def test_content_hash_changes_with_filter_field() -> None:
    base = {"phase": "PHASE2", "overall_status": "RECRUITING"}
    assert content_hash("abc", base) == content_hash("abc", dict(base))
    assert content_hash("abc", base) != content_hash(
        "abc", {"phase": "PHASE3", "overall_status": "RECRUITING"}
    )
    assert content_hash("abc", base) != content_hash("abd", base)


def test_ddl_matches_plan_columns_and_phase_type() -> None:
    ddl = trial_search_ddl("ct_dev")
    assert "ct_dev.gold.trial_search" in ddl
    for col in ("cohorts ARRAY<STRING>", "embedding ARRAY<FLOAT>",
                "phase STRING", "countries ARRAY<STRING>",
                "min_age_years DOUBLE", "content_hash STRING"):
        assert col in ddl


def test_staging_sql_cohort_rule_and_sources() -> None:
    sql = cohort_staging_sql("ct_dev")
    assert "ct_dev.silver.conditions" in sql
    assert "ct_dev.silver.studies" in sql
    assert "ct_dev.silver.facilities" in sql
    assert "ct_dev.silver.interventions" in sql
    assert "'%diabetes%'" in sql and "NOT LIKE '%insipidus%'" in sql
    assert "'%alzheimer%'" in sql
    assert "brief_summary" in sql and "sha2(" in sql


def test_merge_and_delete_sql() -> None:
    assert "MERGE INTO ct_dev.gold.trial_search" in merge_sql("ct_dev")
    delete = delete_left_cohort_sql("ct_dev")
    assert "DELETE FROM ct_dev.gold.trial_search" in delete
    assert "trial_search_staging" in delete


def test_snapshot_path_is_uc_volume() -> None:
    assert snapshot_path("ct_dev") == (
        "/Volumes/ct_dev/gold/trial_search_snapshot/trial_search.parquet"
    )
