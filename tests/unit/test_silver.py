"""Silver pure helpers: flatten, bridges, quarantine, dedup choice, DDL."""

from datetime import date

from clinical_trials.silver import (
    BRIDGE_TABLES,
    bridge_rows,
    flatten_study,
    pick_latest,
    quarantine_ddl,
    quarantine_reason,
    silver_ddl,
)

STUDY = {
    "protocolSection": {
        "identificationModule": {
            "nctId": "NCT01234567",
            "briefTitle": "A Study of Example Drug in Asthma",
            "officialTitle": "A Randomised Study of Example Drug in Adults With Asthma",
        },
        "statusModule": {
            "overallStatus": "COMPLETED",
            "startDateStruct": {"date": "2020-03", "type": "ACTUAL"},
            "completionDateStruct": {"date": "2022-06-15", "type": "ACTUAL"},
            "resultsFirstPostDateStruct": {"date": "2023-01-20", "type": "ACTUAL"},
            "lastUpdatePostDateStruct": {"date": "2023-02-01", "type": "ACTUAL"},
        },
        "designModule": {
            "studyType": "INTERVENTIONAL",
            "phases": ["PHASE2", "PHASE3"],
            "enrollmentInfo": {"count": 240, "type": "ACTUAL"},
        },
        "conditionsModule": {"conditions": ["Asthma", "Bronchial Diseases"]},
        "armsInterventionsModule": {
            "interventions": [
                {"type": "DRUG", "name": "Example Drug 10 mg"},
                {"type": "DRUG", "name": "Placebo"},
            ]
        },
        "sponsorCollaboratorsModule": {
            "leadSponsor": {"name": "Example Pharma", "class": "INDUSTRY"},
            "collaborators": [{"name": "Example University", "class": "OTHER"}],
        },
        "contactsLocationsModule": {
            "locations": [
                {
                    "facility": "Royal Example Hospital",
                    "city": "Sydney",
                    "state": "New South Wales",
                    "country": "Australia",
                },
                {"facility": "Example Clinic", "city": "Auckland", "country": "New Zealand"},
            ]
        },
        "outcomesModule": {
            "primaryOutcomes": [{"measure": "Change in FEV1 at week 12"}],
            "secondaryOutcomes": [{"measure": "Asthma exacerbation rate"}],
        },
    },
    "resultsSection": {
        "adverseEventsModule": {
            "seriousEvents": [
                {
                    "term": "Pneumonia",
                    "organSystem": "Infections and infestations",
                    "sourceVocabulary": "MedDRA 26.0",
                    "assessmentType": "SYSTEMATIC_ASSESSMENT",
                }
            ],
            "otherEvents": [
                {
                    "term": "Headache",
                    "organSystem": "Nervous system disorders",
                    "sourceVocabulary": "MedDRA 26.0",
                    "assessmentType": "SYSTEMATIC_ASSESSMENT",
                }
            ],
        }
    },
}


def test_flatten_study_core_fields():
    row = flatten_study(STUDY)
    assert row["nct_id"] == "NCT01234567"
    assert row["overall_status"] == "COMPLETED"
    assert row["phase"] == "PHASE2/PHASE3"
    assert row["study_type"] == "INTERVENTIONAL"
    assert row["enrollment"] == 240
    assert row["enrollment_type"] == "ACTUAL"
    assert row["has_results"] is True


def test_flatten_study_partial_dates():
    row = flatten_study(STUDY)
    # yyyy-MM stays raw + precision, never coerced to the 1st.
    assert row["start_date_raw"] == "2020-03"
    assert row["start_date"] is None
    assert row["start_date_precision"] == "month"
    assert row["completion_date"] == date(2022, 6, 15)
    assert row["completion_date_precision"] == "day"
    assert row["results_first_post_date"] == date(2023, 1, 20)
    assert row["last_update_post_date"] == date(2023, 2, 1)


def test_flatten_study_tolerates_missing_sections():
    row = flatten_study({"protocolSection": {"identificationModule": {"nctId": "NCT00000001"}}})
    assert row["nct_id"] == "NCT00000001"
    assert row["overall_status"] is None
    assert row["phase"] is None
    assert row["enrollment"] is None
    assert row["has_results"] is False


def test_bridge_rows_all_six_tables():
    rows = bridge_rows(STUDY)
    assert set(rows) == set(BRIDGE_TABLES)
    assert rows["conditions"] == [
        {"nct_id": "NCT01234567", "condition": "Asthma"},
        {"nct_id": "NCT01234567", "condition": "Bronchial Diseases"},
    ]
    assert rows["interventions"][0] == {
        "nct_id": "NCT01234567",
        "intervention_type": "DRUG",
        "intervention_name": "Example Drug 10 mg",
    }
    assert [s["role"] for s in rows["sponsors"]] == ["lead", "collaborator"]
    assert rows["facilities"][0]["country"] == "Australia"
    assert rows["facilities"][1]["state"] is None
    assert [o["outcome_type"] for o in rows["outcomes"]] == ["primary", "secondary"]
    assert [e["event_type"] for e in rows["adverse_events"]] == ["serious", "other"]
    assert rows["adverse_events"][0]["term"] == "Pneumonia"


def test_bridge_rows_empty_without_results_or_arrays():
    rows = bridge_rows({"protocolSection": {"identificationModule": {"nctId": "NCT00000001"}}})
    assert all(rows[table] == [] for table in BRIDGE_TABLES)


def test_quarantine_reason_good_row():
    assert quarantine_reason("NCT01234567", "RECRUITING") is None
    assert quarantine_reason("NCT01234567", "UNKNOWN") is None


def test_quarantine_reason_invalid_nct_id():
    assert "invalid nct_id" in quarantine_reason(None, "RECRUITING")
    assert "invalid nct_id" in quarantine_reason("NCT123", "RECRUITING")
    assert "invalid nct_id" in quarantine_reason("XYZ01234567", "RECRUITING")


def test_quarantine_reason_unknown_status():
    assert "unknown overall_status" in quarantine_reason("NCT01234567", None)
    assert "unknown overall_status" in quarantine_reason("NCT01234567", "MADE_UP")


def test_pick_latest_prefers_newer_update_date():
    older = {"last_update_post_date": "2026-12-10", "ingested_at": "2026-12-13 22:00"}
    newer = {"last_update_post_date": "2026-12-11", "ingested_at": "2026-12-13 21:00"}
    assert pick_latest([older, newer]) is newer
    assert pick_latest([newer, older]) is newer


def test_pick_latest_tie_breaks_on_ingested_at():
    # Full-load retry duplicates: same update date, later ingestion wins.
    first = {"last_update_post_date": "2026-12-11", "ingested_at": "2026-12-13 23:00"}
    retry = {"last_update_post_date": "2026-12-11", "ingested_at": "2026-12-14 01:00"}
    assert pick_latest([first, retry]) is retry


def test_pick_latest_handles_missing_dates():
    undated = {"last_update_post_date": None, "ingested_at": "2026-12-14 01:00"}
    dated = {"last_update_post_date": "2020-01-01", "ingested_at": "2026-12-13 23:00"}
    assert pick_latest([undated, dated]) is dated
    assert pick_latest([]) is None


def test_ddl_covers_studies_bridges_quarantine():
    statements = silver_ddl("ct_dev")
    assert len(statements) == 7
    joined = "\n".join(statements)
    for table in ("studies", *BRIDGE_TABLES):
        assert f"ct_dev.silver.{table}" in joined
    assert "ct_dev.ops.quarantine" in quarantine_ddl("ct_dev")
    assert "reason STRING" in quarantine_ddl("ct_dev")
