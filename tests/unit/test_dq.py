"""Step 6 DQ pure helpers: freshness cadence, gate, check definitions."""

from datetime import datetime, timezone

from clinical_trials.dq import (
    CHECKS,
    check_queries,
    dq_ddl,
    evaluate_count_check,
    evaluate_freshness,
    gate_passes,
    last_source_refresh,
)

# 2026-12-11 is a Friday; 2026-12-14 Monday, 2026-12-15 Tuesday.
FRI = "2026-12-11"


def _utc(year, month, day, hour=0, minute=0):
    return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)


def test_last_source_refresh_weekday_and_weekend():
    # Monday 11:55 UTC: today's 14:00 refresh not yet due -> Friday's.
    assert last_source_refresh(_utc(2026, 12, 14, 11, 55)) == _utc(2026, 12, 11, 14)
    # Monday 15:00 UTC: today's refresh is the latest.
    assert last_source_refresh(_utc(2026, 12, 14, 15)) == _utc(2026, 12, 14, 14)
    # Sunday: still Friday's refresh.
    assert last_source_refresh(_utc(2026, 12, 13, 20)) == _utc(2026, 12, 11, 14)


def test_freshness_friday_watermark_passes_all_weekend():
    for now in (_utc(2026, 12, 12, 10), _utc(2026, 12, 13, 23), _utc(2026, 12, 14, 11, 55)):
        result = evaluate_freshness(FRI, now)
        assert result.status == "PASS", (now, result.details)


def test_freshness_stale_watermark_fails_on_weekday():
    # Tuesday after Monday's refresh: Friday watermark is behind.
    result = evaluate_freshness(FRI, _utc(2026, 12, 15, 3))
    assert result.status == "FAIL"
    assert result.observed_value == 3.0  # expected Mon 2026-12-14, watermark Fri
    # Advanced watermark passes.
    assert evaluate_freshness("2026-12-14", _utc(2026, 12, 15, 3)).status == "PASS"
    # Missing / broken watermark fails loudly.
    assert evaluate_freshness(None, _utc(2026, 12, 15, 3)).status == "FAIL"
    assert evaluate_freshness("junk", _utc(2026, 12, 15, 3)).status == "FAIL"


def test_gate_hard_fail_blocks_soft_warn_does_not():
    hard = next(c for c in CHECKS if c.severity == "hard")
    soft = next(c for c in CHECKS if c.severity == "soft")
    assert evaluate_count_check(hard, 0).status == "PASS"
    assert evaluate_count_check(hard, 3).status == "FAIL"
    assert evaluate_count_check(soft, 3).status == "WARN"
    assert gate_passes([evaluate_count_check(hard, 0), evaluate_count_check(soft, 9)])
    assert not gate_passes([evaluate_count_check(hard, 1)])


def test_check_definitions_cover_architecture_rules():
    ids = {c.check_id for c in CHECKS}
    assert {
        "bronze_silver_recon",
        "silver_gold_recon",
        "gold_status_sum",
        "silver_duplicate_nct",
        "silver_null_or_invalid_nct",
        "silver_unknown_status",
        "bridge_orphans",
        "watermark_freshness",
        "landing_partition_latest",
        "quarantine_count",
        "start_after_completion",
        "enrollment_null_or_zero",
        "completed_no_results",
        "failed_runs_24h",
        "silver_brief_summary_missing",
        "silver_age_range_invalid",
        "silver_sex_unknown",
    } == ids
    # Every count-based check has SQL; freshness is pure logic.
    assert set(check_queries("ct_dev")) == ids - {"watermark_freshness"}


def test_dq_ddl_tables():
    ddl = "\n".join(dq_ddl("ct_dev"))
    assert "ct_dev.ops.dq_results" in ddl
    assert "ct_dev.ops.alerts" in ddl
    for column in ("check_id", "dataset", "status", "checked_at", "observed_value"):
        assert column in ddl


def test_ai_column_checks_are_warn_only():
    # AI-search DQ must never stop the daily run / Gold gate.
    for check_id in (
        "silver_brief_summary_missing",
        "silver_age_range_invalid",
        "silver_sex_unknown",
    ):
        check = next(c for c in CHECKS if c.check_id == check_id)
        assert check.severity == "soft"
        assert evaluate_count_check(check, 100).status == "WARN"
        assert gate_passes([evaluate_count_check(check, 100)])
        assert check_id in check_queries("ct_dev")
