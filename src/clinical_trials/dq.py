"""Step 6 DQ checks, freshness, and the Gold publish gate (architecture §7-§8).

Pure helpers (check definitions, freshness expectation, gate decision)
are unit-tested; the Spark runner executes one scalar query per check,
writes every result to ``ops.dq_results`` (PASS as well as FAIL, so the
evidence exists before anyone asks), raises ``ops.alerts`` rows for hard
failures, and reports whether the gate passes.

Hard rules FAIL the gate (Gold must not publish from a failing batch,
§7). Soft rules only WARN: flagged-not-rejected data (§7: enrollment
NULL/0, COMPLETED without results, start after completion, partial
dates) is counted and reported, never silently dropped.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

from clinical_trials.silver import BRIDGE_TABLES, KNOWN_OVERALL_STATUSES

# Source refresh: weekdays by 9am ET = 14:00 UTC (architecture §8).
SOURCE_REFRESH_UTC = time(14, 0)


@dataclass(frozen=True)
class DqCheck:
    check_id: str
    dataset: str
    severity: str  # "hard" (gate) | "soft" (warn only)
    description: str
    threshold: str


CHECKS: tuple[DqCheck, ...] = (
    DqCheck(
        "bronze_silver_recon",
        "silver.studies",
        "hard",
        "Silver rows = Bronze distinct nct_id - quarantined studies",
        "difference = 0",
    ),
    DqCheck(
        "silver_gold_recon",
        "gold.fact_trials",
        "hard",
        "Gold fact rows = Silver studies rows",
        "difference = 0",
    ),
    DqCheck(
        "gold_status_sum",
        "gold.fact_trials",
        "hard",
        "Gold status counts sum to Silver row count (§8)",
        "difference = 0",
    ),
    DqCheck(
        "silver_duplicate_nct",
        "silver.studies",
        "hard",
        "No duplicate nct_id in Silver (one row per study)",
        "duplicates = 0",
    ),
    DqCheck(
        "silver_null_or_invalid_nct",
        "silver.studies",
        "hard",
        "nct_id non-NULL and matches NCT + 8 digits (§7)",
        "bad rows = 0",
    ),
    DqCheck(
        "silver_unknown_status",
        "silver.studies",
        "hard",
        "overall_status within the known enum (§7)",
        "unknown rows = 0",
    ),
    DqCheck(
        "bridge_orphans",
        "silver.* bridges",
        "hard",
        "Every bridge row joins back to silver.studies",
        "orphans = 0",
    ),
    DqCheck(
        "watermark_freshness",
        "ops.watermarks",
        "hard",
        "Watermark covers the latest weekday source refresh (§8); "
        "weekend silence is not stale",
        "watermark >= last refresh date",
    ),
    DqCheck(
        "landing_partition_latest",
        "ops.pipeline_runs",
        "hard",
        "Latest ingestion run wrote landing files (replay evidence)",
        "landing_files > 0",
    ),
    DqCheck(
        "quarantine_count",
        "ops.quarantine",
        "soft",
        "Quarantined studies awaiting review",
        "0 expected; >0 warns",
    ),
    DqCheck(
        "start_after_completion",
        "silver.studies",
        "soft",
        "start_date > completion_date, both full dates (§7 flag)",
        "flagged, not rejected",
    ),
    DqCheck(
        "enrollment_null_or_zero",
        "silver.studies",
        "soft",
        "enrollment NULL or 0 (§7 flag; estimates are common)",
        "flagged, not rejected",
    ),
    DqCheck(
        "completed_no_results",
        "silver.studies",
        "soft",
        "COMPLETED with no results section (§7 flag)",
        "flagged, not rejected",
    ),
    DqCheck(
        "silver_brief_summary_missing",
        "silver.studies",
        "soft",
        "brief_summary NULL (AI search text; flagged, not rejected)",
        "flagged, not rejected",
    ),
    DqCheck(
        "silver_age_range_invalid",
        "silver.studies",
        "soft",
        "min_age_years > max_age_years or age outside 0-150 years (AI filter)",
        "flagged, not rejected",
    ),
    DqCheck(
        "silver_sex_unknown",
        "silver.studies",
        "soft",
        "sex outside ALL/FEMALE/MALE when present (AI filter)",
        "flagged, not rejected",
    ),
    DqCheck(
        "failed_runs_24h",
        "ops.pipeline_runs",
        "soft",
        "FAILED pipeline runs in the last 24h (§8)",
        "0 expected; >0 warns",
    ),
)


@dataclass(frozen=True)
class DqResult:
    check_id: str
    dataset: str
    severity: str
    status: str  # PASS | FAIL | WARN
    observed_value: float | None
    threshold: str
    details: str


def evaluate_count_check(check: DqCheck, observed: float, details: str = "") -> DqResult:
    """Zero-expected checks: hard -> FAIL, soft -> WARN when observed > 0."""
    if observed == 0:
        status = "PASS"
    elif check.severity == "hard":
        status = "FAIL"
    else:
        status = "WARN"
    return DqResult(
        check.check_id,
        check.dataset,
        check.severity,
        status,
        float(observed),
        check.threshold,
        details or check.description,
    )


def gate_passes(results: list[DqResult]) -> bool:
    """DQ gate (§7): Gold publishes only if no hard check FAILs."""
    return not any(r.severity == "hard" and r.status == "FAIL" for r in results)


# ---------------------------------------------------------------------------
# Freshness: model the source cadence, don't alarm on it (§8)
# ---------------------------------------------------------------------------


def last_source_refresh(now: datetime) -> datetime:
    """Most recent weekday 14:00 UTC refresh at or before ``now`` (UTC)."""
    moment = now.astimezone(timezone.utc)
    candidate = datetime.combine(moment.date(), SOURCE_REFRESH_UTC, tzinfo=timezone.utc)
    while candidate > moment or candidate.weekday() >= 5:
        candidate -= timedelta(days=1)
    return candidate


def evaluate_freshness(watermark: str | None, now: datetime) -> DqResult:
    """PASS if the watermark covers the latest weekday refresh.

    On a weekend the latest refresh is Friday's, so a Friday watermark
    PASSes all weekend — silence is expected, not stale (§8). On a
    weekday after 14:00 UTC the watermark must have advanced to that
    refresh's date, which only a successful incremental run does.
    """
    check = next(c for c in CHECKS if c.check_id == "watermark_freshness")
    refresh = last_source_refresh(now)
    expected = refresh.date()
    if not watermark:
        return DqResult(
            check.check_id, check.dataset, check.severity, "FAIL", None,
            check.threshold, "no watermark stored; ingestion has never succeeded",
        )
    try:
        watermark_date = date.fromisoformat(watermark[:10])
    except ValueError:
        return DqResult(
            check.check_id, check.dataset, check.severity, "FAIL", None,
            check.threshold, f"unparseable watermark {watermark!r}",
        )
    lag_days = (expected - watermark_date).days
    status = "PASS" if lag_days <= 0 else "FAIL"
    details = (
        f"watermark {watermark_date} vs last weekday refresh "
        f"{refresh:%Y-%m-%d %H:%M} UTC"
        + ("" if status == "PASS" else f"; {lag_days} day(s) behind")
    )
    return DqResult(
        check.check_id, check.dataset, check.severity, status,
        float(lag_days), check.threshold, details,
    )


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------


def dq_ddl(catalog: str, schema: str = "ops") -> list[str]:
    prefix = f"{catalog}.{schema}"
    return [
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.dq_results (
    run_id STRING,
    check_id STRING,
    dataset STRING,
    severity STRING,
    status STRING,
    checked_at TIMESTAMP,
    observed_value DOUBLE,
    threshold STRING,
    details STRING
)
USING DELTA
COMMENT 'One row per DQ check per run, PASS included (Step 6 evidence)'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.alerts (
    alert_id STRING,
    created_at TIMESTAMP,
    check_id STRING,
    severity STRING,
    message STRING,
    status STRING
)
USING DELTA
COMMENT 'Hard DQ failures and failed-run alerts; status OPEN until reviewed'
""".strip(),
    ]


def ensure_dq_tables(spark, catalog: str, schema: str = "ops") -> None:
    for statement in dq_ddl(catalog, schema):
        spark.sql(statement)


# ---------------------------------------------------------------------------
# Spark runner
# ---------------------------------------------------------------------------


def _status_list_sql() -> str:
    return ", ".join(f"'{status}'" for status in KNOWN_OVERALL_STATUSES)


def check_queries(catalog: str) -> dict[str, str]:
    """Scalar SQL per count-based check; observed value is column 0.

    Difference checks return the absolute difference so the generic
    zero-expected evaluation applies.
    """
    c = catalog
    bridge_orphans = " + ".join(
        f"(SELECT COUNT(*) FROM {c}.silver.{table} b "
        f"LEFT JOIN {c}.silver.studies s ON b.nct_id = s.nct_id "
        f"WHERE s.nct_id IS NULL)"
        for table in BRIDGE_TABLES
    )
    return {
        "bronze_silver_recon": f"""
            SELECT ABS(
              (SELECT COUNT(DISTINCT nct_id) FROM {c}.bronze.studies_raw)
              - (SELECT COUNT(*) FROM {c}.ops.quarantine)
              - (SELECT COUNT(*) FROM {c}.silver.studies))""",
        "silver_gold_recon": f"""
            SELECT ABS(
              (SELECT COUNT(*) FROM {c}.silver.studies)
              - (SELECT COUNT(*) FROM {c}.gold.fact_trials))""",
        "gold_status_sum": f"""
            SELECT ABS(
              (SELECT COALESCE(SUM(trials), 0) FROM (
                 SELECT COUNT(*) AS trials FROM {c}.gold.fact_trials
                 GROUP BY overall_status))
              - (SELECT COUNT(*) FROM {c}.silver.studies))""",
        "silver_duplicate_nct": f"""
            SELECT COUNT(*) FROM (
              SELECT nct_id FROM {c}.silver.studies
              GROUP BY nct_id HAVING COUNT(*) > 1)""",
        "silver_null_or_invalid_nct": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE nct_id IS NULL OR nct_id NOT RLIKE '^NCT[0-9]{{8}}$'""",
        "silver_unknown_status": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE overall_status IS NULL
               OR overall_status NOT IN ({_status_list_sql()})""",
        "bridge_orphans": f"SELECT {bridge_orphans}",
        "landing_partition_latest": f"""
            SELECT CASE WHEN COALESCE(landing_files, 0) > 0
                         AND landing_base_path IS NOT NULL
                        THEN 0 ELSE 1 END
            FROM {c}.ops.pipeline_runs
            WHERE job_name = 'ingest_bronze'
            ORDER BY started_at DESC LIMIT 1""",
        "quarantine_count": f"SELECT COUNT(*) FROM {c}.ops.quarantine",
        "start_after_completion": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE start_date IS NOT NULL AND completion_date IS NOT NULL
              AND start_date > completion_date""",
        "enrollment_null_or_zero": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE enrollment IS NULL OR enrollment = 0""",
        "completed_no_results": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE overall_status = 'COMPLETED' AND NOT has_results""",
        "silver_brief_summary_missing": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE brief_summary IS NULL""",
        "silver_age_range_invalid": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE (min_age_years IS NOT NULL AND max_age_years IS NOT NULL
                   AND min_age_years > max_age_years)
               OR min_age_years < 0 OR min_age_years > 150
               OR max_age_years < 0 OR max_age_years > 150""",
        "silver_sex_unknown": f"""
            SELECT COUNT(*) FROM {c}.silver.studies
            WHERE sex IS NOT NULL
              AND UPPER(sex) NOT IN ('ALL', 'FEMALE', 'MALE')""",
        "failed_runs_24h": f"""
            SELECT COUNT(*) FROM {c}.ops.pipeline_runs
            WHERE status = 'FAILED'
              AND started_at >= current_timestamp() - INTERVAL 24 HOURS""",
    }


def run_dq(spark, catalog: str, run_id: str, schema: str = "ops") -> dict:
    """Run all checks, persist results + alerts, return summary dict."""
    from clinical_trials.ops import read_watermark

    ensure_dq_tables(spark, catalog, schema)
    checked_at = datetime.now(timezone.utc)
    queries = check_queries(catalog)
    results: list[DqResult] = []
    for check in CHECKS:
        if check.check_id == "watermark_freshness":
            results.append(
                evaluate_freshness(read_watermark(spark, catalog), checked_at)
            )
            continue
        rows = spark.sql(queries[check.check_id]).collect()
        observed = float(rows[0][0]) if rows and rows[0][0] is not None else 1.0
        results.append(evaluate_count_check(check, observed))

    _write_results(spark, catalog, schema, run_id, checked_at, results)
    failures = [r for r in results if r.status == "FAIL"]
    if failures:
        _write_alerts(spark, catalog, schema, checked_at, failures)
    return {
        "results": results,
        "gate_passes": gate_passes(results),
        "fail_count": len(failures),
        "warn_count": sum(1 for r in results if r.status == "WARN"),
        "pass_count": sum(1 for r in results if r.status == "PASS"),
    }


def _write_results(spark, catalog, schema, run_id, checked_at, results) -> None:
    from pyspark.sql import Row
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    explicit_schema = StructType(
        [
            StructField("run_id", StringType(), True),
            StructField("check_id", StringType(), True),
            StructField("dataset", StringType(), True),
            StructField("severity", StringType(), True),
            StructField("status", StringType(), True),
            StructField("checked_at", TimestampType(), True),
            StructField("observed_value", DoubleType(), True),
            StructField("threshold", StringType(), True),
            StructField("details", StringType(), True),
        ]
    )
    rows = [
        Row(
            run_id=run_id,
            check_id=r.check_id,
            dataset=r.dataset,
            severity=r.severity,
            status=r.status,
            checked_at=checked_at,
            observed_value=r.observed_value,
            threshold=r.threshold,
            details=r.details,
        )
        for r in results
    ]
    spark.createDataFrame(rows, schema=explicit_schema).write.mode("append").saveAsTable(
        f"{catalog}.{schema}.dq_results"
    )


def _write_alerts(spark, catalog, schema, checked_at, failures) -> None:
    from pyspark.sql import Row
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    explicit_schema = StructType(
        [
            StructField("alert_id", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("check_id", StringType(), True),
            StructField("severity", StringType(), True),
            StructField("message", StringType(), True),
            StructField("status", StringType(), True),
        ]
    )
    rows = [
        Row(
            alert_id=uuid.uuid4().hex,
            created_at=checked_at,
            check_id=r.check_id,
            severity=r.severity,
            message=f"{r.check_id} FAIL on {r.dataset}: {r.details} "
            f"(observed {r.observed_value}, threshold {r.threshold})",
            status="OPEN",
        )
        for r in failures
    ]
    spark.createDataFrame(rows, schema=explicit_schema).write.mode("append").saveAsTable(
        f"{catalog}.{schema}.alerts"
    )
