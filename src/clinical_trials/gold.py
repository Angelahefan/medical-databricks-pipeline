"""Gold layer: fact_trials + aggregates + dim_date, built from Silver only.

Design (architecture §4.4, §6, §8):

- **Full rebuild every run** (``INSERT OVERWRITE``) for every Gold table,
  fact included. Architecture allows incremental-from-Silver-changes with
  full rebuild as fallback; at ~615k studies a rebuild takes minutes, is
  idempotent, and cannot drift from Silver the way a change-feed cursor
  can. Revisit if Silver volume grows by an order of magnitude.
- Gold reads Silver only — never Bronze, never the API.
- Reporting lag is day-level math, so it requires full dates on both ends
  (§6): Silver DATE columns are NULL unless the raw value was a complete
  ``yyyy-MM-dd``, so ``datediff`` naturally yields NULL for partial dates.
  Negative lags (results posted before the recorded completion date —
  happens when completion dates are revised) are kept and bucketed
  separately, never silently dropped.
- Recruitment trend is a month aggregate, so it may use ``yyyy-MM`` raw
  values explicitly (§6); year-only start dates are excluded from the
  trend (counted in the run reconciliation, not coerced to January).

Pure helpers (reporting lag, lag buckets, start month, dim_date rows) are
unit-testable without Spark; the Spark SQL mirrors them. pyspark is only
touched through the ``spark`` session passed in.
"""

from __future__ import annotations

from datetime import date, timedelta

GOLD_TABLES = (
    "fact_trials",
    "agg_trials_by_condition",
    "agg_trials_by_sponsor",
    "agg_trials_by_country_status",
    "agg_recruitment_trend",
    "agg_results_reporting_lag",
    "dim_date",
)

# Reporting-lag buckets: (upper bound inclusive in days, label). ``None``
# upper bound is the open-ended last bucket. Negative lags get their own
# bucket (order 0) so data issues stay visible.
LAG_BUCKETS = (
    (90, "0-90 days"),
    (180, "91-180 days"),
    (365, "181-365 days"),
    (730, "366-730 days"),
    (1095, "731-1095 days"),
    (None, ">1095 days"),
)
NEGATIVE_LAG_LABEL = "<0 days (results before completion)"


# ---------------------------------------------------------------------------
# Pure helpers (mirror the Spark SQL; unit-tested)
# ---------------------------------------------------------------------------


def reporting_lag_days(
    completion_date: date | None, results_first_post_date: date | None
) -> int | None:
    """Days from completion to first results posting; None if either end
    is missing/partial (Silver DATE columns are NULL for partial dates)."""
    if completion_date is None or results_first_post_date is None:
        return None
    return (results_first_post_date - completion_date).days


def lag_bucket(days: int | None) -> tuple[int, str] | None:
    """(bucket_order, label) for a reporting lag; None if lag is None."""
    if days is None:
        return None
    if days < 0:
        return (0, NEGATIVE_LAG_LABEL)
    for index, (upper, label) in enumerate(LAG_BUCKETS, start=1):
        if upper is None or days <= upper:
            return (index, label)
    raise AssertionError("unreachable: last bucket is open-ended")


def start_year_month(
    raw: str | None, parsed: date | None, precision: str | None
) -> str | None:
    """``yyyy-MM`` bucket for the recruitment trend (§6).

    Full dates use the parsed DATE; month-precision raw values are used
    as-is; year-only (or missing/invalid) dates return None — excluded
    from the trend, never coerced to January.
    """
    if parsed is not None:
        return f"{parsed.year:04d}-{parsed.month:02d}"
    if precision == "month" and raw:
        return raw.strip()
    return None


def dim_date_row(day: date) -> dict:
    """One dim_date row (pure; mirrors the SQL generation)."""
    iso_weekday = day.isoweekday()  # Monday=1 .. Sunday=7
    return {
        "date_key": day.year * 10000 + day.month * 100 + day.day,
        "date": day,
        "year": day.year,
        "quarter": (day.month - 1) // 3 + 1,
        "month": day.month,
        "month_name": day.strftime("%B"),
        "year_month": f"{day.year:04d}-{day.month:02d}",
        "day": day.day,
        "day_of_week": iso_weekday,
        "day_name": day.strftime("%A"),
        "is_weekend": iso_weekday >= 6,
    }


def dim_date_rows(start: date, end: date) -> list[dict]:
    """Inclusive dim_date rows from start to end (pure)."""
    rows = []
    current = start
    while current <= end:
        rows.append(dim_date_row(current))
        current += timedelta(days=1)
    return rows


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------


def gold_ddl(catalog: str, schema: str = "gold") -> list[str]:
    """CREATE TABLE IF NOT EXISTS for fact + aggregates + dim_date."""
    prefix = f"{catalog}.{schema}"
    return [
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.fact_trials (
    nct_id STRING,
    brief_title STRING,
    overall_status STRING,
    phase STRING,
    study_type STRING,
    enrollment BIGINT,
    enrollment_type STRING,
    start_date DATE,
    start_date_precision STRING,
    completion_date DATE,
    completion_date_precision STRING,
    results_first_post_date DATE,
    last_update_post_date DATE,
    has_results BOOLEAN,
    reporting_lag_days BIGINT,
    start_date_key BIGINT,
    completion_date_key BIGINT
)
USING DELTA
COMMENT 'One row per trial from silver.studies; reporting_lag_days needs full dates both ends'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.agg_trials_by_condition (
    condition STRING,
    overall_status STRING,
    trial_count BIGINT,
    total_enrollment BIGINT
)
USING DELTA
COMMENT 'Distinct trials per condition x status; multi-condition trials count per condition'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.agg_trials_by_sponsor (
    sponsor_name STRING,
    sponsor_class STRING,
    trial_count BIGINT,
    total_enrollment BIGINT
)
USING DELTA
COMMENT 'Distinct trials per lead sponsor'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.agg_trials_by_country_status (
    country STRING,
    overall_status STRING,
    trial_count BIGINT
)
USING DELTA
COMMENT 'Distinct trials per facility country x status; multi-country trials count per country'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.agg_recruitment_trend (
    start_year_month STRING,
    trials_started BIGINT,
    total_enrollment BIGINT
)
USING DELTA
COMMENT 'Trials started per yyyy-MM; month-precision starts included, year-only excluded'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.agg_results_reporting_lag (
    bucket_order BIGINT,
    lag_bucket STRING,
    trial_count BIGINT,
    share_of_reported DOUBLE
)
USING DELTA
COMMENT 'Distribution of days completion -> first results posting, full dates only'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.dim_date (
    date_key BIGINT,
    date DATE,
    year BIGINT,
    quarter BIGINT,
    month BIGINT,
    month_name STRING,
    year_month STRING,
    day BIGINT,
    day_of_week BIGINT,
    day_name STRING,
    is_weekend BOOLEAN
)
USING DELTA
COMMENT 'Date dimension spanning Silver start/completion/results dates'
""".strip(),
    ]


def ensure_gold_tables(spark, catalog: str, schema: str = "gold") -> None:
    for statement in gold_ddl(catalog, schema):
        spark.sql(statement)


# ---------------------------------------------------------------------------
# Build SQL (full rebuild; mirrors the pure helpers)
# ---------------------------------------------------------------------------


def _lag_bucket_case(lag_expr: str) -> str:
    """SQL CASE mirroring lag_bucket(): returns bucket_order."""
    parts = [f"WHEN {lag_expr} < 0 THEN 0"]
    lower = 0
    for index, (upper, _label) in enumerate(LAG_BUCKETS, start=1):
        if upper is None:
            parts.append(f"ELSE {index}")
        else:
            parts.append(f"WHEN {lag_expr} BETWEEN {lower} AND {upper} THEN {index}")
            lower = upper + 1
    return "CASE " + " ".join(parts) + " END"


def _lag_bucket_label_case(order_expr: str) -> str:
    parts = [f"WHEN {order_expr} = 0 THEN '{NEGATIVE_LAG_LABEL}'"]
    for index, (_upper, label) in enumerate(LAG_BUCKETS, start=1):
        parts.append(f"WHEN {order_expr} = {index} THEN '{label}'")
    return "CASE " + " ".join(parts) + " END"


def build_statements(catalog: str, schema: str = "gold") -> dict[str, str]:
    """INSERT OVERWRITE statement per Gold table, keyed by table name.

    Reads ``{catalog}.silver.*`` only. ``dim_date`` spans the min/max of
    Silver start/completion/results dates (clamped to 1900-2100 so a
    stray bogus date cannot explode the dimension).
    """
    gold = f"{catalog}.{schema}"
    silver = f"{catalog}.silver"
    lag_expr = "datediff(results_first_post_date, completion_date)"
    return {
        "fact_trials": f"""
INSERT OVERWRITE {gold}.fact_trials
SELECT
    nct_id,
    brief_title,
    overall_status,
    phase,
    study_type,
    enrollment,
    enrollment_type,
    start_date,
    start_date_precision,
    completion_date,
    completion_date_precision,
    results_first_post_date,
    last_update_post_date,
    has_results,
    {lag_expr} AS reporting_lag_days,
    CASE WHEN start_date IS NOT NULL
        THEN CAST(date_format(start_date, 'yyyyMMdd') AS BIGINT) END
        AS start_date_key,
    CASE WHEN completion_date IS NOT NULL
        THEN CAST(date_format(completion_date, 'yyyyMMdd') AS BIGINT) END
        AS completion_date_key
FROM {silver}.studies
""".strip(),
        "agg_trials_by_condition": f"""
INSERT OVERWRITE {gold}.agg_trials_by_condition
SELECT
    c.condition,
    s.overall_status,
    COUNT(DISTINCT s.nct_id) AS trial_count,
    SUM(s.enrollment) AS total_enrollment
FROM {silver}.conditions c
JOIN {silver}.studies s ON s.nct_id = c.nct_id
GROUP BY c.condition, s.overall_status
""".strip(),
        "agg_trials_by_sponsor": f"""
INSERT OVERWRITE {gold}.agg_trials_by_sponsor
SELECT
    sp.sponsor_name,
    sp.sponsor_class,
    COUNT(DISTINCT s.nct_id) AS trial_count,
    SUM(s.enrollment) AS total_enrollment
FROM {silver}.sponsors sp
JOIN {silver}.studies s ON s.nct_id = sp.nct_id
WHERE sp.role = 'lead'
GROUP BY sp.sponsor_name, sp.sponsor_class
""".strip(),
        "agg_trials_by_country_status": f"""
INSERT OVERWRITE {gold}.agg_trials_by_country_status
SELECT
    f.country,
    s.overall_status,
    COUNT(DISTINCT s.nct_id) AS trial_count
FROM {silver}.facilities f
JOIN {silver}.studies s ON s.nct_id = f.nct_id
WHERE f.country IS NOT NULL
GROUP BY f.country, s.overall_status
""".strip(),
        "agg_recruitment_trend": f"""
INSERT OVERWRITE {gold}.agg_recruitment_trend
SELECT
    CASE
        WHEN start_date IS NOT NULL THEN date_format(start_date, 'yyyy-MM')
        WHEN start_date_precision = 'month' THEN start_date_raw
    END AS start_year_month,
    COUNT(*) AS trials_started,
    SUM(enrollment) AS total_enrollment
FROM {silver}.studies
WHERE start_date IS NOT NULL OR start_date_precision = 'month'
GROUP BY 1
""".strip(),
        "agg_results_reporting_lag": f"""
INSERT OVERWRITE {gold}.agg_results_reporting_lag
WITH lags AS (
    SELECT {lag_expr} AS lag_days
    FROM {silver}.studies
    WHERE has_results
      AND completion_date IS NOT NULL
      AND results_first_post_date IS NOT NULL
),
bucketed AS (
    SELECT {_lag_bucket_case("lag_days")} AS bucket_order
    FROM lags
)
SELECT
    bucket_order,
    {_lag_bucket_label_case("bucket_order")} AS lag_bucket,
    COUNT(*) AS trial_count,
    COUNT(*) / SUM(COUNT(*)) OVER () AS share_of_reported
FROM bucketed
GROUP BY bucket_order
""".strip(),
        "dim_date": f"""
INSERT OVERWRITE {gold}.dim_date
WITH bounds AS (
    SELECT
        GREATEST(
            LEAST(
                MIN(start_date), MIN(completion_date),
                MIN(results_first_post_date)
            ),
            DATE '1900-01-01'
        ) AS min_date,
        LEAST(
            GREATEST(
                MAX(start_date), MAX(completion_date),
                MAX(results_first_post_date)
            ),
            DATE '2100-12-31'
        ) AS max_date
    FROM {silver}.studies
),
days AS (
    SELECT explode(sequence(min_date, max_date, INTERVAL 1 DAY)) AS date
    FROM bounds
)
SELECT
    CAST(date_format(date, 'yyyyMMdd') AS BIGINT) AS date_key,
    date,
    YEAR(date) AS year,
    QUARTER(date) AS quarter,
    MONTH(date) AS month,
    date_format(date, 'MMMM') AS month_name,
    date_format(date, 'yyyy-MM') AS year_month,
    DAY(date) AS day,
    ((dayofweek(date) + 5) % 7) + 1 AS day_of_week,
    date_format(date, 'EEEE') AS day_name,
    dayofweek(date) IN (1, 7) AS is_weekend
FROM days
""".strip(),
    }


def run_gold(spark, catalog: str, schema: str = "gold") -> dict:
    """Rebuild all Gold tables from Silver; return counts + reconciliation."""
    ensure_gold_tables(spark, catalog, schema)
    statements = build_statements(catalog, schema)
    for table in GOLD_TABLES:
        spark.sql(statements[table])

    gold = f"{catalog}.{schema}"
    silver = f"{catalog}.silver"

    def _scalar(sql: str):
        return spark.sql(sql).collect()[0][0]

    table_counts = {
        table: _scalar(f"SELECT COUNT(*) FROM {gold}.{table}")
        for table in GOLD_TABLES
    }
    reconciliation = {
        "silver_studies_rows": _scalar(f"SELECT COUNT(*) FROM {silver}.studies"),
        "fact_rows": table_counts["fact_trials"],
        # Architecture §8: Gold status counts sum to the Silver row count.
        "status_count_sum": _scalar(
            f"SELECT COALESCE(SUM(trial_count), 0) FROM ("
            f"SELECT COUNT(*) AS trial_count FROM {gold}.fact_trials "
            f"GROUP BY overall_status)"
        ),
        "studies_with_condition": _scalar(
            f"SELECT COUNT(DISTINCT nct_id) FROM {silver}.conditions"
        ),
        "trend_trials_started": _scalar(
            f"SELECT COALESCE(SUM(trials_started), 0) "
            f"FROM {gold}.agg_recruitment_trend"
        ),
        "trend_excluded_year_only_or_missing": _scalar(
            f"SELECT COUNT(*) FROM {silver}.studies "
            f"WHERE start_date IS NULL "
            f"AND (start_date_precision IS NULL "
            f"OR start_date_precision <> 'month')"
        ),
        "lag_reported_trials": _scalar(
            f"SELECT COALESCE(SUM(trial_count), 0) "
            f"FROM {gold}.agg_results_reporting_lag"
        ),
        "median_reporting_lag_days": _scalar(
            f"SELECT percentile_approx(reporting_lag_days, 0.5) "
            f"FROM {gold}.fact_trials WHERE reporting_lag_days >= 0"
        ),
    }
    return {"table_counts": table_counts, "reconciliation": reconciliation}
