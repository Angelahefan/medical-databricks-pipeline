"""Ops tables: pipeline_runs, watermarks, run logging, exit helper.

pyspark imports are lazy so unit tests import this module without Spark.
Quarantine DDL lives in silver.py (Step 4); dq_results / alerts arrive
with Step 6.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

WATERMARK_KEY = "clinicaltrials_last_update"


def exit_with_code(code: int) -> None:
    """Exit correctly in both script and Databricks notebook execution.

    Success (code 0) always returns normally: a plain script then exits 0
    implicitly, and Databricks treats SystemExit(0) as a failed run — the
    ct_full_load_once job (2026-12-13) completed all 616 pages, advanced
    the watermark, then was marked Failed/RunExecutionError because the
    job notebook frame carried ``__file__`` and this helper raised
    SystemExit(0). Failure raises SystemExit as a script, RuntimeError
    under Databricks exec() notebook execution (no ``__file__``), which
    the Jobs UI surfaces as a failed run either way.
    """
    if code == 0:
        return
    import inspect

    # A plain script has a __main__ frame with __file__; Databricks exec()
    # notebook execution has a __main__ frame without __file__.
    running_as_script = any(
        frame.frame.f_globals.get("__name__") == "__main__"
        and frame.frame.f_globals.get("__file__")
        for frame in inspect.stack()
    )
    if running_as_script:
        raise SystemExit(code)
    raise RuntimeError(f"pipeline failed with exit code {code}")


def pipeline_runs_ddl(catalog: str, schema: str = "ops") -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.pipeline_runs (
    run_id STRING,
    job_name STRING,
    mode STRING,
    status STRING,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    pages_fetched BIGINT,
    rows_written BIGINT,
    total_count BIGINT,
    source_data_timestamp STRING,
    watermark_before STRING,
    watermark_after STRING,
    error STRING,
    landing_base_path STRING,
    landing_files BIGINT
)
USING DELTA
COMMENT 'One row per pipeline run (ingestion, silver, gold, dq)'
""".strip()


def watermarks_ddl(catalog: str, schema: str = "ops") -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.watermarks (
    watermark_key STRING,
    watermark_value STRING,
    updated_at TIMESTAMP
)
USING DELTA
COMMENT 'Incremental-load watermarks; clinicaltrials_last_update is an ISO date'
""".strip()


# Columns added after the first DDL; migrated DESCRIBE-first because
# Databricks Spark rejects ALTER TABLE ... ADD COLUMN IF NOT EXISTS.
PIPELINE_RUNS_EXTRA_COLUMNS = {
    "landing_base_path": "STRING",
    "landing_files": "BIGINT",
}


def ensure_ops_tables(spark, catalog: str, schema: str = "ops") -> None:
    spark.sql(pipeline_runs_ddl(catalog, schema))
    spark.sql(watermarks_ddl(catalog, schema))
    existing = {
        row[0] for row in spark.sql(f"DESCRIBE {catalog}.{schema}.pipeline_runs").collect()
    }
    for column, column_type in PIPELINE_RUNS_EXTRA_COLUMNS.items():
        if column not in existing:
            spark.sql(
                f"ALTER TABLE {catalog}.{schema}.pipeline_runs "
                f"ADD COLUMN {column} {column_type}"
            )


def _sql_string(value: str | None) -> str:
    if value is None:
        return "NULL"
    return "'" + value.replace("'", "''") + "'"


def read_watermark(spark, catalog: str, key: str = WATERMARK_KEY, schema: str = "ops"):
    """Return the stored watermark value, or None if never set."""
    rows = spark.sql(
        f"SELECT watermark_value FROM {catalog}.{schema}.watermarks "
        f"WHERE watermark_key = {_sql_string(key)}"
    ).collect()
    if not rows:
        return None
    return rows[0][0]


def write_watermark(
    spark, catalog: str, value: str, key: str = WATERMARK_KEY, schema: str = "ops"
) -> None:
    """Upsert a watermark via MERGE (Delta enforces no logical PK for us)."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(
        f"""
MERGE INTO {catalog}.{schema}.watermarks AS target
USING (SELECT {_sql_string(key)} AS watermark_key,
              {_sql_string(value)} AS watermark_value,
              TIMESTAMP {_sql_string(now)} AS updated_at) AS source
ON target.watermark_key = source.watermark_key
WHEN MATCHED THEN UPDATE SET
    watermark_value = source.watermark_value,
    updated_at = source.updated_at
WHEN NOT MATCHED THEN INSERT (watermark_key, watermark_value, updated_at)
    VALUES (source.watermark_key, source.watermark_value, source.updated_at)
""".strip()
    )


def new_run_id() -> str:
    return uuid.uuid4().hex


def log_run(
    spark,
    catalog: str,
    *,
    run_id: str,
    job_name: str,
    mode: str,
    status: str,
    started_at: datetime,
    finished_at: datetime | None = None,
    pages_fetched: int = 0,
    rows_written: int = 0,
    total_count: int | None = None,
    source_data_timestamp: str | None = None,
    watermark_before: str | None = None,
    watermark_after: str | None = None,
    landing_base_path: str | None = None,
    landing_files: int = 0,
    error: str | None = None,
    schema: str = "ops",
) -> None:
    """Append one pipeline_runs row."""
    from pyspark.sql import Row
    from pyspark.sql.types import (
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    explicit_schema = StructType(
        [
            StructField("run_id", StringType(), True),
            StructField("job_name", StringType(), True),
            StructField("mode", StringType(), True),
            StructField("status", StringType(), True),
            StructField("started_at", TimestampType(), True),
            StructField("finished_at", TimestampType(), True),
            StructField("pages_fetched", LongType(), True),
            StructField("rows_written", LongType(), True),
            StructField("total_count", LongType(), True),
            StructField("source_data_timestamp", StringType(), True),
            StructField("watermark_before", StringType(), True),
            StructField("watermark_after", StringType(), True),
            StructField("error", StringType(), True),
            StructField("landing_base_path", StringType(), True),
            StructField("landing_files", LongType(), True),
        ]
    )
    row = Row(
        run_id=run_id,
        job_name=job_name,
        mode=mode,
        status=status,
        started_at=started_at,
        finished_at=finished_at or datetime.now(timezone.utc),
        pages_fetched=pages_fetched,
        rows_written=rows_written,
        total_count=total_count,
        source_data_timestamp=source_data_timestamp,
        watermark_before=watermark_before,
        watermark_after=watermark_after,
        # Row field order must match explicit_schema exactly: Spark
        # maps Row values positionally, so error/landing_* order here
        # is load-bearing (2026-12-14 DQ run: error string landed in
        # landing_files BIGINT -> ArrowInvalid).
        error=error,
        landing_base_path=landing_base_path,
        landing_files=landing_files,
    )
    spark.createDataFrame([row], schema=explicit_schema).write.mode("append").saveAsTable(
        f"{catalog}.{schema}.pipeline_runs"
    )
