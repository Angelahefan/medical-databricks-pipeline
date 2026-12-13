"""Bronze table definition and append helper.

pyspark is imported lazily inside functions so unit tests can import this
module on a machine without Spark. Databricks provides pyspark at runtime.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from clinical_trials.parse import extract_last_update_post_date, extract_nct_id

BRONZE_TABLE = "studies_raw"

# landing_path is last so a DESCRIBE-first migration appending it to an
# existing table keeps column positions aligned with fresh DDL.
BRONZE_COLUMNS = (
    "nct_id",
    "last_update_post_date",
    "ingested_at",
    "source_page_token",
    "raw_json",
    "landing_path",
)


def bronze_table_name(catalog: str, schema: str = "bronze") -> str:
    return f"{catalog}.{schema}.{BRONZE_TABLE}"


def bronze_ddl(catalog: str, schema: str = "bronze") -> str:
    """CREATE TABLE IF NOT EXISTS for the append-only Bronze raw table."""
    return f"""
CREATE TABLE IF NOT EXISTS {bronze_table_name(catalog, schema)} (
    nct_id STRING,
    last_update_post_date STRING,
    ingested_at TIMESTAMP,
    source_page_token STRING,
    raw_json STRING,
    landing_path STRING
)
USING DELTA
COMMENT 'ClinicalTrials.gov API v2 raw studies, append-only, one row per study per fetch'
""".strip()


def ensure_bronze_table(spark, catalog: str, schema: str = "bronze") -> None:
    """Create the Bronze table if missing; add any missing columns.

    Databricks Spark rejects ``ALTER TABLE ... ADD COLUMN IF NOT EXISTS``
    (ASX lesson, 2026-12-10), so column migration is DESCRIBE-first and
    plain ADD COLUMN only for columns that are actually absent.
    """
    spark.sql(bronze_ddl(catalog, schema))
    existing = {
        row[0] for row in spark.sql(f"DESCRIBE {bronze_table_name(catalog, schema)}").collect()
    }
    column_types = {
        "nct_id": "STRING",
        "last_update_post_date": "STRING",
        "ingested_at": "TIMESTAMP",
        "source_page_token": "STRING",
        "raw_json": "STRING",
        "landing_path": "STRING",
    }
    for column in BRONZE_COLUMNS:
        if column not in existing:
            spark.sql(
                f"ALTER TABLE {bronze_table_name(catalog, schema)} "
                f"ADD COLUMN {column} {column_types[column]}"
            )


def studies_to_bronze_rows(
    studies: list[dict],
    *,
    page_token: str | None,
    landing_path: str | None = None,
    ingested_at: datetime | None = None,
) -> list[dict]:
    """Map raw study dicts to Bronze rows (pure; unit-testable)."""
    stamp = ingested_at or datetime.now(timezone.utc)
    return [
        {
            "nct_id": extract_nct_id(study),
            "last_update_post_date": extract_last_update_post_date(study),
            "ingested_at": stamp,
            "source_page_token": page_token,
            "raw_json": json.dumps(study, ensure_ascii=False),
            "landing_path": landing_path,
        }
        for study in studies
    ]


def append_bronze_page(
    spark,
    studies: list[dict],
    *,
    catalog: str,
    schema: str = "bronze",
    page_token: str | None,
    landing_path: str | None = None,
    ingested_at: datetime | None = None,
) -> int:
    """Append one API page to Bronze with an explicit schema. Returns rows."""
    from pyspark.sql import Row
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    rows = studies_to_bronze_rows(
        studies, page_token=page_token, landing_path=landing_path, ingested_at=ingested_at
    )
    if not rows:
        return 0
    explicit_schema = StructType(
        [
            StructField("nct_id", StringType(), True),
            StructField("last_update_post_date", StringType(), True),
            StructField("ingested_at", TimestampType(), True),
            StructField("source_page_token", StringType(), True),
            StructField("raw_json", StringType(), True),
            StructField("landing_path", StringType(), True),
        ]
    )
    frame = spark.createDataFrame([Row(**row) for row in rows], schema=explicit_schema)
    frame.write.mode("append").saveAsTable(bronze_table_name(catalog, schema))
    return len(rows)
