"""AI search cohort table: gold.trial_search (MVP plan Step 2).

Builds one row per diabetes/Alzheimer's cohort trial with composed
chunk_text, filter columns and an embedding from Databricks Foundation
Models via ai_query. Incremental: content_hash covers chunk text and
filter fields, so only new/changed rows are re-embedded; rows that
leave the cohort are deleted. A Parquet snapshot is exported to a
Unity Catalog volume for the Databricks App to load into memory.

pyspark is not imported here; SQL is generated as strings and executed
by the notebook's Spark session, so unit tests run without Spark.
"""

from __future__ import annotations

import hashlib

EMBEDDING_MODEL = "databricks-qwen3-embedding-0-6b"
LLM_MODEL = "databricks-gpt-oss-20b"
SNAPSHOT_VOLUME = "trial_search_snapshot"
SNAPSHOT_FILE = "trial_search.parquet"
# ~400 tokens at ~4 chars/token; summary is last and truncated first.
CHUNK_CHAR_CAP = 1600

TRIAL_SEARCH_COLUMNS = (
    "nct_id",
    "brief_title",
    "cohorts",
    "chunk_text",
    "embedding",
    "phase",
    "overall_status",
    "countries",
    "min_age_years",
    "max_age_years",
    "sex",
    "content_hash",
)


def cohort_for_conditions(conditions: list[str]) -> list[str]:
    """Cohorts a trial belongs to, from its condition names.

    Diabetes includes prediabetes (Angela, 2026-12-17) but excludes
    diabetes insipidus, which is a different disease. A condition that
    is only insipidus does not qualify; a trial listing both a real
    diabetes condition and insipidus still qualifies via the former.
    """
    cohorts = []
    lowered = [c.lower() for c in conditions if c]
    if any("diabetes" in c and "insipidus" not in c for c in lowered):
        cohorts.append("diabetes")
    if any("alzheimer" in c for c in lowered):
        cohorts.append("alzheimer")
    return cohorts


def compose_chunk_text(
    *,
    brief_title: str | None,
    conditions: list[str],
    interventions: list[str],
    phase: str | None,
    overall_status: str | None,
    countries: list[str],
    min_age_years: float | None,
    max_age_years: float | None,
    sex: str | None,
    brief_summary: str | None,
) -> str:
    """One composed document per trial; summary last, truncated to cap."""
    parts = []
    if brief_title:
        parts.append(f"Title: {brief_title}")
    if conditions:
        parts.append("Conditions: " + "; ".join(conditions))
    if interventions:
        parts.append("Interventions: " + "; ".join(interventions))
    if phase:
        parts.append(f"Phase: {phase}")
    if overall_status:
        parts.append(f"Status: {overall_status}")
    if countries:
        parts.append("Countries: " + "; ".join(countries))
    eligibility = []
    if min_age_years is not None:
        eligibility.append(f"minimum age {min_age_years:g} years")
    if max_age_years is not None:
        eligibility.append(f"maximum age {max_age_years:g} years")
    if sex:
        eligibility.append(f"sex {sex}")
    if eligibility:
        parts.append("Eligibility: " + ", ".join(eligibility))
    head = "\n".join(parts)
    if brief_summary:
        room = CHUNK_CHAR_CAP - len(head) - len("\nSummary: ")
        if room > 0:
            return head + "\nSummary: " + brief_summary[:room]
    return head[:CHUNK_CHAR_CAP]


def content_hash(chunk_text: str, filter_fields: dict) -> str:
    """Hash over chunk text + filter fields (re-embed trigger)."""
    payload = chunk_text + "|" + "|".join(
        f"{k}={filter_fields[k]!r}" for k in sorted(filter_fields)
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def trial_search_ddl(catalog: str, schema: str = "gold") -> str:
    # phase STRING matches silver.studies / gold.fact_trials exactly
    # (e.g. 'PHASE2', 'PHASE1/PHASE2').
    return f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.trial_search (
    nct_id STRING,
    brief_title STRING,
    cohorts ARRAY<STRING>,
    chunk_text STRING,
    embedding ARRAY<FLOAT>,
    phase STRING,
    overall_status STRING,
    countries ARRAY<STRING>,
    min_age_years DOUBLE,
    max_age_years DOUBLE,
    sex STRING,
    content_hash STRING
)
USING DELTA
COMMENT 'AI search cohort: diabetes/Alzheimer, one row per trial'
""".strip()


def snapshot_volume_ddl(catalog: str, schema: str = "gold") -> str:
    return f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.{SNAPSHOT_VOLUME}"


def snapshot_path(catalog: str, schema: str = "gold") -> str:
    return f"/Volumes/{catalog}/{schema}/{SNAPSHOT_VOLUME}/{SNAPSHOT_FILE}"


def cohort_staging_sql(catalog: str) -> str:
    """Temp view: cohort trials with composed text, filters and hash.

    Cohort rule mirrors cohort_for_conditions(): a condition containing
    'diabetes' but not 'insipidus' (prediabetes therefore counts), or
    containing 'alzheimer'. Chunk composition mirrors
    compose_chunk_text(); summary truncated so total stays ~1600 chars.
    """
    return f"""
CREATE OR REPLACE TEMP VIEW trial_search_staging AS
WITH cond AS (
    SELECT nct_id,
           collect_set(condition) AS conditions,
           collect_set(CASE
               WHEN lower(condition) LIKE '%diabetes%'
                    AND lower(condition) NOT LIKE '%insipidus%'
                   THEN 'diabetes'
               WHEN lower(condition) LIKE '%alzheimer%' THEN 'alzheimer'
           END) AS cohorts_raw
    FROM {catalog}.silver.conditions
    GROUP BY nct_id
),
cohort AS (
    SELECT nct_id, conditions,
           filter(cohorts_raw, c -> c IS NOT NULL) AS cohorts
    FROM cond
    WHERE size(filter(cohorts_raw, c -> c IS NOT NULL)) > 0
),
interv AS (
    SELECT nct_id, collect_set(intervention_name) AS interventions
    FROM {catalog}.silver.interventions GROUP BY nct_id
),
fac AS (
    SELECT nct_id, collect_set(country) AS countries
    FROM {catalog}.silver.facilities
    WHERE country IS NOT NULL GROUP BY nct_id
),
composed AS (
    SELECT
        s.nct_id,
        s.brief_title,
        c.cohorts,
        concat_ws('\\n',
            concat('Title: ', coalesce(s.brief_title, '')),
            concat('Conditions: ', array_join(sort_array(c.conditions), '; ')),
            concat('Interventions: ',
                   array_join(sort_array(coalesce(i.interventions, array())), '; ')),
            concat('Phase: ', coalesce(s.phase, '')),
            concat('Status: ', coalesce(s.overall_status, '')),
            concat('Countries: ',
                   array_join(sort_array(coalesce(f.countries, array())), '; ')),
            concat('Eligibility: minimum age ',
                   coalesce(cast(s.min_age_years AS STRING), 'none'),
                   ' years, maximum age ',
                   coalesce(cast(s.max_age_years AS STRING), 'none'),
                   ' years, sex ', coalesce(s.sex, 'ALL'))
        ) AS head_text,
        s.brief_summary,
        s.phase,
        s.overall_status,
        coalesce(f.countries, array()) AS countries,
        s.min_age_years,
        s.max_age_years,
        s.sex
    FROM cohort c
    JOIN {catalog}.silver.studies s ON s.nct_id = c.nct_id
    LEFT JOIN interv i ON i.nct_id = c.nct_id
    LEFT JOIN fac f ON f.nct_id = c.nct_id
)
SELECT
    nct_id, brief_title, cohorts,
    CASE WHEN brief_summary IS NULL THEN head_text
         ELSE concat(head_text, '\\nSummary: ',
                     substring(brief_summary, 1,
                               greatest(0, {CHUNK_CHAR_CAP} - length(head_text) - 10)))
    END AS chunk_text,
    phase, overall_status, countries, min_age_years, max_age_years, sex,
    sha2(concat_ws('|',
        CASE WHEN brief_summary IS NULL THEN head_text
             ELSE concat(head_text, '\\nSummary: ',
                         substring(brief_summary, 1,
                                   greatest(0, {CHUNK_CHAR_CAP} - length(head_text) - 10)))
        END,
        coalesce(phase, ''), coalesce(overall_status, ''),
        array_join(sort_array(countries), ','),
        coalesce(cast(min_age_years AS STRING), ''),
        coalesce(cast(max_age_years AS STRING), ''),
        coalesce(sex, ''), array_join(sort_array(cohorts), ',')
    ), 256) AS content_hash
FROM composed
""".strip()


def changed_rows_sql(catalog: str, schema: str = "gold") -> str:
    """Staging rows that are new or whose content_hash changed."""
    return f"""
SELECT st.*
FROM trial_search_staging st
LEFT JOIN {catalog}.{schema}.trial_search ts ON ts.nct_id = st.nct_id
WHERE ts.nct_id IS NULL OR ts.content_hash <> st.content_hash
   OR ts.embedding IS NULL
""".strip()


def merge_sql(catalog: str, schema: str = "gold") -> str:
    """MERGE embedded changed rows (temp view trial_search_embedded)."""
    return f"""
MERGE INTO {catalog}.{schema}.trial_search AS ts
USING trial_search_embedded AS src
ON ts.nct_id = src.nct_id
WHEN MATCHED THEN UPDATE SET
    brief_title = src.brief_title, cohorts = src.cohorts,
    chunk_text = src.chunk_text, embedding = src.embedding,
    phase = src.phase, overall_status = src.overall_status,
    countries = src.countries, min_age_years = src.min_age_years,
    max_age_years = src.max_age_years, sex = src.sex,
    content_hash = src.content_hash
WHEN NOT MATCHED THEN INSERT
    (nct_id, brief_title, cohorts, chunk_text, embedding, phase,
     overall_status, countries, min_age_years, max_age_years, sex,
     content_hash)
VALUES
    (src.nct_id, src.brief_title, src.cohorts, src.chunk_text,
     src.embedding, src.phase, src.overall_status, src.countries,
     src.min_age_years, src.max_age_years, src.sex, src.content_hash)
""".strip()


def delete_left_cohort_sql(catalog: str, schema: str = "gold") -> str:
    return f"""
DELETE FROM {catalog}.{schema}.trial_search
WHERE nct_id NOT IN (SELECT nct_id FROM trial_search_staging)
""".strip()


def run_embed_trials(spark, catalog: str, schema: str = "gold") -> dict:
    """Daily embed task: stage cohort, embed changed, merge, prune, export.

    Returns counts; a second run with no source changes embeds 0 rows
    (plan acceptance criterion).
    """
    from datetime import date

    spark.sql(trial_search_ddl(catalog, schema))
    spark.sql(snapshot_volume_ddl(catalog, schema))
    spark.sql(cohort_staging_sql(catalog))
    cohort_rows = spark.sql("SELECT COUNT(*) FROM trial_search_staging").collect()[0][0]

    changed = spark.sql(changed_rows_sql(catalog, schema))
    changed_count = changed.count()
    if changed_count:
        changed.createOrReplaceTempView("trial_search_changed")
        spark.sql(
            f"""
            CREATE OR REPLACE TEMP VIEW trial_search_embedded AS
            SELECT *, CAST(ai_query('{EMBEDDING_MODEL}', chunk_text)
                           AS ARRAY<FLOAT>) AS embedding
            FROM trial_search_changed
            """
        )
        spark.sql(merge_sql(catalog, schema))

    spark.sql(delete_left_cohort_sql(catalog, schema))
    total = spark.sql(
        f"SELECT COUNT(*) FROM {catalog}.{schema}.trial_search"
    ).collect()[0][0]

    snapshot_date = date.today().isoformat()
    (
        spark.sql(
            f"SELECT *, DATE '{snapshot_date}' AS snapshot_date "
            f"FROM {catalog}.{schema}.trial_search"
        )
        .write.mode("overwrite")
        .parquet(snapshot_path(catalog, schema))
    )
    return {
        "cohort_rows": cohort_rows,
        "embedded_rows": changed_count,
        "trial_search_rows": total,
        "snapshot_date": snapshot_date,
        "snapshot_path": snapshot_path(catalog, schema),
    }
