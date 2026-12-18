"""Silver layer: dedup Bronze, flatten studies + bridges, quarantine bad rows.

Design (architecture §4.3, §6, §7; corrected 2026-12-14):

- **Dedup before MERGE.** Bronze is append-only and holds duplicate rows
  per study (boundary-day re-fetch, reruns, the 2026-12-13 full-load task
  retry appended everything twice: 1,236,495 rows / 615,845 distinct
  ``nct_id``). Delta MERGE *errors* when the source has multiple rows for
  one target key, so Bronze is first collapsed to one row per ``nct_id``
  (latest ``last_update_post_date`` wins, Bronze ``ingested_at`` breaks
  ties), and only that deduped set is merged into ``silver.studies``.
- **Bridges are fully rebuilt** from the same deduped, validated set each
  run (``INSERT OVERWRITE`` + ``SELECT DISTINCT``) instead of
  delete-then-insert per changed study. At ~615k studies a rebuild takes
  minutes, is idempotent, and cannot leave orphan or duplicate bridge
  rows. Revisit if Silver ever goes incremental-only.
- **Quarantine** holds the current bad set (overwritten each run, so a
  rerun does not duplicate quarantine rows): invalid ``nct_id`` or an
  ``overall_status`` outside the known ClinicalTrials.gov enum, each with
  a human-readable reason. Partial dates are never quarantined (§6).
- Partial dates keep raw string + parsed DATE (NULL unless a complete
  valid ``yyyy-MM-dd``) + precision, mirroring
  :func:`clinical_trials.parse.parse_partial_date`.

Pure helpers (flatten / bridge rows / quarantine reason / dedup choice)
are unit-testable without Spark; the Spark SQL below mirrors them with
``get_json_object`` / ``from_json`` so 615k raw JSON rows never collect to
the driver. pyspark is only touched through the ``spark`` session passed
in, so this module imports without Spark installed.
"""

from __future__ import annotations

import re

from clinical_trials.parse import is_valid_nct_id, parse_partial_date

# ClinicalTrials.gov overallStatus enum (API v2). Anything else quarantines
# (architecture §7) rather than silently entering Silver.
KNOWN_OVERALL_STATUSES = (
    "ACTIVE_NOT_RECRUITING",
    "APPROVED_FOR_MARKETING",
    "AVAILABLE",
    "COMPLETED",
    "ENROLLING_BY_INVITATION",
    "INVESTIGATIONAL",
    "NO_LONGER_AVAILABLE",
    "NOT_YET_RECRUITING",
    "RECRUITING",
    "SUSPENDED",
    "TEMPORARILY_NOT_AVAILABLE",
    "TERMINATED",
    "UNKNOWN",
    "WITHDRAWN",
    "WITHHELD",
)

BRIDGE_TABLES = (
    "conditions",
    "interventions",
    "sponsors",
    "facilities",
    "outcomes",
    "adverse_events",
)

# ---------------------------------------------------------------------------
# Pure helpers (mirror the Spark SQL; unit-tested)
# ---------------------------------------------------------------------------


def _dig(study: dict, *keys: str):
    node = study
    for key in keys:
        if not isinstance(node, dict):
            return None
        node = node.get(key)
    return node


def _text(value) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


# ClinicalTrials.gov eligibility ages look like "65 Years", "6 Months",
# "N/A" (no limit). Convert to numeric years for age filtering in the
# AI search layer; unknown formats become NULL and are counted.
_AGE_RE = re.compile(
    r"^(\d+(?:\.\d+)?)\s+(year|month|week|day|hour|minute)s?$", re.IGNORECASE
)
_AGE_DIVISORS = {
    "year": 1.0,
    "month": 12.0,
    "week": 365.25 / 7,
    "day": 365.25,
    "hour": 365.25 * 24,
    "minute": 365.25 * 24 * 60,
}


def parse_age_years(value) -> float | None:
    """Eligibility age string -> years as float; None if absent/N/A/unknown."""
    text = _text(value)
    if text is None or text.upper() == "N/A":
        return None
    match = _AGE_RE.match(text)
    if not match:
        return None
    return float(match.group(1)) / _AGE_DIVISORS[match.group(2).lower()]


def age_format_unknown(value) -> bool:
    """True when an age value is present but not a recognised format.

    Absent values and "N/A" (no limit) are not unknown. Mirrors the
    unknown-age counts in run_silver.
    """
    text = _text(value)
    if text is None or text.upper() == "N/A":
        return False
    return _AGE_RE.match(text) is None


def quarantine_reason(nct_id: str | None, overall_status: str | None) -> str | None:
    """Human-readable rejection reason, or None if the row may enter Silver."""
    if not is_valid_nct_id(nct_id):
        return f"invalid nct_id: {nct_id!r} (expected NCT + 8 digits)"
    if overall_status not in KNOWN_OVERALL_STATUSES:
        return f"unknown overall_status: {overall_status!r}"
    return None


def dedup_sort_key(row: dict) -> tuple[str, str]:
    """Ordering key for latest-wins dedup: update date, then ingestion time.

    ISO date strings sort lexicographically; partial dates (``yyyy``,
    ``yyyy-MM``) sort before fuller dates in the same period, which is the
    conservative choice. ``ingested_at`` is compared as an ISO string.
    """
    return (row.get("last_update_post_date") or "", str(row.get("ingested_at") or ""))


def pick_latest(rows: list[dict]) -> dict | None:
    """The winning Bronze row for one nct_id (mirrors the Spark window)."""
    if not rows:
        return None
    return max(rows, key=dedup_sort_key)


def _date_triple(study: dict, module_key: str) -> tuple[str | None, object, str | None]:
    raw = _text(_dig(study, "protocolSection", "statusModule", module_key, "date"))
    return parse_partial_date(raw)


def flatten_study(study: dict) -> dict:
    """Core silver.studies fields from one raw study dict (pure)."""
    protocol = study.get("protocolSection") or {}
    identification = protocol.get("identificationModule") or {}
    status = protocol.get("statusModule") or {}
    design = protocol.get("designModule") or {}
    enrollment_info = design.get("enrollmentInfo") or {}
    phases = design.get("phases") or []
    start_raw, start_date, start_precision = _date_triple(study, "startDateStruct")
    completion_raw, completion_date, completion_precision = _date_triple(
        study, "completionDateStruct"
    )
    results_raw, results_date, results_precision = _date_triple(
        study, "resultsFirstPostDateStruct"
    )
    update_raw, update_date, update_precision = _date_triple(
        study, "lastUpdatePostDateStruct"
    )
    enrollment = enrollment_info.get("count")
    description = protocol.get("descriptionModule") or {}
    eligibility = protocol.get("eligibilityModule") or {}
    return {
        "nct_id": _text(identification.get("nctId")),
        "brief_title": _text(identification.get("briefTitle")),
        "official_title": _text(identification.get("officialTitle")),
        "overall_status": _text(status.get("overallStatus")),
        "phase": "/".join(p for p in phases if isinstance(p, str)) or None,
        "study_type": _text(design.get("studyType")),
        "enrollment": enrollment if isinstance(enrollment, int) else None,
        "enrollment_type": _text(enrollment_info.get("type")),
        "start_date_raw": start_raw,
        "start_date": start_date,
        "start_date_precision": start_precision,
        "completion_date_raw": completion_raw,
        "completion_date": completion_date,
        "completion_date_precision": completion_precision,
        "results_first_post_date_raw": results_raw,
        "results_first_post_date": results_date,
        "results_first_post_date_precision": results_precision,
        "last_update_post_date_raw": update_raw,
        "last_update_post_date": update_date,
        "last_update_post_date_precision": update_precision,
        "has_results": isinstance(study.get("resultsSection"), dict),
        "brief_summary": _text(description.get("briefSummary")),
        "min_age_years": parse_age_years(eligibility.get("minimumAge")),
        "max_age_years": parse_age_years(eligibility.get("maximumAge")),
        "sex": _text(eligibility.get("sex")),
    }


def bridge_rows(study: dict) -> dict[str, list[dict]]:
    """Bridge-table rows for one study, keyed by bridge table name (pure)."""
    nct_id = _text(_dig(study, "protocolSection", "identificationModule", "nctId"))
    protocol = study.get("protocolSection") or {}

    conditions = _dig(protocol, "conditionsModule", "conditions") or []
    interventions = _dig(protocol, "armsInterventionsModule", "interventions") or []
    sponsor_module = protocol.get("sponsorCollaboratorsModule") or {}
    locations = _dig(protocol, "contactsLocationsModule", "locations") or []
    outcomes_module = protocol.get("outcomesModule") or {}
    adverse_module = _dig(study, "resultsSection", "adverseEventsModule") or {}

    sponsors = []
    lead = sponsor_module.get("leadSponsor") or {}
    if _text(lead.get("name")):
        sponsors.append(
            {
                "nct_id": nct_id,
                "sponsor_name": _text(lead.get("name")),
                "sponsor_class": _text(lead.get("class")),
                "role": "lead",
            }
        )
    for collaborator in sponsor_module.get("collaborators") or []:
        if isinstance(collaborator, dict) and _text(collaborator.get("name")):
            sponsors.append(
                {
                    "nct_id": nct_id,
                    "sponsor_name": _text(collaborator.get("name")),
                    "sponsor_class": _text(collaborator.get("class")),
                    "role": "collaborator",
                }
            )

    outcomes = []
    for outcome_type, key in (
        ("primary", "primaryOutcomes"),
        ("secondary", "secondaryOutcomes"),
    ):
        for outcome in outcomes_module.get(key) or []:
            if isinstance(outcome, dict) and _text(outcome.get("measure")):
                outcomes.append(
                    {
                        "nct_id": nct_id,
                        "outcome_type": outcome_type,
                        "measure": _text(outcome.get("measure")),
                    }
                )

    adverse_events = []
    for event_type, key in (("serious", "seriousEvents"), ("other", "otherEvents")):
        for event in adverse_module.get(key) or []:
            if isinstance(event, dict) and _text(event.get("term")):
                adverse_events.append(
                    {
                        "nct_id": nct_id,
                        "event_type": event_type,
                        "term": _text(event.get("term")),
                        "organ_system": _text(event.get("organSystem")),
                        "source_vocabulary": _text(event.get("sourceVocabulary")),
                        "assessment_type": _text(event.get("assessmentType")),
                    }
                )

    return {
        "conditions": [
            {"nct_id": nct_id, "condition": _text(c)}
            for c in conditions
            if _text(c)
        ],
        "interventions": [
            {
                "nct_id": nct_id,
                "intervention_type": _text(item.get("type")),
                "intervention_name": _text(item.get("name")),
            }
            for item in interventions
            if isinstance(item, dict) and _text(item.get("name"))
        ],
        "sponsors": sponsors,
        "facilities": [
            {
                "nct_id": nct_id,
                "facility_name": _text(loc.get("facility")),
                "city": _text(loc.get("city")),
                "state": _text(loc.get("state")),
                "country": _text(loc.get("country")),
            }
            for loc in locations
            if isinstance(loc, dict)
            and (_text(loc.get("facility")) or _text(loc.get("country")))
        ],
        "outcomes": outcomes,
        "adverse_events": adverse_events,
    }


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

STUDIES_COLUMNS = (
    "nct_id",
    "brief_title",
    "official_title",
    "overall_status",
    "phase",
    "study_type",
    "enrollment",
    "enrollment_type",
    "start_date_raw",
    "start_date",
    "start_date_precision",
    "completion_date_raw",
    "completion_date",
    "completion_date_precision",
    "results_first_post_date_raw",
    "results_first_post_date",
    "results_first_post_date_precision",
    "last_update_post_date_raw",
    "last_update_post_date",
    "last_update_post_date_precision",
    "has_results",
    "brief_summary",
    "min_age_years",
    "max_age_years",
    "sex",
    "bronze_ingested_at",
    "silver_updated_at",
)


def silver_ddl(catalog: str, schema: str = "silver") -> list[str]:
    """CREATE TABLE IF NOT EXISTS for silver.studies + the six bridges."""
    prefix = f"{catalog}.{schema}"
    return [
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.studies (
    nct_id STRING,
    brief_title STRING,
    official_title STRING,
    overall_status STRING,
    phase STRING,
    study_type STRING,
    enrollment BIGINT,
    enrollment_type STRING,
    start_date_raw STRING,
    start_date DATE,
    start_date_precision STRING,
    completion_date_raw STRING,
    completion_date DATE,
    completion_date_precision STRING,
    results_first_post_date_raw STRING,
    results_first_post_date DATE,
    results_first_post_date_precision STRING,
    last_update_post_date_raw STRING,
    last_update_post_date DATE,
    last_update_post_date_precision STRING,
    has_results BOOLEAN,
    brief_summary STRING,
    min_age_years DOUBLE,
    max_age_years DOUBLE,
    sex STRING,
    bronze_ingested_at TIMESTAMP,
    silver_updated_at TIMESTAMP
)
USING DELTA
COMMENT 'ClinicalTrials.gov current-state studies, one row per nct_id, MERGE latest-wins'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.conditions (
    nct_id STRING,
    condition STRING
)
USING DELTA
COMMENT 'Study conditions flattened from conditionsModule.conditions'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.interventions (
    nct_id STRING,
    intervention_type STRING,
    intervention_name STRING
)
USING DELTA
COMMENT 'Study interventions flattened from armsInterventionsModule.interventions'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.sponsors (
    nct_id STRING,
    sponsor_name STRING,
    sponsor_class STRING,
    role STRING
)
USING DELTA
COMMENT 'Lead sponsor and collaborators; role is lead or collaborator'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.facilities (
    nct_id STRING,
    facility_name STRING,
    city STRING,
    state STRING,
    country STRING
)
USING DELTA
COMMENT 'Study locations flattened from contactsLocationsModule.locations'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.outcomes (
    nct_id STRING,
    outcome_type STRING,
    measure STRING
)
USING DELTA
COMMENT 'Primary and secondary outcome measures; outcome_type is primary or secondary'
""".strip(),
        f"""
CREATE TABLE IF NOT EXISTS {prefix}.adverse_events (
    nct_id STRING,
    event_type STRING,
    term STRING,
    organ_system STRING,
    source_vocabulary STRING,
    assessment_type STRING
)
USING DELTA
COMMENT 'Serious and other adverse events from resultsSection; event_type is serious or other'
""".strip(),
    ]


AI_COLUMNS = {
    "brief_summary": "STRING",
    "min_age_years": "DOUBLE",
    "max_age_years": "DOUBLE",
    "sex": "STRING",
}


def silver_migration_ddl(
    catalog: str, schema: str = "silver", existing: set | None = None
) -> list[str]:
    """ALTER TABLE for columns added after silver.studies already existed.

    Serverless Spark SQL does not support ADD COLUMNS IF NOT EXISTS
    (PARSE_SYNTAX_ERROR 2026-12-18), so callers pass existing columns and
    only missing ones are added.
    """
    missing = {k: v for k, v in AI_COLUMNS.items() if existing is None or k not in existing}
    if not missing:
        return []
    cols = ",\n    ".join(f"{k} {v}" for k, v in missing.items())
    return [f"ALTER TABLE {catalog}.{schema}.studies\nADD COLUMNS (\n    {cols}\n)"]


def quarantine_ddl(catalog: str, schema: str = "ops") -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.quarantine (
    nct_id STRING,
    source STRING,
    reason STRING,
    raw_json STRING,
    bronze_ingested_at TIMESTAMP,
    run_id STRING,
    quarantined_at TIMESTAMP
)
USING DELTA
COMMENT 'Rows rejected by Silver DQ with a reason; current bad set, overwritten each run'
""".strip()


def ensure_silver_tables(spark, catalog: str, schema: str = "silver") -> None:
    for statement in silver_ddl(catalog, schema):
        spark.sql(statement)
    existing = set(spark.table(f"{catalog}.{schema}.studies").columns)
    for statement in silver_migration_ddl(catalog, schema, existing):
        spark.sql(statement)
    spark.sql(quarantine_ddl(catalog))


# ---------------------------------------------------------------------------
# Spark transform (mirrors the pure helpers above)
# ---------------------------------------------------------------------------


def _json_text(path: str) -> str:
    return f"NULLIF(TRIM(get_json_object(raw_json, '{path}')), '')"


def _age_years_sql(raw_expr: str) -> str:
    """Eligibility age string -> numeric years SQL (mirrors parse_age_years).

    Unknown formats and "N/A" yield NULL; run_silver counts unknowns.
    """
    lowered = f"LOWER(TRIM({raw_expr}))"
    pattern = r"'^([0-9]+(\.[0-9]+)?)[[:space:]]+(year|month|week|day|hour|minute)s?$'"
    amount = f"try_cast(regexp_extract({lowered}, {pattern}, 1) AS DOUBLE)"
    unit = f"regexp_extract({lowered}, {pattern}, 3)"
    return f"""CASE {unit}
            WHEN 'year' THEN {amount}
            WHEN 'month' THEN {amount} / 12.0
            WHEN 'week' THEN {amount} / (365.25 / 7)
            WHEN 'day' THEN {amount} / 365.25
            WHEN 'hour' THEN {amount} / (365.25 * 24)
            WHEN 'minute' THEN {amount} / (365.25 * 24 * 60)
        END"""


def _age_unknown_sql(raw_expr: str) -> str:
    """1 when an age value is present but unparseable (mirrors age_format_unknown)."""
    pattern = r"'^[0-9]+(\.[0-9]+)?[[:space:]]+(year|month|week|day|hour|minute)s?$'"
    return (
        f"CASE WHEN {raw_expr} IS NOT NULL AND UPPER(TRIM({raw_expr})) <> 'N/A' "
        f"AND LOWER(TRIM({raw_expr})) NOT RLIKE {pattern} THEN 1 ELSE 0 END"
    )


def _date_columns(raw_expr: str, name: str) -> str:
    """Raw + parsed DATE + precision SQL for one partial-date field (§6)."""
    full = (
        f"{raw_expr} RLIKE '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' "
        f"AND SUBSTRING({raw_expr}, 6, 2) BETWEEN '01' AND '12' "
        f"AND SUBSTRING({raw_expr}, 9, 2) BETWEEN '01' AND '31'"
    )
    month = (
        f"{raw_expr} RLIKE '^[0-9]{{4}}-[0-9]{{2}}$' "
        f"AND SUBSTRING({raw_expr}, 6, 2) BETWEEN '01' AND '12'"
    )
    return f"""
        {raw_expr} AS {name}_raw,
        CASE WHEN {full} THEN try_to_date({raw_expr}, 'yyyy-MM-dd') END AS {name},
        CASE
            WHEN {full} THEN 'day'
            WHEN {month} THEN 'month'
            WHEN {raw_expr} RLIKE '^[0-9]{{4}}$' THEN 'year'
        END AS {name}_precision"""


def _status_list_sql() -> str:
    return ", ".join(f"'{status}'" for status in KNOWN_OVERALL_STATUSES)


def _deduped_view_sql(catalog: str) -> str:
    """One Bronze row per nct_id: latest update date, ingested_at tie-break."""
    return f"""
CREATE OR REPLACE TEMP VIEW ct_silver_deduped AS
SELECT nct_id, last_update_post_date, ingested_at, raw_json
FROM (
    SELECT
        nct_id,
        last_update_post_date,
        ingested_at,
        raw_json,
        ROW_NUMBER() OVER (
            PARTITION BY nct_id
            ORDER BY last_update_post_date DESC NULLS LAST, ingested_at DESC
        ) AS rn
    FROM {catalog}.bronze.studies_raw
)
WHERE rn = 1
""".strip()


def _classified_view_sql() -> str:
    """Deduped rows split by quarantine reason (NULL reason = good)."""
    status = _json_text("$.protocolSection.statusModule.overallStatus")
    return f"""
CREATE OR REPLACE TEMP VIEW ct_silver_classified AS
SELECT
    nct_id,
    ingested_at,
    raw_json,
    {status} AS overall_status,
    CASE
        WHEN nct_id IS NULL OR nct_id NOT RLIKE '^NCT[0-9]{{8}}$'
            THEN CONCAT('invalid nct_id: ', COALESCE(nct_id, 'NULL'),
                        ' (expected NCT + 8 digits)')
        WHEN {status} IS NULL OR {status} NOT IN ({_status_list_sql()})
            THEN CONCAT('unknown overall_status: ', COALESCE({status}, 'NULL'))
    END AS quarantine_reason
FROM ct_silver_deduped
""".strip()


def _studies_source_sql() -> str:
    """Flattened good rows, column order matching STUDIES_COLUMNS."""
    base = "$.protocolSection"
    status = f"{base}.statusModule"
    start = _date_columns(_json_text(f"{status}.startDateStruct.date"), "start_date")
    completion = _date_columns(
        _json_text(f"{status}.completionDateStruct.date"), "completion_date"
    )
    results = _date_columns(
        _json_text(f"{status}.resultsFirstPostDateStruct.date"),
        "results_first_post_date",
    )
    updated = _date_columns(
        _json_text(f"{status}.lastUpdatePostDateStruct.date"), "last_update_post_date"
    )
    return f"""
CREATE OR REPLACE TEMP VIEW ct_silver_studies_source AS
SELECT
    nct_id,
    {_json_text(f"{base}.identificationModule.briefTitle")} AS brief_title,
    {_json_text(f"{base}.identificationModule.officialTitle")} AS official_title,
    overall_status,
    NULLIF(array_join(
        from_json(get_json_object(raw_json, '{base}.designModule.phases'),
                  'ARRAY<STRING>'),
        '/'), '') AS phase,
    {_json_text(f"{base}.designModule.studyType")} AS study_type,
    try_cast(get_json_object(
        raw_json, '{base}.designModule.enrollmentInfo.count') AS BIGINT)
        AS enrollment,
    {_json_text(f"{base}.designModule.enrollmentInfo.type")} AS enrollment_type,
    {start},
    {completion},
    {results},
    {updated},
    get_json_object(raw_json, '$.resultsSection') IS NOT NULL AS has_results,
    {_json_text(f"{base}.descriptionModule.briefSummary")} AS brief_summary,
    {_age_years_sql(_json_text(f"{base}.eligibilityModule.minimumAge"))}
        AS min_age_years,
    {_age_years_sql(_json_text(f"{base}.eligibilityModule.maximumAge"))}
        AS max_age_years,
    {_json_text(f"{base}.eligibilityModule.sex")} AS sex,
    ingested_at AS bronze_ingested_at,
    current_timestamp() AS silver_updated_at
FROM ct_silver_classified
WHERE quarantine_reason IS NULL
""".strip()


def _bridge_sql(catalog: str, schema: str = "silver") -> dict[str, str]:
    """INSERT OVERWRITE per bridge, from good deduped rows only."""
    good = "FROM ct_silver_classified WHERE quarantine_reason IS NULL"
    prefix = f"{catalog}.{schema}"
    return {
        "conditions": f"""
INSERT OVERWRITE {prefix}.conditions
SELECT DISTINCT nct_id, condition
FROM (
    SELECT nct_id,
           explode(from_json(
               get_json_object(raw_json,
                   '$.protocolSection.conditionsModule.conditions'),
               'ARRAY<STRING>')) AS condition
    {good}
)
WHERE condition IS NOT NULL AND TRIM(condition) <> ''
""".strip(),
        "interventions": f"""
INSERT OVERWRITE {prefix}.interventions
SELECT DISTINCT nct_id, item.type AS intervention_type,
       item.name AS intervention_name
FROM (
    SELECT nct_id,
           explode(from_json(
               get_json_object(raw_json,
                   '$.protocolSection.armsInterventionsModule.interventions'),
               'ARRAY<STRUCT<type:STRING,name:STRING>>')) AS item
    {good}
)
WHERE item.name IS NOT NULL AND TRIM(item.name) <> ''
""".strip(),
        "sponsors": f"""
INSERT OVERWRITE {prefix}.sponsors
SELECT DISTINCT nct_id, sponsor_name, sponsor_class, role
FROM (
    SELECT nct_id,
           {_json_text("$.protocolSection.sponsorCollaboratorsModule.leadSponsor.name")}
               AS sponsor_name,
           {_json_text("$.protocolSection.sponsorCollaboratorsModule.leadSponsor.class")}
               AS sponsor_class,
           'lead' AS role
    {good}
    UNION ALL
    SELECT nct_id, item.name AS sponsor_name, item.class AS sponsor_class,
           'collaborator' AS role
    FROM (
        SELECT nct_id,
               explode(from_json(
                   get_json_object(raw_json,
                       '$.protocolSection.sponsorCollaboratorsModule.collaborators'),
                   'ARRAY<STRUCT<name:STRING,class:STRING>>')) AS item
        {good}
    )
)
WHERE sponsor_name IS NOT NULL AND TRIM(sponsor_name) <> ''
""".strip(),
        "facilities": f"""
INSERT OVERWRITE {prefix}.facilities
SELECT DISTINCT nct_id, item.facility AS facility_name, item.city,
       item.state, item.country
FROM (
    SELECT nct_id,
           explode(from_json(
               get_json_object(raw_json,
                   '$.protocolSection.contactsLocationsModule.locations'),
               'ARRAY<STRUCT<facility:STRING,city:STRING,state:STRING,country:STRING>>'))
               AS item
    {good}
)
WHERE (item.facility IS NOT NULL AND TRIM(item.facility) <> '')
   OR (item.country IS NOT NULL AND TRIM(item.country) <> '')
""".strip(),
        "outcomes": f"""
INSERT OVERWRITE {prefix}.outcomes
SELECT DISTINCT nct_id, outcome_type, measure
FROM (
    SELECT nct_id, 'primary' AS outcome_type, item.measure AS measure
    FROM (
        SELECT nct_id,
               explode(from_json(
                   get_json_object(raw_json,
                       '$.protocolSection.outcomesModule.primaryOutcomes'),
                   'ARRAY<STRUCT<measure:STRING>>')) AS item
        {good}
    )
    UNION ALL
    SELECT nct_id, 'secondary' AS outcome_type, item.measure AS measure
    FROM (
        SELECT nct_id,
               explode(from_json(
                   get_json_object(raw_json,
                       '$.protocolSection.outcomesModule.secondaryOutcomes'),
                   'ARRAY<STRUCT<measure:STRING>>')) AS item
        {good}
    )
)
WHERE measure IS NOT NULL AND TRIM(measure) <> ''
""".strip(),
        "adverse_events": f"""
INSERT OVERWRITE {prefix}.adverse_events
SELECT DISTINCT nct_id, event_type, term, organ_system,
       source_vocabulary, assessment_type
FROM (
    SELECT nct_id, 'serious' AS event_type, item.term AS term,
           item.organSystem AS organ_system,
           item.sourceVocabulary AS source_vocabulary,
           item.assessmentType AS assessment_type
    FROM (
        SELECT nct_id,
               explode(from_json(
                   get_json_object(raw_json,
                       '$.resultsSection.adverseEventsModule.seriousEvents'),
                   'ARRAY<STRUCT<term:STRING,organSystem:STRING,sourceVocabulary:STRING,assessmentType:STRING>>'))
                   AS item
        {good}
    )
    UNION ALL
    SELECT nct_id, 'other' AS event_type, item.term AS term,
           item.organSystem AS organ_system,
           item.sourceVocabulary AS source_vocabulary,
           item.assessmentType AS assessment_type
    FROM (
        SELECT nct_id,
               explode(from_json(
                   get_json_object(raw_json,
                       '$.resultsSection.adverseEventsModule.otherEvents'),
                   'ARRAY<STRUCT<term:STRING,organSystem:STRING,sourceVocabulary:STRING,assessmentType:STRING>>'))
                   AS item
        {good}
    )
)
WHERE term IS NOT NULL AND TRIM(term) <> ''
""".strip(),
    }


def run_silver(spark, catalog: str, *, run_id: str, schema: str = "silver") -> dict:
    """Dedup Bronze, quarantine bad rows, MERGE studies, rebuild bridges.

    Idempotent: rerunning over the same Bronze state leaves silver.studies
    row count unchanged (MERGE updates in place), bridges identical
    (overwrite + DISTINCT), and quarantine holding the same bad set.
    Returns run counts for logging/printing.
    """
    ensure_silver_tables(spark, catalog, schema)
    bronze_rows = spark.sql(
        f"SELECT COUNT(*) FROM {catalog}.bronze.studies_raw"
    ).collect()[0][0]

    spark.sql(_deduped_view_sql(catalog))
    spark.sql(_classified_view_sql())
    spark.sql(_studies_source_sql())

    counts = spark.sql(
        """
SELECT
    COUNT(*) AS deduped_rows,
    SUM(CASE WHEN quarantine_reason IS NULL THEN 1 ELSE 0 END) AS good_rows,
    SUM(CASE WHEN quarantine_reason IS NOT NULL THEN 1 ELSE 0 END)
        AS quarantined_rows
FROM ct_silver_classified
""".strip()
    ).collect()[0]
    deduped_rows, good_rows, quarantined_rows = (
        int(counts[0]),
        int(counts[1] or 0),
        int(counts[2] or 0),
    )

    # Quarantine: current bad set, overwritten so reruns do not duplicate.
    safe_run_id = run_id.replace("'", "''")
    spark.sql(
        f"""
INSERT OVERWRITE {catalog}.ops.quarantine
SELECT nct_id, 'silver' AS source, quarantine_reason AS reason, raw_json,
       ingested_at AS bronze_ingested_at, '{safe_run_id}' AS run_id,
       current_timestamp() AS quarantined_at
FROM ct_silver_classified
WHERE quarantine_reason IS NOT NULL
""".strip()
    )

    # MERGE deduped good rows into silver.studies (source is one row per
    # nct_id by construction, so Delta's multiple-source-row error cannot
    # fire). Studies deleted upstream are not deleted here: current-state
    # table, history in Bronze (ADR-002).
    update_set = ",\n    ".join(
        f"{column} = source.{column}" for column in STUDIES_COLUMNS if column != "nct_id"
    )
    insert_columns = ", ".join(STUDIES_COLUMNS)
    insert_values = ", ".join(f"source.{column}" for column in STUDIES_COLUMNS)
    spark.sql(
        f"""
MERGE INTO {catalog}.{schema}.studies AS target
USING ct_silver_studies_source AS source
ON target.nct_id = source.nct_id
WHEN MATCHED THEN UPDATE SET
    {update_set}
WHEN NOT MATCHED THEN INSERT ({insert_columns})
    VALUES ({insert_values})
""".strip()
    )

    age_counts = spark.sql(
        f"""
SELECT
    SUM({_age_unknown_sql(_json_text('$.protocolSection.eligibilityModule.minimumAge'))})
        AS unknown_min_age,
    SUM({_age_unknown_sql(_json_text('$.protocolSection.eligibilityModule.maximumAge'))})
        AS unknown_max_age
FROM ct_silver_classified
WHERE quarantine_reason IS NULL
""".strip()
    ).collect()[0]

    bridge_counts = {}
    for table, statement in _bridge_sql(catalog, schema).items():
        spark.sql(statement)
        bridge_counts[table] = int(
            spark.sql(f"SELECT COUNT(*) FROM {catalog}.{schema}.{table}").collect()[0][0]
        )

    studies_rows = int(
        spark.sql(f"SELECT COUNT(*) FROM {catalog}.{schema}.studies").collect()[0][0]
    )
    return {
        "bronze_rows": int(bronze_rows),
        "deduped_rows": deduped_rows,
        "good_rows": good_rows,
        "quarantined_rows": quarantined_rows,
        "studies_rows": studies_rows,
        "bridge_counts": bridge_counts,
        "unknown_min_age_rows": int(age_counts[0] or 0),
        "unknown_max_age_rows": int(age_counts[1] or 0),
    }


def backfill_ai_columns(spark, catalog: str, schema: str = "silver") -> dict:
    """One-off fill of brief_summary/min/max age/sex for existing rows.

    Normally unnecessary: run_silver MERGEs the full deduped Bronze set
    every run, so the next daily run fills old rows. Use this only to
    populate the new columns without a full Silver + bridge rebuild.
    Idempotent; returns filled-row counts.
    """
    ensure_silver_tables(spark, catalog, schema)
    spark.sql(_deduped_view_sql(catalog))
    spark.sql(_classified_view_sql())
    spark.sql(_studies_source_sql())
    spark.sql(
        f"""
UPDATE {catalog}.{schema}.studies AS target
SET brief_summary = source.brief_summary,
    min_age_years = source.min_age_years,
    max_age_years = source.max_age_years,
    sex = source.sex
FROM ct_silver_studies_source AS source
WHERE target.nct_id = source.nct_id
""".strip()
    )
    row = spark.sql(
        f"""
SELECT COUNT(*) AS studies_rows,
       SUM(CASE WHEN brief_summary IS NOT NULL THEN 1 ELSE 0 END)
           AS brief_summary_filled,
       SUM(CASE WHEN min_age_years IS NOT NULL THEN 1 ELSE 0 END)
           AS min_age_filled,
       SUM(CASE WHEN max_age_years IS NOT NULL THEN 1 ELSE 0 END)
           AS max_age_filled,
       SUM(CASE WHEN sex IS NOT NULL THEN 1 ELSE 0 END) AS sex_filled
FROM {catalog}.{schema}.studies
""".strip()
    ).collect()[0]
    return {
        "studies_rows": int(row[0]),
        "brief_summary_filled": int(row[1] or 0),
        "min_age_filled": int(row[2] or 0),
        "max_age_filled": int(row[3] or 0),
        "sex_filled": int(row[4] or 0),
    }
