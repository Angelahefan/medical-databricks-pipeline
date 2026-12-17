# AI Search MVP — Simple Build Plan (4 steps)

Replaces step files 01–07 for the MVP. Where this differs from
ai-rag-architecture.md (v3), this file wins.

**Kept:** Delta table, `ai_query` embeddings, cosine similarity,
metadata filters, LLM answer with NCT citations, Databricks App.
**Deferred:** BM25, RRF, DuckDB, two hashes, versioned snapshots,
log-load job, held-out split, scale gate. No Vector Search endpoint
(hourly billing).

## Step 1 — Silver: add 4 columns

`brief_summary`, `min_age_years`, `max_age_years`, `sex`.

- Read `silver.py` first. `CREATE TABLE IF NOT EXISTS` will not add
  columns: use `ALTER TABLE ... ADD COLUMNS`.
- Check the MERGE condition and input range. If it only takes new or
  newer Bronze rows, run a one-off backfill, or old rows stay NULL.
- Age units: Year(s), Month(s), Week(s), Day(s), Hour(s), Minute(s).
  Unknown format → NULL and count it.
- New DQ checks are WARN only, so they cannot stop the daily run.

Done when: 5 trials match ClinicalTrials.gov and old rows are filled.

## Step 2 — One embed notebook (runs daily after DQ)

- Select the cohort with SQL: conditions matching "diabetes"
  (excluding "insipidus"; prediabetes counts — Angela decided 2026-12-17) or
  "alzheimer".
- Table `gold.trial_search`: `nct_id, brief_title,
  cohorts ARRAY<STRING>, chunk_text, embedding, phase,
  overall_status, countries ARRAY, min_age_years, max_age_years,
  sex, content_hash`. One row per trial. Match the `phase` type to
  what `fact_trials` really holds.
- `content_hash` covers chunk text and filter fields. Embed only
  new or changed rows with `ai_query`. Delete rows that left the
  cohort.
- Overwrite one Parquet file in a Unity Catalog volume, with the
  snapshot date.

Done when: one row per cohort trial, and a second run embeds 0 rows.

## Step 3 — One Python module + 10–15 test questions

Write the questions and expected answers first, using SQL, not the
search code.

1. LLM turns the question into JSON: count / search / refuse, plus
   cohort, phase, status, country, age, sex. Invalid → ask again.
2. Filter with pandas. Count = `nunique(nct_id)`.
3. Search = filter, then cosine similarity (numpy), top 8. An NCT ID
   in the question is a direct lookup.
4. LLM answers from those trials only. Code rejects any NCT ID that
   was not retrieved. Show the snapshot date.

Include drug-name questions. If they miss, add keyword search (BM25)
then, not before.

Done when: counts are exact, expected trials are found, and
out-of-scope questions are refused.

## Step 4 — Small Streamlit app

- One input, one answer, "not medical advice", cohort scope.
- The app must be able to import the step 3 module: keep it inside
  the app's source folder.
- Service principal: USE CATALOG, USE SCHEMA, read the volume, query
  the two model endpoints.
- Log to the app's standard output for now.
- **Start for the demo, then Stop.**
