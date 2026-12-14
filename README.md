# Medical Databricks Pipeline — ClinicalTrials.gov Batch Lakehouse on Azure Databricks

A weekday **batch** pipeline that pulls clinical-trial records from the
ClinicalTrials.gov API v2 (U.S. National Library of Medicine) into an Azure
Databricks medallion lakehouse (Bronze / Silver / Gold + Ops). It reuses the
architecture discipline of the ASX streaming project — architecture doc first,
phase plan with acceptance criteria, tests before deployment — but there is
**no Kafka, no CDC, and no SCD** here: incremental loading is driven by a
date watermark, and study updates are merged on NCT ID.

> Data source attribution: ClinicalTrials.gov, U.S. National Library of
> Medicine. Per NLM terms, outputs must attribute the source, stay current,
> and show the processing date.

## Data flow

```text
ClinicalTrials.gov API v2
  GET /api/v2/version            -> dataTimestamp (has today's refresh landed?)
  GET /api/v2/studies            -> pageSize=1000, nextPageToken pagination
      filter.advanced=AREA[LastUpdatePostDate]RANGE[<watermark>,MAX]
        |
        v
Landing ADLS landing/run_date=<yyyy-mm-dd>/page-XXXX.json
        each API page downloaded as a JSON file first (Hive-style partition)
        |
        v
Bronze  ct_dev.bronze.studies_raw        raw JSON, append-only, one row per study per fetch
        |
        v
Silver  ct_dev.silver.studies            one row per nct_id, MERGE latest-wins
        + conditions / interventions / sponsors / facilities / outcomes / adverse_events
        (bridge tables flattened from the nested JSON; bad rows -> ops.quarantine)
        |
        v
Gold    ct_dev.gold.fact_trials          one row per trial
        + agg_trials_by_condition / agg_trials_by_sponsor / agg_trials_by_country_status
        + agg_recruitment_trend / agg_results_reporting_lag + dim_date
        |
        v
Ops     ct_dev.ops.pipeline_runs / watermarks / quarantine / dq_results / alerts
```

Full load (~610k studies, ~600 pages) runs **once**. After that, a weekday
incremental run pulls only studies whose `LastUpdatePostDate` is on/after the
stored watermark, downloads each page as a landing file on ADLS, and loads
Bronze from it. The watermark advances only after every page has landed; a
failed page is retried whole and never advances the watermark. A same-day
rerun overwrites that day's landing files; duplicate Bronze rows are
collapsed by Silver dedup before the MERGE on NCT ID (Delta MERGE errors
on multiple source rows per key).

## Platform facts (verified 2026-12-13)

| Item | Value |
|---|---|
| Cloud / subscription | Azure, Azure for Students (A$150.68 credit, 12 months, no card) |
| Region | Australia East (student region policy blocked East US) |
| Resource group | `rg-ct-dev1` |
| Databricks workspace | `dbw-ct-dev` (Premium, Australia East) |
| Storage | ADLS Gen2 account `stctdev2026b`, container `ct-dev`, hierarchical namespace on, soft delete disabled |
| Access connector | `ac-ct-dev` (Storage Blob Data Contributor on the storage account) |
| Storage credential | `cred_ct_adls` |
| External location | `el_ct_dev` → `abfss://ct-dev@stctdev2026b.dfs.core.windows.net/` |
| Landing files | `landing/run_date=<yyyy-mm-dd>/page-XXXX.json` under `el_ct_dev` |
| Unity Catalog | catalog `ct_dev`, schemas `bronze` / `silver` / `gold` / `ops` (created) |
| Source | ClinicalTrials.gov API v2, no API key, ~610k studies |

## Repo layout

```text
README.md
config/clinicaltrials.json        catalog, schemas, API base, page size, watermark key
databricks.yml                    Asset Bundle (dev target; host TODO)
resources/ct_pipeline.jobs.yml    ct_daily_pipeline scheduled job (Step 7)
docs/deployment.md                deploy step-by-step (bundle or manual UI)
docs/architecture.md              full architecture + ADR-style decisions
docs/plans/implementation-plan.md 7-step plan with acceptance criteria
notebooks/ingest_bronze.py        Bronze ingestion notebook (Step 2)
notebooks/silver_studies.py       Silver notebook: dedup, MERGE, bridges (Step 4)
notebooks/gold_trials.py          Gold notebook: fact + aggregates + dim_date (Step 5)
setup/setup_unity_catalog.sql     record of catalog/schema objects (idempotent)
src/clinical_trials/
  api_client.py                   stdlib-only API v2 client (urllib, retry, pagination)
  landing.py                      ADLS landing partition paths (Hive-style run_date=)
  parse.py                        pure extraction + partial-date parsing
  silver.py                       Silver dedup/flatten/MERGE/bridges/quarantine
  gold.py                         Gold fact/aggregates/dim_date full rebuild
  tables.py                       Bronze DDL + append helper (lazy pyspark)
  ops.py                          ops tables, watermark, run log, exit_with_code
tests/unit/                       pytest unit tests (no Spark, no network)
```

## Status

- **Step 0 — decisions: done (2026-12-13).** Source ClinicalTrials.gov API v2;
  Azure Databricks + ADLS Gen2 on the student subscription; API-direct full load.
- **Step 1 — scaffold: catalog/schemas done (2026-12-13);** repo skeleton in this commit.
- **Step 2 — ingestion (landing files → Bronze): done (2026-12-13),**
  validation slice 2,425 rows, watermark advanced to 2026-12-11.
- **Step 3 — full load: done (2026-12-13/14).** 615,845 distinct studies;
  a task retry appended Bronze twice (1,236,495 rows) — Silver dedups
  before MERGE, so no rerun was needed.
- **Step 4 — Silver: done (2026-12-14).** 615,845 studies, quarantine 0,
  six bridges (conditions 1,111,081; interventions 1,023,586; sponsors
  980,585; facilities 3,495,031; outcomes 3,465,906; adverse_events
  3,452,217).
- **Step 5 — Gold: done (2026-12-14).** fact_trials 615,845, status sum
  reconciles; median results reporting lag 477 days (46,206 trials).
- **Step 6 — DQ/monitoring: done (2026-12-14).** DQ gate PASSED
  (12 PASS, 2 expected WARN, 0 FAIL).
- **Step 7 — deployment: code ready (2026-12-14).**
  `ct_daily_pipeline` Tue–Sat 02:00 Australia/Sydney, serverless;
  awaiting workspace host + first bundle deploy (docs/deployment.md).

## Run ingestion manually (Step 2 validation)

In the Azure workspace, pull this repo into a Git folder, open
`notebooks/ingest_bronze.py`, and run it with widgets:

- `catalog` = `ct_dev`
- `mode` = `since`, `since_date` = a recent date (e.g. yesterday) for a small
  validation slice — or `mode` = `incremental` once a watermark exists, or
  `mode` = `full` for the one-time full load (Step 3, ~600 pages).

Then check the landing partition
(`landing/run_date=<today>/page-0001.json`, … under `el_ct_dev`) and:

```sql
SELECT COUNT(*) FROM ct_dev.bronze.studies_raw;
SELECT * FROM ct_dev.ops.pipeline_runs ORDER BY started_at DESC LIMIT 5;
SELECT * FROM ct_dev.ops.watermarks;
```

## Cost guardrails

The student credit (A$150.68 / 12 months) must cover the whole project, so:

- Classic **Jobs compute** for scheduled runs (cheaper than serverless here);
  single-node/small clusters, **auto-terminate** on interactive compute.
- Weekday-only schedule (~02:00 AEDT, after the ~01:00 AEDT source refresh);
  no weekend runs, no always-on warehouse.
- Budget alert on the subscription (monthly A$15, alert at 80%).
- Estimated steady state US$3–8/month; one-off full load US$5–15. No credit
  card is on file, so exhausting credit stops services rather than billing.
