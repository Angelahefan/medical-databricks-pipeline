# Implementation Plan — ClinicalTrials.gov Batch Pipeline

Seven steps, ~5–8 hours of hands-on work excluding the one-time full-load
wait. Architecture: `docs/architecture.md`. Each step ends with acceptance
criteria; a step is not done until its criteria are verified, not just coded.

| Step | What | Estimate | Status |
|---|---|---|---|
| 0 | Decisions | 5 min | ✅ Done 2026-12-13 |
| 1 | Scaffold: catalog, schemas, repo skeleton | 30 min | ✅ Done 2026-12-13 (catalog/schemas in workspace; skeleton in repo) |
| 2 | Ingestion → landing files → Bronze (small slice) | 45 min–1 h | ✅ Done 2026-12-13 (2,425 rows validated) |
| 3 | Full load once | 30 min + hours of wait | ✅ Done 2026-12-13/14 (615,845 distinct studies; appended twice by task retry, deduped in Silver) |
| 4 | Silver: flatten, MERGE, quarantine | 1–1.5 h | ✅ Done 2026-12-14 (615,845 studies, quarantine 0, 6 bridges) |
| 5 | Gold: fact + aggregates | 1 h | Code ready 2026-12-14, first run pending |
| 6 | DQ, monitoring, replay, rollback | 1–1.5 h | Not started |
| 7 | Deployment + automation | 1 h | Not started |

## Step 0 — Decisions ✅ (2026-12-13)

Decided: source = ClinicalTrials.gov API v2; platform = Azure Databricks
Premium + ADLS Gen2 on the Azure for Students subscription (A$150.68 credit);
region = Australia East (student region policy blocked East US); full load =
API-direct (~600 pages, one code path); ingestion shape = API incremental +
ADLS landing files (`landing/run_date=<yyyy-mm-dd>/page-XXXX.json`, Hive-style
partition, no Kafka — architecture ADR-008); repo = existing empty
`medical-databricks-pipeline`.

Acceptance: all three open questions (source / Azure environment / full-load
method) answered and recorded in `docs/architecture.md`. ✔

## Step 1 — Scaffold ✅ (2026-12-13)

Done in Azure/Databricks: resource group `rg-ct-dev1`; ADLS Gen2
`stctdev2026b` + container `ct-dev` (hierarchical namespace on, soft delete
disabled); workspace `dbw-ct-dev` (Premium, Australia East); access
connector `ac-ct-dev` with Storage Blob Data Contributor; storage credential
`cred_ct_adls`; external location `el_ct_dev`; catalog `ct_dev` with
`bronze`/`silver`/`gold`/`ops` schemas.

Done in repo: README, architecture, this plan, config, ingestion client +
parser + Bronze/ops helpers, `notebooks/ingest_bronze.py`, setup SQL record,
unit tests, bundle skeleton.

Acceptance:
- `ct_dev` shows bronze/silver/gold/ops schemas in Catalog Explorer. ✔
- Unit tests + ruff green locally. ✔ (verified before push)
- Remaining: subscription budget alert (A$15/month) — set in Cost Management.

## Step 2 — Ingestion → landing files → Bronze (small slice first)

Run `notebooks/ingest_bronze.py` manually with `mode=since` and a recent
date. The notebook reads `/version`, fetches pages via
`src/clinical_trials/api_client.py`, downloads each page as a JSON file to
the ADLS landing partition `landing/run_date=<yyyy-mm-dd>/page-XXXX.json`,
appends each page to `ct_dev.bronze.studies_raw` (rows carry `landing_path`),
advances the watermark on success, and logs `ops.pipeline_runs` (including
landing partition + file count).

Acceptance:
- Landing partition for the run date exists under `el_ct_dev` with one
  `page-XXXX.json` per fetched page, each containing the raw page payload;
  Bronze could be rebuilt from those files alone.
- `bronze.studies_raw` has rows; every row has `raw_json` and `landing_path`,
  most have `nct_id`; `pipeline_runs` shows a SUCCEEDED run with
  pages/rows/total_count and the landing partition + file count.
- `ops.watermarks` contains `clinicaltrials_last_update`.
- Failure behaviour verified by unit tests (retry/backoff, no watermark
  advance on failure) and, if practical, one forced-failure manual run.

## Step 3 — Full load once

Run `mode=full` (~610k studies, ~600 pages) as a manual job on classic Jobs
compute; keep incrementals paused until it succeeds.

Acceptance:
- Landing partition holds ~600 page files from the full load.
- Bronze distinct `nct_id` count matches API `totalCount` to order of
  magnitude; any gap > a few hundred is investigated as pagination loss.
- Watermark set from the full load; next weekday incremental pulls only that
  day's updates (small `total_count` in `pipeline_runs`).
- Actual full-load duration and credit consumed recorded in the run log /
  tracker (feeds the cost estimate with real numbers).

## Step 4 — Silver ✅ (done 2026-12-14)

Flatten `protocolSection`/`resultsSection` into `silver.studies` + six
bridge tables (conditions, interventions, sponsors, facilities, outcomes,
adverse_events). **Dedup Bronze to one row per `nct_id` first** (latest
`last_update_post_date`, `ingested_at` tie-break) — Delta MERGE errors on
multiple source rows per key, and Bronze currently holds the full load
twice (1,236,495 rows / 615,845 distinct). Then MERGE latest-wins; bridges
fully rebuilt from the deduped set (`INSERT OVERWRITE` + `SELECT DISTINCT`,
idempotent at this volume); bad rows to `ops.quarantine` with reasons;
partial dates stored raw + parsed DATE + precision (architecture §6).
Code: `src/clinical_trials/silver.py`, `notebooks/silver_studies.py`
(widget: `catalog` only).

Acceptance:
- One row per `nct_id` in `silver.studies`, no duplicates — expected
  615,845 rows minus any quarantined studies.
- Bridges join back to `silver.studies` on `nct_id` with no orphans and no
  duplicate rows.
- Quarantine rows each carry a human-readable reason.
- Rerunning the notebook over the same Bronze state changes no row counts.

## Step 5 — Gold (done 2026-12-14)

Build `gold.fact_trials`, the three `agg_trials_by_*` tables,
`agg_recruitment_trend`, `agg_results_reporting_lag`, and `dim_date`.
As built: every Gold table (fact included) is a full rebuild
(`INSERT OVERWRITE`) from Silver only — cheap and idempotent at ~615k
studies, no change-feed cursor to drift. Reporting lag needs full dates
on both ends (§6); negative lags bucket separately. Recruitment trend
uses month-precision starts as-is and excludes year-only starts.
Code: `src/clinical_trials/gold.py`, `notebooks/gold_trials.py`
(widget: `catalog` only).

Acceptance:
- Gold aggregates reconcile to Silver (e.g. status counts sum to the Silver
  row count; condition counts cover studies with ≥1 condition).
- `dim_date` joins cleanly on trial start/completion months.

## Step 6 — DQ, monitoring, replay, rollback (code ready 2026-12-14)

Implement architecture §7 DQ rules + gate, §8 freshness (weekday expectation,
weekend silence), failed-run alerting, Bronze replay by date range, and
Delta time-travel rollback notes.
As built: `src/clinical_trials/dq.py` (14 checks: 9 hard gate checks incl.
Bronze/Silver/Gold reconciliation, bridge orphans, watermark freshness vs
the weekday 14:00 UTC source refresh; 5 soft WARN flags per §7),
`notebooks/dq_checks.py` writes `ops.dq_results` + `ops.alerts` and exits
nonzero on hard FAIL; `docs/runbook.md` covers replay/rollback/alerting.

Acceptance:
- A deliberately bad record lands in quarantine, DQ reports it, and Gold
  does not publish from that batch.
- Replay of a chosen date range from Bronze reproduces Silver state.
- A simulated stale watermark on a weekday alerts; the same on a weekend
  does not.

## Step 7 — Deployment + automation

Asset Bundle job `ct_daily_pipeline` (ingestion → Silver → Gold → DQ
gate) scheduled Tue–Sat 02:00 Australia/Sydney (`0 0 2 ? * TUE-SAT` —
source refreshes Mon–Fri 14:00 UTC = 01:00 AEDT next day; Quartz `?`
required), serverless compute; CI/CD mirroring ASX (checks on push,
manual deploy approval, bundle deploy). Code ready 2026-12-14:
`resources/ct_pipeline.jobs.yml`, `docs/deployment.md` (bundle deploy
or manual UI creation), `docs/ci-cd-workflow-proposal.md`. Remaining:
Angela fills the real workspace host in `databricks.yml`, deploys,
and verifies the first scheduled runs.

Acceptance:
- Job runs unattended on schedule for several weekdays.
- A no-refresh day (weekend/holiday or unchanged `dataTimestamp`) completes
  as a logged no-op; a page failure retries whole-page and never advances
  the watermark silently.
- End-to-end verification after the first scheduled week; tracker updated.
