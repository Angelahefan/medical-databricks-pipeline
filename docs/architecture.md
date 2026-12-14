# Architecture — ClinicalTrials.gov Batch Pipeline on Azure Databricks

Status: accepted baseline, 2026-12-13. Changes to this architecture require
updating this document first (project discipline carried over from the ASX
streaming project).

## 1. Purpose and scope

A weekday batch pipeline that mirrors the ClinicalTrials.gov registry
(~610k studies) into an Azure Databricks medallion lakehouse for analysis by
condition, sponsor, country, recruitment trend, and results-reporting lag.
Dev environment only. One data stream. No streaming, no Kafka, no CDC,
no SCD1/SCD2.

Source terms (NLM): attribute ClinicalTrials.gov / U.S. National Library of
Medicine, keep data current, and display the processing date on outputs.

## 2. Platform (as built, 2026-12-13)

| Item | Value |
|---|---|
| Subscription | Azure for Students — A$150.68 credit, 12 months, no credit card |
| Region | Australia East (see ADR-005) |
| Resource group | `rg-ct-dev1` |
| Workspace | Azure Databricks Premium `dbw-ct-dev` |
| Storage | ADLS Gen2 `stctdev2026b`, container `ct-dev`, hierarchical namespace enabled, blob/container soft delete **disabled** (the DFS endpoint rejects soft delete; Unity Catalog external-location test failed with 409 until disabled) |
| Identity | Access connector `ac-ct-dev` (system-assigned managed identity), Storage Blob Data Contributor |
| Unity Catalog | Storage credential `cred_ct_adls`, external location `el_ct_dev` (`abfss://ct-dev@stctdev2026b.dfs.core.windows.net/`), catalog `ct_dev` with schemas `bronze`, `silver`, `gold`, `ops` (schema storage subpaths `bronze/`, `silver/`, `gold/`, `ops/` under the container) |
| Landing | ADLS files under the same external location: `landing/run_date=<yyyy-mm-dd>/page-XXXX.json` (Hive-style date partition, Australia/Sydney date; ADR-008) |

This project is independent of the ASX project on AWS (Free Edition
Databricks + S3 + Aiven Kafka). Both run side by side; neither shares
accounts, billing, or data.

## 3. Source: ClinicalTrials.gov API v2

- `GET https://clinicaltrials.gov/api/v2/version` → `dataTimestamp`; check
  this first to confirm the day's refresh has landed. The registry refreshes
  weekdays, generally by 09:00 ET (14:00 UTC ≈ 01:00 AEDT next day).
- `GET https://clinicaltrials.gov/api/v2/studies` with `pageSize` up to 1000,
  `countTotal=true`, and `nextPageToken` pagination until the token is absent.
- Incremental filter:
  `filter.advanced=AREA[LastUpdatePostDate]RANGE[<watermark>,MAX]`
  (URL-encoded as a whole). Sort `LastUpdatePostDate:desc` is available but
  ingestion does not depend on page order.
- No registration, no API key, no published rate limit. The client still
  retries 429/5xx/timeouts with bounded exponential backoff and identifies
  itself with a User-Agent.
- Record shape: nested JSON — `protocolSection`, `resultsSection`,
  `documentSection`, `derivedSection`. Primary key
  `protocolSection.identificationModule.nctId`; update date
  `protocolSection.statusModule.lastUpdatePostDateStruct.date`.

Note on shape: the original ask was "a source that regularly publishes a new
file", downloaded incrementally onto Azure, no Kafka. ClinicalTrials.gov is
API pagination, not a fixed-URL file, so ingestion downloads each
incremental page as a JSON file onto ADLS first, then loads Bronze from it
(ADR-008) — a new file per page per run, incremental by watermark.
File-shaped fallbacks (ECDC ERVISS weekly CSVs, AACT daily relational dump,
the ~10.5 GB whole-registry zip) were considered and rejected: none of them
is incremental.

## 4. Data flow and layers

```text
API v2 (incremental since watermark)
  -> Landing ADLS landing/run_date=<yyyy-mm-dd>/page-XXXX.json   raw page files
  -> Bronze  bronze.studies_raw        raw JSON, append-only
  -> Silver  silver.studies + 6 bridges, MERGE on nct_id, quarantine bad rows
  -> Gold    gold.fact_trials + aggregates + dim_date
  -> Ops     pipeline_runs / watermarks / quarantine / dq_results / alerts
```

### 4.1 Landing — ADLS page files

Before Bronze, every API page is downloaded as one JSON file:

```text
abfss://ct-dev@stctdev2026b.dfs.core.windows.net/landing/run_date=<yyyy-mm-dd>/page-0001.json
```

`run_date` is the Australia/Sydney date of the run (Hive-style `key=value`
partition, so Spark/Delta can read the folder with partition discovery if
ever needed). File content is the raw page payload exactly as received
(the JSON object with its `studies` list), so Bronze can be rebuilt from
landing files alone — replay never needs to re-call the API. A page
payload is roughly 10–30 MB at `pageSize=1000`; the notebook writes it
driver-side with `dbutils.fs.put`, which is acceptable at this volume.
A same-day rerun overwrites that day's page files; duplicate Bronze rows
from a rerun are collapsed by Silver dedup before the MERGE on `nct_id`
(§4.3) — Delta MERGE itself errors on multiple source rows per key. Landing
files are kept as the audit/replay record; no lifecycle deletion is
configured yet (storage cost is cents — §10).

### 4.2 Bronze — `ct_dev.bronze.studies_raw`

Append-only, unparsed. One row per study per fetch; re-fetching a study
appends a new row (history is preserved; Silver decides what is current).

| Column | Type | Notes |
|---|---|---|
| `nct_id` | STRING | Extracted for convenience; may be NULL if the payload is malformed (row still lands) |
| `last_update_post_date` | STRING | Raw source value, may be partial (`yyyy`, `yyyy-MM`) |
| `ingested_at` | TIMESTAMP | UTC fetch time of the page |
| `source_page_token` | STRING | `nextPageToken` used to fetch this page (NULL for the first page); page provenance for replay/debug |
| `raw_json` | STRING | The study object exactly as returned, `json.dumps` serialised |
| `landing_path` | STRING | ADLS landing file this row was loaded from (§4.1) |

Write pattern: landing file first, then one append per API page. A page
either lands completely or not at all — page failure means whole-page
retry, never partial-page writes.

### 4.3 Silver — studies + bridges (Step 4)

`ct_dev.silver.studies`: one row per `nct_id`, MERGE latest-wins (a study
that was updated upstream overwrites the previous version; this is a current
-state table, not SCD2). Core fields: `nct_id`, `brief_title`,
`official_title`, `overall_status`, `phase`, `study_type`, `enrollment`,
`enrollment_type`, `start_date`, `completion_date`,
`last_update_post_date`, plus parsed DATE companions (see §6).

**Dedup before MERGE (corrected 2026-12-14).** Bronze holds duplicate rows
per study (boundary-day re-fetch, reruns — the 2026-12-13 full load was
appended twice by a task retry: 1,236,495 rows, 615,845 distinct `nct_id`).
Delta MERGE does not absorb duplicate source rows; it errors when multiple
source rows match one target key. Silver therefore first collapses Bronze
to one row per `nct_id` (latest `last_update_post_date` wins, Bronze
`ingested_at` breaks ties), quarantines bad rows from that deduped set, and
only then MERGEs.

Bridge tables, flattened from nested arrays. As built (Step 4), bridges are
**fully rebuilt** from the deduped, validated set each run
(`INSERT OVERWRITE` + `SELECT DISTINCT`) rather than delete-then-insert per
changed study: at ~615k studies a rebuild is cheap, idempotent, and cannot
leave orphan or duplicate bridge rows. Revisit if Silver goes
incremental-only.

- `silver.conditions` (`nct_id`, `condition`)
- `silver.interventions` (`nct_id`, `intervention_type`, `intervention_name`)
- `silver.sponsors` (`nct_id`, `sponsor_name`, `sponsor_class`, `role` lead/collaborator)
- `silver.facilities` (`nct_id`, `facility_name`, `city`, `state`, `country`)
- `silver.outcomes` (`nct_id`, `outcome_type` primary/secondary, `measure`)
- `silver.adverse_events` (`nct_id`, event fields; only studies with results)

Silver reads Bronze, never the API. Rows that fail DQ (§7) go to
`ops.quarantine` with a reason; good rows proceed.

### 4.4 Gold — fact + aggregates (Step 5)

- `gold.fact_trials` — one row per trial, analysis-ready dimensions/measures
  (status, phase, study type, enrollment, key dates, reporting lag days).
- `gold.agg_trials_by_condition` — condition × status counts.
- `gold.agg_trials_by_sponsor` — sponsor counts (lead sponsors).
- `gold.agg_trials_by_country_status` — country × status counts.
- `gold.agg_recruitment_trend` — trials started per month.
- `gold.agg_results_reporting_lag` — distribution of days from completion to
  first results posting.
- `gold.dim_date` — date dimension.

Gold is rebuilt incrementally from Silver changes where practical; at this
volume (~610k rows) a full Gold rebuild is also cheap and is the fallback.

### 4.5 Ops

- `ops.pipeline_runs` — one row per run: run id, job name, mode, status,
  started/finished timestamps, pages fetched, rows written, API
  `total_count`, source `data_timestamp`, watermark before/after, landing
  partition path + landing file count, error.
- `ops.watermarks` — key/value: `clinicaltrials_last_update` → ISO date.
- `ops.quarantine` — rejected rows with source, reason, raw payload.
- `ops.dq_results` — DQ check outcomes per run.
- `ops.alerts` — deduplicated alert records (Step 6).

## 5. Incremental design and watermark rules

- Watermark key: `clinicaltrials_last_update`, value = max
  `LastUpdatePostDate` successfully landed in Bronze (ISO date string).
- Incremental run: read watermark → fetch
  `RANGE[<watermark>,MAX]` (inclusive lower bound; the boundary day is
  re-fetched deliberately and Silver dedup collapses duplicates before
  the MERGE) → append
  pages to Bronze → only after **all** pages succeed, advance the watermark
  to the max `last_update_post_date` seen.
- **No watermark advance on failure.** Any page failure — API after
  retries, landing-file write, or Bronze append — fails the run, leaves
  the watermark untouched, and the next run re-fetches the same window
  (overwriting that day's landing partition if it is still the same
  Sydney date). Bronze may contain duplicate rows from the failed
  attempt; that is expected and harmless (append-only + MERGE
  downstream).
- **Full load runs once** (`mode=full`, no filter, ~600 pages). During the
  full load the incremental job stays paused. On success the watermark is
  set from the full load's max update date, and weekday incrementals take
  over. A full load is never part of the regular schedule; re-running it is a
  manual, deliberate recovery action.
- `mode=since` with an explicit date supports manual backfill/validation
  slices; it follows the same advance-on-success rule.
- If `/version` shows the source has not refreshed since the last run
  (weekend/holiday), the run logs a no-op success instead of erroring.
- Daily incremental volume is unknown until the first incremental runs;
  `total_count` is recorded in `pipeline_runs` rather than guessed.

## 6. Partial dates

ClinicalTrials.gov dates are frequently partial: `yyyy` or `yyyy-MM` as well
as full `yyyy-MM-dd`. Rule everywhere: **store the raw string, add a parsed
DATE column that is NULL unless the value is a complete, valid date**, and
record precision (`year` / `month` / `day`). Partial dates are never
silently coerced to Jan 1 / the 1st of the month. Aggregates that need a
month (recruitment trend) may use `yyyy-MM` values explicitly; day-level
math (reporting lag) requires full dates on both ends.

## 7. Data quality rules (Step 6, enforced from Silver)

- `nct_id` must be non-NULL and match `NCT` + 8 digits; duplicates within a
  Silver batch collapse to the latest `last_update_post_date`.
- `overall_status` must be in the known enum (RECRUITING, COMPLETED,
  TERMINATED, WITHDRAWN, ACTIVE_NOT_RECRUITING, NOT_YET_RECRUITING,
  ENROLLING_BY_INVITATION, SUSPENDED, UNKNOWN, …); unknown values quarantine.
- `start_date <= completion_date` when both are full dates; violations flag.
- `enrollment` NULL or 0 is flagged, not rejected (estimates are common).
- `COMPLETED` with no results section is flagged (reporting-lag analysis
  depends on distinguishing "no results yet" from "never will").
- Partial dates are flagged with precision, never rejected for being partial.
- DQ gate: Gold does not publish from a Silver batch that fails hard rules.

## 8. Monitoring and freshness (Step 6)

- Freshness expectation: a successful incremental run every weekday after
  the source refresh; **weekends/holidays expect no new data and must not
  alert** (the ASX grace/SLA lesson: model the source's publishing cadence,
  don't alarm on it).
- Run monitoring: alert on FAILED runs in the last 24h and on a missing
  weekday run; check `pipeline_runs` + `watermarks` age.
- Reconciliation: Bronze distinct `nct_id` count vs API `totalCount` after
  full load; Silver row count vs distinct Bronze `nct_id`; Gold status
  counts sum to Silver row count.

## 9. Schedule (Step 7)

Tue–Sat 02:00 Australia/Sydney, after the Mon–Fri 14:00 UTC
(= 01:00 AEDT next day) source refresh: ingestion → Silver → Gold → DQ
gate, as one Databricks Job (`ct_daily_pipeline`,
`resources/ct_pipeline.jobs.yml`) deployed via Asset Bundles, serverless
compute. Quartz cron note: Databricks cron requires `?` in one of
day-of-month / day-of-week (ASX lesson): `0 0 2 ? * TUE-SAT` in the
Australia/Sydney timezone. CI/CD mirrors the ASX pattern: push to main →
checks → manual deploy approval → bundle deploy
(`docs/ci-cd-workflow-proposal.md`). Step-by-step: `docs/deployment.md`.

## 10. Cost design

Constraint: A$150.68 student credit over 12 months, no card on file.

- Serverless compute for the scheduled job (minutes per day, no cluster
  to manage); interactive compute auto-terminates.
- No always-on SQL warehouse; start one only for ad-hoc queries, auto-stop.
- Storage is negligible (Bronze JSON compressed in Delta; landing files add
  the raw page JSON — the one-time full load leaves ~10.5 GB uncompressed
  in ADLS, still only ~US$0.20/month on hot LRS; daily incrementals are
  small).
- Estimate: steady state US$3–8/month, one-off full load US$5–15 — the
  credit covers the project year with headroom. Budget alert at A$15/month.
- If credit runs out, services stop; nothing bills. The pipeline must
  therefore be restartable from Bronze + watermark at any time (it is:
  §5 rules make every run idempotent at the Silver layer).

## 11. Decisions (ADR-style)

- **ADR-001 Batch, not streaming.** The source refreshes once per weekday;
  a scheduled batch matches its cadence. No Kafka, no checkpoints, no
  streaming triggers.
- **ADR-002 No CDC / SCD.** There is no change feed; updates are detected by
  `LastUpdatePostDate` watermark and applied by MERGE on `nct_id`
  (latest-wins current state). History lives in append-only Bronze.
- **ADR-003 API-direct full load.** One code path for full and incremental
  (same client, same Bronze writer); the ~600-page full load is a one-off
  manual run. AACT relational dump was rejected: extra account, extra
  format, and it would still need the API for incrementals.
- **ADR-004 Watermark in Ops, inclusive boundary.** Re-fetching the boundary
  day is cheaper than risking a missed update; dedup is Silver's job.
- **ADR-005 Australia East region.** East US (cheapest) was rejected by the
  Azure for Students "Allowed resource deployment regions" policy;
  Australia East is allowed, supports Azure Databricks, and the price
  difference is immaterial against the credit. All resources share the
  region (workspace, storage, access connector).
- **ADR-006 Stdlib-only ingestion client.** `urllib` + `json` only, so the
  client runs identically in Databricks, CI, and local unit tests with a
  fake opener; pyspark is provided by Databricks and imported lazily.
- **ADR-007 Separate catalog `ct_dev`.** Healthcare data never mixes with
  the ASX catalog (`asx_dev` on AWS); schemas mirror the medallion layers.
- **ADR-008 ADLS landing files before Bronze.** Angela's requirement was
  "each run automatically downloads a new file onto Azure, incremental
  load, no Kafka". The API has no incremental file, so each run downloads
  every incremental page as a JSON file to
  `landing/run_date=<yyyy-mm-dd>/page-XXXX.json` (Hive-style partition)
  and loads Bronze from it. This gives an audit/replay record independent
  of the API and of Bronze. Tradeoff accepted: a same-day rerun
  overwrites that day's page files (no per-run folders — kept minimal);
  duplicate Bronze rows from a rerun are collapsed by Silver dedup
  before the MERGE (Delta MERGE errors on multiple source rows per key).

## 12. Known lessons carried over from ASX

- Databricks Spark rejects `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`:
  DESCRIBE first, plain `ADD COLUMN` only when missing.
- Git-folder working directory is the notebook's folder: discover the repo
  root by walking up to `src/clinical_trials` before importing.
- Serverless/`exec()` notebook execution has no `__file__` and treats
  `SystemExit(0)` as failure: use the `exit_with_code` helper in `ops.py`.
- After pulling new code in Databricks, start a new compute session before
  re-running a notebook that imports repo modules (cached imports).
- Freshness checks must model source publish lag/cadence, or they
  false-alarm (ASX `source_grace_minutes` incident).
