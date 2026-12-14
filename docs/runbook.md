# Runbook — replay, rollback, alerting (Step 6)

Concrete recovery procedures for the ClinicalTrials.gov pipeline.
Catalog is `ct_dev` throughout. Principle: Bronze + landing files are
the evidence; Silver/Gold are rebuildable; never hand-edit a table to
"fix" a number — replay or restore, then rerun DQ.

## 1. A run failed — what to check first

```sql
SELECT job_name, mode, status, started_at, error
FROM ct_dev.ops.pipeline_runs
ORDER BY started_at DESC LIMIT 10;

SELECT * FROM ct_dev.ops.dq_results
WHERE status IN ('FAIL', 'WARN')
ORDER BY checked_at DESC LIMIT 20;

SELECT * FROM ct_dev.ops.alerts WHERE status = 'OPEN' ORDER BY created_at DESC;
```

- Ingestion FAILED: watermark was **not** advanced (advance-on-success),
  so the next scheduled incremental re-fetches the same window and
  overwrites that day's landing partition. No manual action unless the
  error repeats — then read `error`, fix the cause, rerun
  `notebooks/ingest_bronze.py` with `mode=incremental`.
- DQ gate FAILED: Gold did not publish from that batch. Read the FAIL
  rows in `dq_results` (observed vs threshold), fix upstream, rerun
  Silver → Gold → `notebooks/dq_checks.py`. Close alerts after review:
  `UPDATE ct_dev.ops.alerts SET status='CLOSED' WHERE alert_id='...'`.
- Missing weekday run: `watermark_freshness` FAILs on a weekday after
  14:00 UTC. Weekend silence never alerts (source refreshes Mon–Fri).

## 2. Bronze replay by date range (rebuild Silver/Gold state)

Use when Silver/Gold are wrong but Bronze/landing are intact, or to
reproduce state for a chosen window. Silver dedups before MERGE, so
re-appending Bronze rows is safe (duplicates collapse; Delta MERGE
never sees duplicate source keys).

1. (Optional, only if Bronze itself lost rows) Re-append from landing
   files for the run dates in question. Landing page files are the raw
   API pages under
   `abfss://ct-dev@stctdev2026b.dfs.core.windows.net/landing/run_date=<yyyy-mm-dd>/page-XXXX.json`.
   Simplest supported path: rerun ingestion for the window instead —
   `notebooks/ingest_bronze.py` with `mode=since`,
   `since_date=<window start>`, `page_size=1000`, `catalog=ct_dev`.
   This re-downloads, rewrites today's landing partition, appends
   Bronze, and advances the watermark on success.
2. Rerun `notebooks/silver_studies.py` (`catalog=ct_dev`). Dedup
   latest-wins rebuilds studies + bridges + quarantine from all Bronze.
3. Rerun `notebooks/gold_trials.py` (`catalog=ct_dev`).
4. Rerun `notebooks/dq_checks.py` (`catalog=ct_dev`). Gate must PASS
   (hard checks) before the state is trusted again.
5. Reconcile: `silver.studies` rows = Bronze distinct `nct_id` −
   quarantine; `gold.fact_trials` rows = Silver rows.

## 3. Delta time-travel rollback (bad publish)

Use when a bad Silver/Gold publish must be undone immediately, before
a replay. Delta keeps prior versions; restore is a metadata operation.

```sql
-- Inspect versions (note version + timestamp before the bad publish)
DESCRIBE HISTORY ct_dev.silver.studies;
DESCRIBE HISTORY ct_dev.gold.fact_trials;

-- Restore one table to a known-good version
RESTORE TABLE ct_dev.silver.studies TO VERSION AS OF <version>;
-- or by timestamp:
RESTORE TABLE ct_dev.gold.fact_trials
  TO TIMESTAMP AS OF '<yyyy-mm-dd hh:mm:ss>';
```

Rules:
- Restore Silver and Gold to a **consistent pair** (same publish), or
  restore Silver then rerun Gold — never leave Gold built from a
  Silver state that no longer exists.
- Bridges are full-rebuilds: after restoring `silver.studies`, rerun
  `silver_studies.py` to rebuild bridges/quarantine consistently
  (MERGE is idempotent over the same Bronze).
- Bronze is append-only: do **not** restore/truncate it to hide a bad
  fetch. Bad Bronze rows are absorbed by Silver dedup/quarantine; a
  restore would destroy replay evidence.
- Watermark rollback (only if ingestion advanced it wrongly):
  `UPDATE ct_dev.ops.watermarks SET watermark_value='<yyyy-mm-dd>'
   WHERE watermark_key='clinicaltrials_last_update';`
  Then rerun incremental — the inclusive boundary re-fetches safely.
- After any restore: rerun `dq_checks.py`, confirm gate PASS, record
  what was restored and why in the incident notes.

## 4. Alerting

- `ops.alerts` gets an OPEN row per hard DQ failure (Step 6). There is
  no email/pager integration yet (minimal scope): check alerts in the
  weekday run review, or wire Databricks job failure notifications /
  SQL alert on `ops.alerts WHERE status='OPEN'` in Step 7 deployment.
- A FAILED job run is itself the first alert surface (Jobs UI +
  `pipeline_runs`); `failed_runs_24h` DQ check WARNs on repeats.
