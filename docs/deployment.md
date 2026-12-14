# Deployment — ct_daily_pipeline (Step 7)

One scheduled Databricks Job, four notebook tasks in sequence:

`ingest_bronze` (mode=incremental) → `silver_studies` → `gold_trials`
→ `dq_checks` (DQ gate: a hard FAIL fails the job).

Schedule: **Tue–Sat 02:00 Australia/Sydney**
(`0 0 2 ? * TUE-SAT`). ClinicalTrials.gov refreshes Mon–Fri by
14:00 UTC = 01:00 AEDT the next Sydney day, so Tue–Sat 02:00 picks
up each weekday refresh about an hour after it lands. Serverless
compute, `max_concurrent_runs: 1`, ingest task retries once
(idempotent: watermark advances only after every page lands, landing
files overwrite same-day, Silver dedup absorbs duplicate Bronze
rows); other tasks do not retry.

Two ways to create it. Option A (bundle) is the durable one — the job
definition lives in git. Option B (manual UI) is a fallback.

## Option A — Asset Bundle deploy from Windows

1. In the repo folder, `git pull` first (deploying stale local code
   is the classic ASX lesson).
2. Find the workspace host: open the `dbw-ct-dev` workspace in the
   browser, copy the host from the address bar
   (`https://adb-<workspace-id>.<n>.azuredatabricks.net`), and put it
   in `databricks.yml` replacing `adb-REPLACE-ME...`. Commit that
   change — it is config, not a secret.
3. Authenticate the Databricks CLI once:
   `databricks auth login --host https://adb-<...>.azuredatabricks.net`
   (browser sign-in; no token pasted into chat or code).
4. Validate, then deploy:
   - `databricks bundle validate -t dev`
   - `databricks bundle deploy -t dev`
5. In the workspace, Jobs & Pipelines → `ct_daily_pipeline` should
   exist with the Tue–Sat 02:00 schedule. Use **Run now** once to
   verify end to end before trusting the schedule (see verification
   below).

## Option B — manual job in the UI

1. Jobs & Pipelines → **Create job**, name `ct_daily_pipeline`.
2. Add four Notebook tasks in order, each pointing at the Git folder
   copy of the notebook, each depending on the previous task:
   - `ingest_bronze` → `notebooks/ingest_bronze.py`,
     parameters `catalog=ct_dev`, `mode=incremental`,
     `page_size=1000`; retries 1
   - `silver_studies` → `notebooks/silver_studies.py`,
     `catalog=ct_dev`; retries 0
   - `gold_trials` → `notebooks/gold_trials.py`, `catalog=ct_dev`;
     retries 0
   - `dq_checks` → `notebooks/dq_checks.py`, `catalog=ct_dev`;
     retries 0
3. Compute: **Serverless** for every task.
4. Schedule: cron `0 0 2 ? * TUE-SAT`, timezone
   `Australia/Sydney`. (Quartz cron needs the `?`.)
5. Max concurrent runs: 1.
6. Optional: add your email under notifications if you want failure
   mail. The bundle YAML leaves this empty on purpose.

Note: a manually created job is not in git. If you later bundle
deploy, you will have two jobs — delete the manual one then.

## First-run verification

After the first Run now / scheduled run, in SQL Editor:

```sql
SELECT job_name, mode, status, rows_written, started_at, error
FROM ct_dev.ops.pipeline_runs
ORDER BY started_at DESC
LIMIT 8;
-- expect ingest_bronze / silver_studies / gold_trials / dq_checks
-- all SUCCEEDED for the run

SELECT check_id, status, observed_value
FROM ct_dev.ops.dq_results
ORDER BY checked_at DESC, check_id
LIMIT 14;
-- expect gate PASSES (WARNs on enrollment/completed-no-results OK)

SELECT * FROM ct_dev.ops.watermarks;
-- watermark should be the latest weekday refresh date
```

A no-refresh day (unchanged `dataTimestamp`) still completes: the
incremental fetch re-reads the boundary day, Silver dedup absorbs
it, counts stay put, DQ passes.

## Pause / unpause

Jobs & Pipelines → `ct_daily_pipeline` → schedule toggle (pause), or
edit `pause_status: PAUSED` in `resources/ct_pipeline.jobs.yml` and
redeploy. Pause before manual backfills or catalog surgery so the
02:00 run cannot collide (`max_concurrent_runs: 1` already prevents
overlap, pausing prevents surprises).

## Cost note

Serverless, minutes per day: ingestion is a few API pages, Silver is
one full Bronze scan + MERGE, Gold is a full rebuild at 615k rows,
DQ is scalar queries. Expect single-digit US dollars per month
against the Azure for Students credit (architecture §10 estimate
US$3–8/month steady state). No always-on compute; if credit runs
out, the job stops and nothing bills.
