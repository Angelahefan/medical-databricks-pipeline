# Databricks notebook source
# MAGIC %md
# MAGIC # ingest_bronze.py — ClinicalTrials.gov API v2 -> ADLS landing files -> Bronze
# MAGIC
# MAGIC Step 2 of the implementation plan. Modes:
# MAGIC - `incremental`: fetch studies updated on/after the stored watermark
# MAGIC   (`ops.watermarks` key `clinicaltrials_last_update`).
# MAGIC - `since`: fetch from an explicit `since_date` (validation / backfill).
# MAGIC - `full`: one-time full load (~610k studies, ~600 pages). Manual only.
# MAGIC
# MAGIC Every run first downloads each API page as a JSON file onto ADLS
# MAGIC (`landing/run_date=<yyyy-mm-dd>/page-XXXX.json`, Hive-style partition,
# MAGIC architecture ADR-008), then loads that page into Bronze. Rules
# MAGIC (architecture §5): landing file before Bronze append, one append per
# MAGIC page; the watermark advances only after every page lands; a failed
# MAGIC page (API, landing write, or Bronze append) fails the run and leaves
# MAGIC the watermark untouched. A same-day rerun overwrites that day's page
# MAGIC files; duplicate Bronze rows are collapsed by Silver dedup
# MAGIC before the MERGE (Delta MERGE errors on duplicate source keys).

# COMMAND ----------

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path


def _add_repo_src_to_path() -> None:
    """Walk up from cwd to the repo root (ancestor containing src/clinical_trials).

    Databricks Git-folder working directory is the notebook's folder, so a
    plain ``import clinical_trials`` fails without this (ASX lesson).
    """
    current = Path(os.getcwd()).resolve()
    for candidate in (current, *current.parents):
        if (candidate / "src" / "clinical_trials").is_dir():
            src = str(candidate / "src")
            if src not in sys.path:
                sys.path.insert(0, src)
            return
    raise RuntimeError(f"repo root not found walking up from {current}")


_add_repo_src_to_path()

from clinical_trials.api_client import ClinicalTrialsClient  # noqa: E402
from clinical_trials.landing import (  # noqa: E402
    DEFAULT_LANDING_BASE,
    build_landing_partition_dir,
    build_landing_path,
    sydney_run_date,
)
from clinical_trials.ops import (  # noqa: E402
    ensure_ops_tables,
    exit_with_code,
    log_run,
    new_run_id,
    read_watermark,
    write_watermark,
)
from clinical_trials.parse import extract_last_update_post_date, max_update_date  # noqa: E402
from clinical_trials.tables import append_bronze_page, ensure_bronze_table  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "ct_dev", "Unity Catalog catalog")  # noqa: F821
dbutils.widgets.dropdown("mode", "incremental", ["incremental", "full", "since"], "Mode")  # noqa: F821
dbutils.widgets.text("since_date", "", "Since date (yyyy-MM-dd, mode=since)")  # noqa: F821
dbutils.widgets.text("page_size", "1000", "API page size (max 1000)")  # noqa: F821
dbutils.widgets.text("landing_base_path", "", "Landing base path (blank = config)")  # noqa: F821

# COMMAND ----------


def _load_config() -> dict:
    current = Path(os.getcwd()).resolve()
    for candidate in (current, *current.parents):
        config_path = candidate / "config" / "clinicaltrials.json"
        if config_path.is_file():
            return json.loads(config_path.read_text(encoding="utf-8"))
    return {}


def main() -> int:
    catalog = dbutils.widgets.get("catalog").strip() or "ct_dev"  # noqa: F821
    mode = dbutils.widgets.get("mode").strip()  # noqa: F821
    since_date = dbutils.widgets.get("since_date").strip()  # noqa: F821
    page_size = int(dbutils.widgets.get("page_size") or "1000")  # noqa: F821
    landing_base_widget = dbutils.widgets.get("landing_base_path").strip()  # noqa: F821

    config = _load_config()
    api_config = config.get("api", {})
    client = ClinicalTrialsClient(
        api_config.get("base_url", "https://clinicaltrials.gov/api/v2"),
        max_retries=int(api_config.get("max_retries", 4)),
        timeout_seconds=float(api_config.get("timeout_seconds", 60)),
        user_agent=api_config.get("user_agent", "medical-databricks-pipeline/0.1"),
    )
    landing_base = (
        landing_base_widget
        or config.get("landing", {}).get("base_path")
        or DEFAULT_LANDING_BASE
    )

    started_at = datetime.now(timezone.utc)
    run_id = new_run_id()
    run_date = sydney_run_date(started_at)
    landing_partition_dir = build_landing_partition_dir(landing_base, run_date)
    pages_fetched = 0
    landing_files = 0
    rows_written = 0
    total_count = None
    watermark_before = None
    watermark_after = None
    source_data_timestamp = None

    ensure_ops_tables(spark, catalog)  # noqa: F821
    ensure_bronze_table(spark, catalog)  # noqa: F821

    try:
        version = client.get_version()
        source_data_timestamp = version.get("dataTimestamp")
        print(f"source dataTimestamp: {source_data_timestamp}")

        if mode == "full":
            fetch_since = None
        elif mode == "since":
            if not since_date:
                raise ValueError("mode=since requires since_date (yyyy-MM-dd)")
            fetch_since = since_date
        elif mode == "incremental":
            watermark_before = read_watermark(spark, catalog)  # noqa: F821
            if not watermark_before:
                raise ValueError(
                    "no watermark stored yet: run mode=since for a validation "
                    "slice or mode=full for the one-time full load first"
                )
            fetch_since = watermark_before
        else:
            raise ValueError(f"unknown mode: {mode}")

        print(f"mode={mode} fetch_since={fetch_since} page_size={page_size}")
        print(f"landing partition: {landing_partition_dir}")
        seen_update_dates: list[str | None] = []
        for studies, page_token, page_total, raw_payload in client.iter_study_pages(
            since_date=fetch_since, page_size=page_size
        ):
            if total_count is None:
                total_count = page_total
            page_number = pages_fetched + 1
            landing_path = build_landing_path(landing_base, run_date, page_number)
            # Landing file FIRST: the raw page payload exactly as received,
            # so Bronze can be rebuilt from landing files alone. A same-day
            # rerun overwrites that day's page files (overwrite=True);
            # duplicate Bronze rows are collapsed by Silver dedup. If
            # the write fails the run aborts and the watermark stays
            # untouched. A page payload is roughly 10-30 MB at
            # pageSize=1000; a driver-side put is acceptable at this volume
            # (architecture ADR-008).
            dbutils.fs.put(  # noqa: F821
                landing_path,
                json.dumps(raw_payload, ensure_ascii=False),
                overwrite=True,
            )
            landing_files += 1
            written = append_bronze_page(
                spark,  # noqa: F821
                studies,
                catalog=catalog,
                page_token=page_token,
                landing_path=landing_path,
            )
            pages_fetched += 1
            rows_written += written
            seen_update_dates.extend(
                extract_last_update_post_date(study) for study in studies
            )
            print(
                f"page {pages_fetched}: {written} rows -> {landing_path} "
                f"(running total {rows_written}, api totalCount={total_count})"
            )

        # Advance the watermark only now: every page has landed.
        candidate = max_update_date(seen_update_dates)
        watermark_after = candidate or watermark_before
        if watermark_after and watermark_after != watermark_before:
            write_watermark(spark, catalog, watermark_after)  # noqa: F821
        print(f"watermark: {watermark_before} -> {watermark_after}")
        print(f"landing files written: {landing_files} under {landing_partition_dir}")

        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="ingest_bronze",
            mode=mode,
            status="SUCCEEDED",
            started_at=started_at,
            pages_fetched=pages_fetched,
            rows_written=rows_written,
            total_count=total_count,
            source_data_timestamp=source_data_timestamp,
            watermark_before=watermark_before,
            watermark_after=watermark_after,
            landing_base_path=landing_partition_dir,
            landing_files=landing_files,
        )
        return 0
    except Exception as exc:
        # Watermark deliberately untouched: next run re-fetches this window
        # and overwrites today's landing partition. Landing files already
        # written by this run stay until that rerun replaces them.
        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="ingest_bronze",
            mode=mode,
            status="FAILED",
            started_at=started_at,
            pages_fetched=pages_fetched,
            rows_written=rows_written,
            total_count=total_count,
            source_data_timestamp=source_data_timestamp,
            watermark_before=watermark_before,
            watermark_after=watermark_before,
            landing_base_path=landing_partition_dir,
            landing_files=landing_files,
            error=f"{type(exc).__name__}: {exc}",
        )
        print(f"FAILED after {pages_fetched} pages / {rows_written} rows: {exc}")
        print(
            f"landing files written before failure: {landing_files} "
            f"under {landing_partition_dir}"
        )
        return 1


# COMMAND ----------

# Databricks exec() runs notebook cells with __name__ == "__main__" but no
# __file__; a plain script has both. Either way main() should run here.
if __name__ == "__main__":
    exit_with_code(main())
