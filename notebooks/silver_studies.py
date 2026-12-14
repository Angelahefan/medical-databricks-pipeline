# Databricks notebook source
# MAGIC %md
# MAGIC # silver_studies.py — Bronze -> Silver (studies + 6 bridges + quarantine)
# MAGIC
# MAGIC Step 4 of the implementation plan. Reads `bronze.studies_raw` only
# MAGIC (never the API) and:
# MAGIC
# MAGIC 1. **Dedups first** — one row per `nct_id`, latest
# MAGIC    `last_update_post_date` wins, Bronze `ingested_at` breaks ties.
# MAGIC    Bronze is append-only and holds duplicates (boundary-day re-fetch,
# MAGIC    reruns); Delta MERGE errors on multiple source rows per key, so
# MAGIC    dedup must happen before the MERGE, not inside it.
# MAGIC 2. **Quarantines** bad rows (invalid `nct_id`, unknown
# MAGIC    `overall_status`) into `ops.quarantine` with a reason. Partial
# MAGIC    dates are kept raw + parsed DATE + precision (architecture §6),
# MAGIC    never quarantined for being partial.
# MAGIC 3. **MERGEs** good rows into `silver.studies` (current state,
# MAGIC    latest-wins, not SCD2) and **rebuilds the six bridges**
# MAGIC    (conditions, interventions, sponsors, facilities, outcomes,
# MAGIC    adverse_events) from the same deduped set — overwrite + DISTINCT,
# MAGIC    idempotent and orphan-free at this volume.
# MAGIC
# MAGIC Rerunning over the same Bronze state changes no row counts.

# COMMAND ----------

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

from clinical_trials.ops import (  # noqa: E402
    ensure_ops_tables,
    exit_with_code,
    log_run,
    new_run_id,
)
from clinical_trials.silver import run_silver  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "ct_dev", "Unity Catalog catalog")  # noqa: F821

# COMMAND ----------


def main() -> int:
    catalog = dbutils.widgets.get("catalog").strip() or "ct_dev"  # noqa: F821
    started_at = datetime.now(timezone.utc)
    run_id = new_run_id()

    ensure_ops_tables(spark, catalog)  # noqa: F821
    try:
        counts = run_silver(spark, catalog, run_id=run_id)  # noqa: F821
        print(f"bronze rows: {counts['bronze_rows']}")
        print(f"deduped studies: {counts['deduped_rows']}")
        print(f"good rows merged: {counts['good_rows']}")
        print(f"quarantined rows: {counts['quarantined_rows']}")
        print(f"silver.studies rows: {counts['studies_rows']}")
        for table, count in counts["bridge_counts"].items():
            print(f"silver.{table} rows: {count}")

        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="silver_studies",
            mode="silver",
            status="SUCCEEDED",
            started_at=started_at,
            rows_written=counts["studies_rows"],
            total_count=counts["bronze_rows"],
        )
        return 0
    except Exception as exc:
        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="silver_studies",
            mode="silver",
            status="FAILED",
            started_at=started_at,
            error=f"{type(exc).__name__}: {exc}",
        )
        print(f"FAILED: {exc}")
        return 1


# COMMAND ----------

# Databricks exec() runs notebook cells with __name__ == "__main__" but no
# __file__; a plain script has both. Either way main() should run here.
if __name__ == "__main__":
    exit_with_code(main())
