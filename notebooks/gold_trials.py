# Databricks notebook source
# MAGIC %md
# MAGIC # gold_trials.py — Silver -> Gold (fact + aggregates + dim_date)
# MAGIC
# MAGIC Step 5 of the implementation plan. Reads `silver.*` only and fully
# MAGIC rebuilds every Gold table (`INSERT OVERWRITE`): at ~615k studies a
# MAGIC rebuild is cheap, idempotent, and cannot drift from Silver.
# MAGIC
# MAGIC Tables: `gold.fact_trials` (one row per trial, reporting lag days),
# MAGIC `agg_trials_by_condition`, `agg_trials_by_sponsor` (lead sponsors),
# MAGIC `agg_trials_by_country_status`, `agg_recruitment_trend` (trials
# MAGIC started per yyyy-MM; year-only starts excluded, never coerced),
# MAGIC `agg_results_reporting_lag` (completion -> first results posting,
# MAGIC full dates only), `dim_date`.
# MAGIC
# MAGIC Rerunning over the same Silver state changes no row counts.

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

from clinical_trials.gold import run_gold  # noqa: E402
from clinical_trials.ops import (  # noqa: E402
    ensure_ops_tables,
    exit_with_code,
    log_run,
    new_run_id,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "ct_dev", "Unity Catalog catalog")  # noqa: F821

# COMMAND ----------


def main() -> int:
    catalog = dbutils.widgets.get("catalog").strip() or "ct_dev"  # noqa: F821
    started_at = datetime.now(timezone.utc)
    run_id = new_run_id()

    ensure_ops_tables(spark, catalog)  # noqa: F821
    try:
        result = run_gold(spark, catalog)  # noqa: F821
        for table, count in result["table_counts"].items():
            print(f"gold.{table} rows: {count}")
        recon = result["reconciliation"]
        print(f"silver.studies rows: {recon['silver_studies_rows']}")
        print(f"fact_trials rows: {recon['fact_rows']}")
        print(f"status counts sum: {recon['status_count_sum']}")
        print(f"studies with >=1 condition: {recon['studies_with_condition']}")
        print(f"trend trials started (summed): {recon['trend_trials_started']}")
        print(
            "trend excluded (year-only/missing start): "
            f"{recon['trend_excluded_year_only_or_missing']}"
        )
        print(f"lag reported trials (summed): {recon['lag_reported_trials']}")
        print(f"median reporting lag days: {recon['median_reporting_lag_days']}")

        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="gold_trials",
            mode="gold",
            status="SUCCEEDED",
            started_at=started_at,
            rows_written=result["table_counts"]["fact_trials"],
            total_count=recon["silver_studies_rows"],
        )
        return 0
    except Exception as exc:
        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="gold_trials",
            mode="gold",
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
