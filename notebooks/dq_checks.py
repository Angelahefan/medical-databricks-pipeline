# Databricks notebook source
# MAGIC %md
# MAGIC # dq_checks.py — DQ gate + freshness over Bronze/Silver/Gold/Ops
# MAGIC
# MAGIC Step 6 of the implementation plan (architecture §7-§8). Runs every
# MAGIC check in `clinical_trials.dq.CHECKS`, writes all results (PASS
# MAGIC included) to `ops.dq_results`, raises `ops.alerts` rows for hard
# MAGIC failures, and exits nonzero if a hard rule FAILs — the DQ gate:
# MAGIC Gold must not publish from a failing batch. Soft rules (flagged,
# MAGIC not rejected) only WARN.
# MAGIC
# MAGIC Freshness models the source cadence: ClinicalTrials.gov refreshes
# MAGIC weekdays by 14:00 UTC, so a Friday watermark PASSes all weekend.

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

from clinical_trials.dq import run_dq  # noqa: E402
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
        summary = run_dq(spark, catalog, run_id)  # noqa: F821
        for result in summary["results"]:
            print(
                f"{result.status:4} {result.check_id} "
                f"observed={result.observed_value} ({result.details})"
            )
        print(
            f"DQ summary: {summary['pass_count']} PASS, "
            f"{summary['warn_count']} WARN, {summary['fail_count']} FAIL; "
            f"gate {'PASSES' if summary['gate_passes'] else 'FAILS'}"
        )
        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="dq_checks",
            mode="dq",
            status="SUCCEEDED" if summary["gate_passes"] else "FAILED",
            started_at=started_at,
            rows_written=len(summary["results"]),
            total_count=summary["pass_count"],
            error=None
            if summary["gate_passes"]
            else f"DQ gate failed: {summary['fail_count']} hard check(s) FAIL; "
            "see ops.dq_results / ops.alerts",
        )
        return 0 if summary["gate_passes"] else 1
    except Exception as exc:
        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="dq_checks",
            mode="dq",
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
