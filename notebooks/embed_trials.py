# Databricks notebook source
# MAGIC %md
# MAGIC # embed_trials.py — AI search cohort embeddings (MVP Step 2)
# MAGIC
# MAGIC Runs daily after the DQ gate. Builds/refreshes
# MAGIC `gold.trial_search` for the diabetes (incl. prediabetes, excl.
# MAGIC insipidus) + Alzheimer's cohort: embeds only new/changed rows via
# MAGIC `ai_query('databricks-qwen3-embedding-0-6b', ...)`, deletes rows
# MAGIC that left the cohort, exports a Parquet snapshot to the Unity
# MAGIC Catalog volume for the chat app. A rerun with no source changes
# MAGIC embeds 0 rows.

# COMMAND ----------

import os
import sys
from datetime import datetime, timezone
from pathlib import Path


def _add_repo_src_to_path() -> None:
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
from clinical_trials.trial_search import run_embed_trials  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "ct_dev", "Unity Catalog catalog")  # noqa: F821

# COMMAND ----------


def main() -> int:
    catalog = dbutils.widgets.get("catalog").strip() or "ct_dev"  # noqa: F821
    started_at = datetime.now(timezone.utc)
    run_id = new_run_id()
    ensure_ops_tables(spark, catalog)  # noqa: F821
    try:
        summary = run_embed_trials(spark, catalog)  # noqa: F821
        print(f"embed_trials summary: {summary}")
        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="embed_trials",
            mode="embed",
            status="SUCCEEDED",
            started_at=started_at,
            rows_written=summary["embedded_rows"],
            total_count=summary["trial_search_rows"],
            error=None,
        )
        return 0
    except Exception as exc:
        log_run(
            spark,  # noqa: F821
            catalog,
            run_id=run_id,
            job_name="embed_trials",
            mode="embed",
            status="FAILED",
            started_at=started_at,
            error=f"{type(exc).__name__}: {exc}",
        )
        print(f"FAILED: {exc}")
        return 1


# COMMAND ----------

if __name__ == "__main__":
    exit_with_code(main())
