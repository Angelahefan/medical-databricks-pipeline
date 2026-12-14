"""ADLS landing-file paths for ingestion runs (pure; no Spark).

Every ingestion run first downloads each API page as a JSON file onto
ADLS Gen2, then loads Bronze from it (architecture ADR-008). Files use a
Hive-style date partition (``run_date`` is the Australia/Sydney date):

    abfss://ct-dev@stctdev2026b.dfs.core.windows.net/landing/run_date=2026-12-14/page-0001.json

A same-day rerun overwrites that day's page files; duplicate Bronze rows
from a rerun are collapsed by Silver dedup before the MERGE on ``nct_id``.
"""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

# Derived from external location el_ct_dev
# (abfss://ct-dev@stctdev2026b.dfs.core.windows.net/).
DEFAULT_LANDING_BASE = "abfss://ct-dev@stctdev2026b.dfs.core.windows.net/landing"
SYDNEY_TZ = ZoneInfo("Australia/Sydney")


def sydney_run_date(now_utc: datetime | None = None) -> str:
    """Australia/Sydney calendar date (yyyy-mm-dd) for the landing partition."""
    moment = now_utc or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(SYDNEY_TZ).strftime("%Y-%m-%d")


def build_landing_partition_dir(base: str, run_date: str) -> str:
    """Hive partition folder for one run date: ``<base>/run_date=<yyyy-mm-dd>``."""
    return f"{base.rstrip('/')}/run_date={run_date}"


def build_landing_path(base: str, run_date: str, page_number: int) -> str:
    """Landing file path for one API page (1-based, zero-padded to 4)."""
    if page_number < 1:
        raise ValueError(f"page_number is 1-based, got {page_number}")
    partition_dir = build_landing_partition_dir(base, run_date)
    return f"{partition_dir}/page-{page_number:04d}.json"
