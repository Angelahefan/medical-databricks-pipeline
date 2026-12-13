"""Unit tests for landing path helpers (pure, no Spark)."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from clinical_trials.landing import (  # noqa: E402
    DEFAULT_LANDING_BASE,
    build_landing_partition_dir,
    build_landing_path,
    sydney_run_date,
)

BASE = "abfss://ct-dev@stctdev2026b.dfs.core.windows.net/landing"


def test_default_landing_base_under_external_location():
    assert DEFAULT_LANDING_BASE == BASE


def test_sydney_run_date_uses_sydney_calendar():
    # 14:00 UTC on 13 Dec is already 01:00 AEDT on 14 Dec in Sydney.
    moment = datetime(2026, 12, 13, 14, 0, 0, tzinfo=timezone.utc)
    assert sydney_run_date(moment) == "2026-12-14"
    moment = datetime(2026, 12, 13, 12, 59, 0, tzinfo=timezone.utc)
    assert sydney_run_date(moment) == "2026-12-13"
    # Naive datetimes are treated as UTC.
    assert sydney_run_date(datetime(2026, 12, 13, 14, 0, 0)) == "2026-12-14"


def test_build_landing_path_hive_partition_and_padding():
    path = build_landing_path(BASE, "2026-12-14", 1)
    assert path == f"{BASE}/run_date=2026-12-14/page-0001.json"
    path = build_landing_path(BASE, "2026-12-14", 600)
    assert path.endswith("/run_date=2026-12-14/page-0600.json")


def test_build_landing_path_tolerates_trailing_slash_on_base():
    path = build_landing_path(BASE + "/", "2026-12-14", 2)
    assert path == f"{BASE}/run_date=2026-12-14/page-0002.json"
    partition_dir = build_landing_partition_dir(BASE + "/", "2026-12-14")
    assert partition_dir == f"{BASE}/run_date=2026-12-14"


def test_build_landing_path_rejects_non_positive_page():
    with pytest.raises(ValueError):
        build_landing_path(BASE, "2026-12-14", 0)
