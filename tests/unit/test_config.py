"""Config file sanity: names must match the built Azure environment."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from clinical_trials.landing import DEFAULT_LANDING_BASE  # noqa: E402
from clinical_trials.ops import WATERMARK_KEY  # noqa: E402
from clinical_trials.tables import BRONZE_TABLE, bronze_ddl, bronze_table_name  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG = json.loads((REPO_ROOT / "config" / "clinicaltrials.json").read_text(encoding="utf-8"))


def test_catalog_and_schemas():
    assert CONFIG["catalog"] == "ct_dev"
    assert CONFIG["schemas"] == {
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
        "ops": "ops",
    }


def test_api_settings():
    assert CONFIG["api"]["base_url"] == "https://clinicaltrials.gov/api/v2"
    assert CONFIG["api"]["page_size"] == 1000


def test_table_and_watermark_names_match_code():
    assert CONFIG["bronze_table"] == BRONZE_TABLE == "studies_raw"
    assert CONFIG["watermark_key"] == WATERMARK_KEY == "clinicaltrials_last_update"
    assert bronze_table_name(CONFIG["catalog"]) == "ct_dev.bronze.studies_raw"
    assert "ct_dev.bronze.studies_raw" in bronze_ddl(CONFIG["catalog"])


def test_azure_facts():
    assert CONFIG["azure"]["region"] == "australiaeast"
    assert CONFIG["azure"]["resource_group"] == "rg-ct-dev1"
    assert CONFIG["azure"]["storage_account"] == "stctdev2026b"
    assert CONFIG["azure"]["external_location_url"] == (
        "abfss://ct-dev@stctdev2026b.dfs.core.windows.net/"
    )


def test_landing_base_path():
    assert CONFIG["landing"]["base_path"] == DEFAULT_LANDING_BASE
    assert CONFIG["landing"]["base_path"] == (
        CONFIG["azure"]["external_location_url"] + "landing"
    )
