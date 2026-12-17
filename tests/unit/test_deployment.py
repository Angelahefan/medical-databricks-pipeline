"""Deployment config: bundle + ct_daily_pipeline job YAML shape."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def _load(path: str) -> dict:
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


def _job() -> dict:
    return _load("resources/ct_pipeline.jobs.yml")["resources"]["jobs"][
        "ct_daily_pipeline"
    ]


def test_bundle_dev_target_and_include() -> None:
    bundle = _load("databricks.yml")
    assert bundle["bundle"]["name"] == "medical-databricks-pipeline"
    assert "resources/*.yml" in bundle["include"]
    dev = bundle["targets"]["dev"]
    assert dev["mode"] == "development"
    assert dev["default"] is True
    # Real Azure workspace host filled in 2026-12-15 for bundle deploy.
    assert dev["workspace"]["host"].endswith(".azuredatabricks.net")


def test_schedule_quartz_tue_sat_sydney() -> None:
    schedule = _job()["schedule"]
    cron = schedule["quartz_cron_expression"]
    fields = cron.split()
    assert len(fields) == 6  # sec min hour dom month dow
    assert fields[0] == "0" and fields[1] == "0" and fields[2] == "2"
    # Quartz requires "?" in one of day-of-month / day-of-week.
    assert fields[3] == "?"
    assert fields[5] == "TUE-SAT"
    assert schedule["timezone_id"] == "Australia/Sydney"
    assert _job()["max_concurrent_runs"] == 1


def test_task_chain_order_and_dependencies() -> None:
    tasks = _job()["tasks"]
    assert [t["task_key"] for t in tasks] == [
        "ingest_bronze",
        "silver_studies",
        "gold_trials",
        "dq_checks",
        "embed_trials",
    ]
    assert "depends_on" not in tasks[0]
    for previous, task in zip(tasks, tasks[1:], strict=False):
        assert task["depends_on"] == [{"task_key": previous["task_key"]}]


def test_notebook_paths_resolve_relative_to_resources() -> None:
    for task in _job()["tasks"]:
        notebook = task["notebook_task"]["notebook_path"]
        resolved = (ROOT / "resources" / notebook).resolve()
        assert resolved.is_file(), notebook
        assert resolved.suffix == ".py"


def test_parameters_match_notebook_widgets() -> None:
    tasks = {t["task_key"]: t for t in _job()["tasks"]}
    ingest = tasks["ingest_bronze"]["notebook_task"]["base_parameters"]
    assert ingest == {"catalog": "ct_dev", "mode": "incremental", "page_size": "1000"}
    for key in ("silver_studies", "gold_trials", "dq_checks", "embed_trials"):
        params = tasks[key]["notebook_task"]["base_parameters"]
        assert params == {"catalog": "ct_dev"}


def test_serverless_no_job_clusters_and_retries() -> None:
    job = _job()
    assert "job_clusters" not in job
    for task in job["tasks"]:
        assert "job_cluster_key" not in task
        assert "new_cluster" not in task
    retries = {t["task_key"]: t["max_retries"] for t in job["tasks"]}
    assert retries["ingest_bronze"] == 1
    assert retries["dq_checks"] == 0
    # Email notifications left empty on purpose (no invented address).
    assert job["email_notifications"] == {}
