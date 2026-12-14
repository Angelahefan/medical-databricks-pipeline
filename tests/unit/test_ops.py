"""exit_with_code: success must never raise (Databricks marks SystemExit(0)
as a failed job run, even when the notebook frame carries __file__)."""

import pytest

from clinical_trials.ops import exit_with_code


def test_success_returns_normally():
    assert exit_with_code(0) is None


def test_failure_raises():
    with pytest.raises((SystemExit, RuntimeError)):
        exit_with_code(1)


def test_log_run_row_order_matches_schema():
    """Spark maps Row values positionally into the explicit schema;
    kwargs order in log_run's Row must equal schema field order."""
    import ast
    from pathlib import Path

    tree = ast.parse(Path("src/clinical_trials/ops.py").read_text())
    schema_fields = []
    row_kwargs = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "StructField":
            if node.args and isinstance(node.args[0], ast.Constant):
                schema_fields.append(node.args[0].value)
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "Row":
            row_kwargs = [kw.arg for kw in node.keywords]
    # First StructType in ops.py is pipeline_runs explicit_schema.
    assert row_kwargs == schema_fields[: len(row_kwargs)]
