"""exit_with_code: success must never raise (Databricks marks SystemExit(0)
as a failed job run, even when the notebook frame carries __file__)."""

import pytest

from clinical_trials.ops import exit_with_code


def test_success_returns_normally():
    assert exit_with_code(0) is None


def test_failure_raises():
    with pytest.raises((SystemExit, RuntimeError)):
        exit_with_code(1)
