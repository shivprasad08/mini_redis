"""Cluster fixtures shared with the integration tests, and the xfail rule."""

from pathlib import Path

import pytest

from tests.test_leader_recovery import cluster_factory  # noqa: F401
from tests.test_transactions import tcluster  # noqa: F401

HERE = Path(__file__).resolve().parent


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Every known-item xfail is strict and names the exception its check raises, so
    it xfails only on that check; setup failures are KnownItemSetupError (_setup.py)."""
    loose = [
        item.nodeid
        for item in items
        if HERE in Path(item.path).resolve().parents
        for mark in item.iter_markers("xfail")
        if mark.kwargs.get("strict") is not True or "raises" not in mark.kwargs
    ]
    if loose:
        raise pytest.UsageError(f"known-item xfails need strict=True and raises=: {sorted(set(loose))}")
