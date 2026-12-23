"""Item (l): a pytest process that hangs after its tests must fail with stacks.

The hang seen once locally (docs/chaos/flaky_tests.md) came after the last test had
passed, where pytest-timeout does not reach. tests/conftest.py arms faulthandler's
watchdog in pytest_sessionfinish; this proves it fires for a hang in interpreter
shutdown (joining a non-daemon thread), the phase that follows the session. A second
watchdog bounds each phase of a test.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

HANGS_AT_EXIT = """
import threading

def test_passes_then_leaves_a_thread_that_never_ends():
    threading.Thread(target=threading.Event().wait, daemon=False).start()
"""


HANGS_IN_CALL = """
import threading

def test_whose_timeout_was_swallowed():
    threading.Event().wait()
"""

HANGS_IN_TEARDOWN_AFTER_A_FAILURE = """
import threading
import pytest

@pytest.fixture
def stuck():
    yield
    threading.Event().wait()

def test_fails_like_a_timeout(stuck):
    pytest.fail("timed out")
"""


def _run_pytest(tmp_path: Path, source: str, **env: str) -> tuple[subprocess.CompletedProcess[str], float]:
    (tmp_path / "test_hang.py").write_text(source, encoding="utf-8")
    command = [sys.executable, "-m", "pytest", "-q", "-p", "tests.conftest", "-p", "no:cacheprovider"]
    started = time.monotonic()
    proc = subprocess.run(
        [*command, "--rootdir", str(tmp_path), str(tmp_path / "test_hang.py")],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT), **env},
        capture_output=True,
        text=True,
        timeout=60,
    )
    return proc, time.monotonic() - started


def test_l_a_hang_after_the_session_is_dumped_and_ends_the_process(tmp_path: Path) -> None:
    proc, elapsed = _run_pytest(tmp_path, HANGS_AT_EXIT, MINIREDIS_TEST_EXIT_DEADLINE="3")
    assert "1 passed" in proc.stdout, proc.stdout
    assert proc.returncode != 0, "the watchdog ends the process with a failure"
    assert "Timeout (0:00:03)!" in proc.stderr, proc.stderr
    assert "threading.py" in proc.stderr, "the dump shows where shutdown is stuck"
    assert elapsed < 45


@pytest.mark.parametrize(
    ("source", "frame"),
    [(HANGS_IN_CALL, "test_whose_timeout_was_swallowed"), (HANGS_IN_TEARDOWN_AFTER_A_FAILURE, "in stuck")],
    ids=["call", "teardown-after-a-failure"],
)
def test_a_test_that_outlives_its_timeout_ends_the_process(tmp_path: Path, source: str, frame: str) -> None:
    """pytest-timeout fires once, and an asyncio callback can swallow it (CI run 50843247585:
    20 minutes until the job limit). The sources here run without pytest-timeout."""
    proc, elapsed = _run_pytest(tmp_path, source, MINIREDIS_TEST_PHASE_DEADLINE="3")
    assert proc.returncode != 0
    assert "Timeout (0:00:03)!" in proc.stderr, proc.stderr
    assert frame in proc.stderr, "the dump shows what hangs"
    assert elapsed < 45
