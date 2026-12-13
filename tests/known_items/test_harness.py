"""Item (l): a pytest process that hangs after its tests must fail with stacks.

The hang seen once locally (docs/chaos/flaky_tests.md) came after the last test had
passed, where pytest-timeout does not reach. tests/conftest.py arms faulthandler's
watchdog in pytest_sessionfinish; this proves it fires for a hang in interpreter
shutdown (joining a non-daemon thread), the phase that follows the session.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

HANGS_AT_EXIT = """
import threading

def test_passes_then_leaves_a_thread_that_never_ends():
    threading.Thread(target=threading.Event().wait, daemon=False).start()
"""


def test_l_a_hang_after_the_session_is_dumped_and_ends_the_process(tmp_path: Path) -> None:
    (tmp_path / "test_hang.py").write_text(HANGS_AT_EXIT, encoding="utf-8")
    env = {**os.environ, "MINIREDIS_TEST_EXIT_DEADLINE": "3", "PYTHONPATH": str(ROOT)}
    started = time.monotonic()
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "tests.conftest",
            "-p",
            "no:cacheprovider",
            "--rootdir",
            str(tmp_path),
            str(tmp_path / "test_hang.py"),
        ],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    elapsed = time.monotonic() - started
    assert "1 passed" in proc.stdout, proc.stdout
    assert proc.returncode != 0, "the watchdog ends the process with a failure"
    assert "Timeout (0:00:03)!" in proc.stderr, proc.stderr
    assert "threading.py" in proc.stderr, "the dump shows where shutdown is stuck"
    assert elapsed < 45
