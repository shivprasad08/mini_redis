"""Developer tasks without make (works the same in PowerShell, bash and zsh).

python scripts/dev.py test  [pytest args...]   # full suite (extra args go to pytest)
python scripts/dev.py lint                     # ruff check + ruff format --check + mypy
python scripts/dev.py fmt                      # ruff format + ruff check --fix (safe fixes only)
python scripts/dev.py proto                    # regenerate gRPC stubs
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable


def _run(*args: str) -> int:
    print("+", " ".join(args), flush=True)
    return subprocess.call(list(args), cwd=ROOT)


def test(extra: list[str]) -> int:
    return _run(PY, "-m", "pytest", *extra)


def lint(_: list[str]) -> int:
    codes = [
        _run(PY, "-m", "ruff", "check", "."),
        _run(PY, "-m", "ruff", "format", "--check", "."),
        _run(PY, "-m", "mypy"),
    ]
    return max(codes)


def fmt(_: list[str]) -> int:
    return max(_run(PY, "-m", "ruff", "format", "."), _run(PY, "-m", "ruff", "check", "--fix", "."))


def proto(_: list[str]) -> int:
    return _run(PY, str(ROOT / "scripts" / "gen_proto.py"))


COMMANDS = {"test": test, "lint": lint, "fmt": fmt, "proto": proto}


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in COMMANDS:
        print(__doc__)
        return 2
    return COMMANDS[argv[0]](argv[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
