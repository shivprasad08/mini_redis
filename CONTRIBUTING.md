# Contributing to mini-redis

## Setup

Python 3.11+ is required. On Windows use PowerShell; the commands are the same elsewhere.

```bash
python -m venv .venv
# Windows: .venv\Scripts\Activate.ps1    Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"
```

The install generates the gRPC stubs (`*_pb2.py`, `*_pb2_grpc.py`) from the `.proto` files
through a setuptools build hook (`setup.py`). They are gitignored. After editing a `.proto`
file, regenerate them with `python scripts/dev.py proto`.

## Running tests

```bash
python scripts/dev.py test            # whole suite
python scripts/dev.py test -k ledger  # extra arguments go to pytest
```

Each test has a 120 s timeout (`pytest-timeout`). Docker integration tests are opt-in:
`MINIREDIS_DOCKER_TESTS=1 pytest -m docker` (needs Docker running).

## Lint, format, types

```bash
python scripts/dev.py fmt    # ruff format + ruff check --fix (safe fixes only)
python scripts/dev.py lint   # ruff check, ruff format --check, mypy (what CI runs)
```

Install the git hooks once so this runs on every commit:

```bash
pre-commit install
```

## Commit style

[Conventional Commits](https://www.conventionalcommits.org/): `feat:`, `fix:`, `refactor:`,
`test:`, `docs:`, `chore:`, `ci:`, `style:`. Production-hardening work uses the `P<n>` milestone
prefix in the scope, for example `refactor(p2): split dispatcher into a command registry`.
Keep pure formatting in its own `style:` commit so logic diffs stay readable.

CI (`.github/workflows/ci.yml`) must be green: lint, tests on Linux/Windows/macOS × Python
3.11–3.13, a wheel install check and a Docker build.
