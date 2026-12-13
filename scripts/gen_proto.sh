#!/usr/bin/env bash
# Thin wrapper: stub generation lives in scripts/gen_proto.py (works from PowerShell too).
set -e
cd "$(dirname "$0")/.."
exec python scripts/gen_proto.py "$@"
