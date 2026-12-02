#!/usr/bin/env bash
set -euo pipefail
ROOT=/home/kvgroup/zgh/FlexComp
cd "$ROOT"
if [[ "${1:-}" == "--stop" ]]; then
    shift
    exec python3 "$ROOT/scripts/flexcomp_cluster.py" stop "$@"
fi
exec python3 "$ROOT/scripts/flexcomp_cluster.py" run "$@"
