#!/usr/bin/env bash
set -euo pipefail
ROOT=/home/kvgroup/zgh/FlexComp
cd "$ROOT"
exec python3 "$ROOT/scripts/flexcomp_cluster.py" stop "$@"
