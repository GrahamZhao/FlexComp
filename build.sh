#!/usr/bin/env bash
set -euo pipefail
ROOT=/home/kvgroup/zgh/FlexComp
cd "$ROOT"
cmake -S "$ROOT" -B "$ROOT/build" \
  -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS=-std=c++17 \
  -DENABLE_ASAN=OFF -DTimberSaw_BUILD_TESTS=ON -DTimberSaw_BUILD_BENCHMARKS=ON
cmake --build "$ROOT/build" --target ycsbc Server db_bench -j "${BUILD_JOBS:-4}"
