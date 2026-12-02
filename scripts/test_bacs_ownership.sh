#!/usr/bin/env bash
set -euo pipefail
root_dir="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root_dir"
output_dir="${1:-build/bacs-ownership-test}"
mkdir -p "$output_dir"
${CXX:-c++} -std=c++17 -O1 -g -fno-omit-frame-pointer -fsanitize=address \
  -fno-rtti -DROCKSDB_SUPPORT_THREAD_LOCAL -DTimberSaw_PLATFORM_POSIX=1 -DNUMA \
  -I. -Iinclude -Ibuild/include \
  tests/table_builder_bacs_ownership_test.cc \
  table/table_builder_bacs.cpp table/block_builder.cc table/block.cc table/full_filter_block.cc \
  build/libTimberSaw.a -Wl,--wrap=_ZN9TimberSaw3Env7DefaultEv \
  -lprofiler -lcrc32c -lsnappy -libverbs -lnuma -lpthread \
  -o "$output_dir/test"
ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 "$output_dir/test"
