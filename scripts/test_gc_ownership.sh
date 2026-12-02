#!/usr/bin/env bash
set -euo pipefail
root_dir="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root_dir"
mkdir -p build/gc-ownership-test
${CXX:-c++} -std=c++17 -O1 -g -fno-omit-frame-pointer -fsanitize=address -fno-rtti \
  -DROCKSDB_SUPPORT_THREAD_LOCAL -DTimberSaw_PLATFORM_POSIX=1 -DNUMA -I. -Iinclude -Ibuild/include \
  tests/gc_ownership_test.cc db/version_edit.cc build/libTimberSaw.a \
  -Wl,--wrap=_ZN9TimberSaw3Env7DefaultEv -lprofiler -lcrc32c -lsnappy -libverbs -lnuma -lpthread \
  -o build/gc-ownership-test/test
ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 build/gc-ownership-test/test
