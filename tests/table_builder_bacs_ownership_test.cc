// Heap-only ownership regression: no cluster or RDMA connection is required.
// The linker wraps Env::Default because Block's constructor accesses it even
// for owned heap blocks. Any unexpected Env IO would fail through the null delegate.
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include "TimberSaw/env.h"
#include "TimberSaw/filter_policy.h"
#include "TimberSaw/iterator.h"
#include "table/table_builder_bacs.h"
#include "table/block.h"
#include "db/dbformat.h"

class HeapTestEnv : public TimberSaw::EnvWrapper {
 public:
  HeapTestEnv() : EnvWrapper(nullptr) {}
  void Schedule(void (*)(void*), void*, TimberSaw::ThreadPoolType) override { std::abort(); }
  void JoinAllThreads(bool) override { std::abort(); }
  void SetBackgroundThreads(int, TimberSaw::ThreadPoolType) override { std::abort(); }
};

extern "C" TimberSaw::Env* __wrap__ZN9TimberSaw3Env7DefaultEv() {
  static HeapTestEnv env;
  return &env;
}
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "CHECK failed: %s:%d: %s\n", __FILE__, __LINE__, #x); std::abort(); } } while (0)

int main() {
  using namespace TimberSaw;
  InternalKeyComparator comparator(BytewiseComparator());
  std::unique_ptr<const FilterPolicy> policy(NewBloomFilterPolicy(10));
  Options options(true);
  options.env = __wrap__ZN9TimberSaw3Env7DefaultEv();
  options.comparator = &comparator;
  for (bool with_filter : {false, true}) {
    options.filter_policy = with_filter ? policy.get() : nullptr;
    for (int round = 0; round < 4; ++round) {
      std::unique_ptr<Block> index;
      std::unique_ptr<FullFilterBlockReader> filter;
      constexpr unsigned count = 16384;
      {
        TableBuilder_BACS builder(options, Compact, 2, false);
        for (unsigned i = 0; i < count; ++i) {
          char key[25]; std::snprintf(key, sizeof(key), "%024u", i);
          InternalKey internal(key, 1, kTypeValue);
          BlockHandle handle;
          handle.set_offset((uint64_t(1) << 32) | (uint64_t(i) * 440));
          handle.set_size(440);
          std::string value; handle.EncodeTo(&value);
          builder.AddIndex(internal.Encode(), value);
        }
        CHECK(builder.NumEntries() == count);
        CHECK(builder.FileSize() == uint64_t(count) * 440);
        index.reset(builder.IndexBlock());
        filter.reset(builder.FilterBlock());
        // Result blocks own deep copies. The builder must retain ownership
        // of its originals until destruction.
        builder.Abandon();
      }
      // Read every result after its builder has been destroyed: catches
      // use-after-free/double ownership as well as testing retained contents.
      CHECK(index != nullptr);
      CHECK(bool(filter) == with_filter);
      std::unique_ptr<Iterator> it(index->NewIterator(&comparator));
      unsigned seen = 0;
      for (it->SeekToFirst(); it->Valid(); it->Next(), ++seen) {
        char key[25]; std::snprintf(key, sizeof(key), "%024u", seen);
        InternalKey expected(key, 1, kTypeValue);
        CHECK(it->key() == expected.Encode());
        Slice encoded = it->value(); BlockHandle handle;
        CHECK(handle.DecodeFrom(&encoded).ok());
        CHECK(handle.offset() == ((uint64_t(1) << 32) | (uint64_t(seen) * 440)));
        CHECK(handle.size() == 440);
        if (filter) CHECK(filter->KeyMayMatch(key));
      }
      CHECK(it->status().ok()); CHECK(seen == count);
    }
    // Error/empty-output cleanup without extracting a result.
    { TableBuilder_BACS empty(options, Compact, 2, false); empty.Abandon(); }
  }
  std::puts("PASS: index/filter survive builder destruction; sanitizer checks ownership on exit");
}
