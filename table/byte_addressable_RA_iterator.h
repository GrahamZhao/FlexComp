#ifndef TIMBERSAW_BYTE_ADDRESSABLE_RA_ITERATOR_H
#define TIMBERSAW_BYTE_ADDRESSABLE_RA_ITERATOR_H

#include <mutex>
#include <string>

#include "TimberSaw/iterator.h"
#include "TimberSaw/options.h"
#include "table/iterator_wrapper.h"

struct ibv_mr;

namespace TimberSaw {
typedef Slice (*KVFunction)(void*, const ReadOptions&, const Slice&);
class BlockHandle;

// Byte-addressable tables store one complete internal key per index entry.
// Positioning and merging use that key; only value() fetches the physical KV.
class ByteAddressableRAIterator : public Iterator {
 public:
  ByteAddressableRAIterator(Iterator* index_iter, KVFunction block_function,
                           void* arg, const ReadOptions& options,
                           bool compute_side);
  ~ByteAddressableRAIterator() override;

  void Seek(const Slice& target) override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void Next() override;
  void Prev() override;

  bool Valid() const override;
  Slice key() const override;
  Slice value() const override;
  size_t value_size_hint() const override;
  Status status() const override;

 private:
  // Iterator motion requires external synchronization, as in Iterator's API.
  void RefreshPosition();
  void ResetBatch();
  uint64_t BatchReadSize(const BlockHandle& first, uint64_t limit) const;
  // The following helpers run with value_mutex_ held.
  void LoadValue() const;
  bool DecodeCurrentHandle(BlockHandle* handle) const;
  void SaveError(const Status& error) const;

  const bool compute_side_;
  const KVFunction kv_function_;
  void* const arg_;
  const ReadOptions options_;
  mutable IteratorWrapper index_iter_;
  // key() must remain stable during const value() index lookahead.
  std::string position_key_;
  bool sequential_value_ = false;
  mutable uint64_t batch_offset_ = 0;
  mutable uint64_t batch_size_ = 0;

  // Preserve the Iterator contract permitting simultaneous const calls. Each
  // iterator owns its buffer; no other merging child can overwrite this value.
  mutable std::mutex value_mutex_;
  mutable ibv_mr* read_mr_ = nullptr;
  mutable Status status_;
  mutable Slice value_;
  mutable bool value_loaded_ = false;
  mutable bool valid_ = false;
};
}  // namespace TimberSaw

#endif  // TIMBERSAW_BYTE_ADDRESSABLE_RA_ITERATOR_H
