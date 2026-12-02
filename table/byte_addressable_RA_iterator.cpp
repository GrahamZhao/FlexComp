#include "byte_addressable_RA_iterator.h"

#include <algorithm>
#include <limits>

#include "TimberSaw/env.h"
#include "TimberSaw/table.h"
#include "db/dbformat.h"
#include "table/format.h"
#include "table/scan_batch.h"
#include "table_memoryside.h"
#include "util/coding.h"

namespace TimberSaw {

ByteAddressableRAIterator::ByteAddressableRAIterator(
    Iterator* index_iter, KVFunction block_function, void* arg,
    const ReadOptions& options, bool compute_side)
    : compute_side_(compute_side),
      kv_function_(block_function),
      arg_(arg),
      options_(options),
      index_iter_(index_iter) {
#ifndef NDEBUG
  if (compute_side_) {
    assert(block_function == &Table::KVReader);
  } else {
    assert(block_function == &Table_Memory_Side::KVReader);
  }
#endif
}

ByteAddressableRAIterator::~ByteAddressableRAIterator() {
  if (read_mr_ != nullptr) {
    if (read_mr_->addr != nullptr) {
      Env::Default()->rdma_mg->Deallocate_Local_RDMA_Slot(read_mr_->addr,
                                                       DataChunk);
    }
    delete read_mr_;
  }
}

bool ByteAddressableRAIterator::Valid() const {
  std::lock_guard<std::mutex> lock(value_mutex_);
  return valid_;
}

Slice ByteAddressableRAIterator::key() const {
  std::lock_guard<std::mutex> lock(value_mutex_);
  assert(valid_);
  return Slice(position_key_);
}

Slice ByteAddressableRAIterator::value() const {
  std::lock_guard<std::mutex> lock(value_mutex_);
  // A failed lazy read invalidates the iterator. Repeated calls must not retry
  // the I/O or expose the previous entry's cached value.
  if (!valid_) return Slice();
  if (!value_loaded_) LoadValue();
  return valid_ && status_.ok() ? value_ : Slice();
}

size_t ByteAddressableRAIterator::value_size_hint() const {
  std::lock_guard<std::mutex> lock(value_mutex_);
  if (!valid_) return 0;
  if (value_loaded_) return value_.size();
  BlockHandle handle;
  if (!DecodeCurrentHandle(&handle)) return 0;
  return static_cast<size_t>(handle.size() - 2 * sizeof(uint32_t) -
                             index_iter_.key().size());
}

Status ByteAddressableRAIterator::status() const {
  std::lock_guard<std::mutex> lock(value_mutex_);
  SaveError(index_iter_.status());
  return status_;
}

void ByteAddressableRAIterator::SaveError(const Status& error) const {
  if (status_.ok() && !error.ok()) status_ = error;
  if (!status_.ok()) {
    valid_ = false;
    value_loaded_ = false;
    value_ = Slice();
  }
}

void ByteAddressableRAIterator::RefreshPosition() {
  std::lock_guard<std::mutex> lock(value_mutex_);
  value_loaded_ = false;
  value_ = Slice();
  valid_ = false;
  SaveError(index_iter_.status());
  if (!status_.ok() || !index_iter_.Valid()) return;

  // Unlike a block-table separator, this key must be a complete internal key.
  ParsedInternalKey parsed;
  if (!ParseInternalKey(index_iter_.key(), &parsed)) {
    SaveError(Status::Corruption("bad byte-addressable index internal key"));
    return;
  }
  position_key_.assign(index_iter_.key().data(), index_iter_.key().size());
  valid_ = true;
}

void ByteAddressableRAIterator::Seek(const Slice& target) {
  if (!status().ok()) return;
  ResetBatch();
  index_iter_.Seek(target);
  RefreshPosition();
}

void ByteAddressableRAIterator::SeekToFirst() {
  if (!status().ok()) return;
  ResetBatch();
  index_iter_.SeekToFirst();
  RefreshPosition();
}

void ByteAddressableRAIterator::SeekToLast() {
  if (!status().ok()) return;
  ResetBatch();
  index_iter_.SeekToLast();
  RefreshPosition();
}

void ByteAddressableRAIterator::Next() {
  if (!Valid()) return;
  sequential_value_ = value_loaded_;
  index_iter_.Next();
  RefreshPosition();
}

void ByteAddressableRAIterator::Prev() {
  if (!Valid()) return;
  ResetBatch();
  index_iter_.Prev();
  RefreshPosition();
}

void ByteAddressableRAIterator::ResetBatch() {
  sequential_value_ = false;
  batch_size_ = 0;
}

uint64_t ByteAddressableRAIterator::BatchReadSize(
    const BlockHandle& first, uint64_t limit) const {
  // Only inspect the local index. Never call a future candidate's value().
  // Limit lookahead work as well as network bytes; a discontinuity ends a batch.
  uint64_t bytes = first.size();
  for (unsigned count = 1; count < 16 && bytes < limit; ++count) {
    index_iter_.Next();
    if (!index_iter_.Valid()) break;
    BlockHandle next;
    Slice encoded = index_iter_.value();
    if (!next.DecodeFrom(&encoded).ok() ||
        first.offset() > std::numeric_limits<uint64_t>::max() - bytes ||
        next.offset() != first.offset() + bytes ||
        next.size() < 2 * sizeof(uint32_t) + index_iter_.key().size() ||
        next.size() > limit - bytes) break;
    ParsedInternalKey parsed;
    if (!ParseInternalKey(index_iter_.key(), &parsed)) break;
    bytes += next.size();
  }
  const Status looked_ahead = index_iter_.status();
  index_iter_.Seek(Slice(position_key_));
  SaveError(looked_ahead);
  SaveError(index_iter_.status());
  if (status_.ok() && (!index_iter_.Valid() ||
                      index_iter_.key() != Slice(position_key_))) {
    SaveError(Status::Corruption("batch lookahead failed to restore index"));
  }
  return bytes;
}

bool ByteAddressableRAIterator::DecodeCurrentHandle(BlockHandle* handle) const {
  Slice encoded_handle = index_iter_.value();
  const Status decoded = handle->DecodeFrom(&encoded_handle);
  if (!decoded.ok()) {
    SaveError(decoded);
    return false;
  }
  const uint64_t header_bytes = 2 * sizeof(uint32_t);
  const uint64_t key_bytes = index_iter_.key().size();
  if (handle->size() < header_bytes ||
      key_bytes > handle->size() - header_bytes ||
      handle->size() - header_bytes - key_bytes >
          std::numeric_limits<size_t>::max()) {
    SaveError(Status::Corruption("bad byte-addressable index record size"));
    return false;
  }
  // Reject impossible lengths before DBIter uses the hint for read sampling;
  // a corrupt huge handle must not cause unbounded sampling work or any read.
  if (compute_side_ && handle->size() >
                           Env::Default()->rdma_mg->name_to_chunksize.at(DataChunk)) {
    SaveError(Status::Corruption("byte-addressable KV record exceeds DataChunk"));
    return false;
  }
  return true;
}

void ByteAddressableRAIterator::LoadValue() const {
  BlockHandle data_handle;
  if (!DecodeCurrentHandle(&data_handle)) return;
  Slice record;
  if (compute_side_) {
    Table* table = reinterpret_cast<Table*>(arg_);
    auto table_meta = table->rep->remote_table.lock();
    if (!table_meta) {
      SaveError(Status::NotFound("remote table metadata is unavailable"));
      return;
    }

    if (read_mr_ == nullptr) {
      read_mr_ = new ibv_mr{};
      Env::Default()->rdma_mg->Allocate_Local_RDMA_Slot(*read_mr_, DataChunk);
    }
    // A cached span belongs to this table and this iterator's private MR.
    // Motion only changes index state; all data reads remain in value().
    const uint64_t offset = data_handle.offset();
    const uint64_t size = data_handle.size();
    if (batch_size_ != 0 && offset >= batch_offset_ &&
        offset - batch_offset_ <= batch_size_ &&
        size <= batch_size_ - (offset - batch_offset_)) {
      record = Slice(static_cast<const char*>(read_mr_->addr) +
                         (offset - batch_offset_), static_cast<size_t>(size));
    } else {
      batch_size_ = 0;
      const uint64_t capacity = std::min<uint64_t>(
          read_mr_->length,
          Env::Default()->rdma_mg->name_to_chunksize.at(DataChunk));
      // Preserve ReadKVPair's trailer reserve, although RA records have none.
      const uint64_t limit = ScanBatchReadLimit(table_meta->remote_data_mrs,
          data_handle, capacity > kBlockTrailerSize ? capacity - kBlockTrailerSize : 0);
      if (limit < size) {
        SaveError(Status::Corruption("byte-addressable KV outside remote MR"));
        return;
      }
      BlockHandle read_handle = data_handle;
      if (sequential_value_) {
        read_handle.set_size(BatchReadSize(data_handle,
            std::min<uint64_t>(limit, 64 * 1024)));
        if (!status_.ok()) return;
      }
      const Status read_status = ReadKVPair(&table_meta->remote_data_mrs,
          options_, read_handle, &record, table_meta->shard_target_node_id, read_mr_);
      if (!read_status.ok()) {
        SaveError(read_status);
        return;
      }
      if (record.size() != read_handle.size()) {
        SaveError(Status::Corruption("short byte-addressable batch read"));
        return;
      }
      batch_offset_ = offset;
      batch_size_ = read_handle.size();
      record = Slice(record.data(), static_cast<size_t>(size));
    }
  } else {
    // The MN callback returns physical local memory pinned by Table_Memory_Side
    // and its shared metadata. Preserve that stable view without an extra copy.
    record = (*kv_function_)(arg_, options_, index_iter_.value());
  }

  uint32_t key_size = 0;
  uint32_t value_size = 0;
  if (!GetFixed32(&record, &key_size) || !GetFixed32(&record, &value_size) ||
      key_size > record.size() || value_size != record.size() - key_size) {
    SaveError(Status::Corruption("bad byte-addressable iterator record length"));
    return;
  }

  const Slice physical_key(record.data(), key_size);
  if (physical_key != Slice(position_key_)) {
    SaveError(Status::Corruption("byte-addressable index/record key mismatch"));
    return;
  }
  record.remove_prefix(key_size);
  value_ = record;
  value_loaded_ = true;
}

}  // namespace TimberSaw
