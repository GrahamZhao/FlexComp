#ifndef TIMBERSAW_ALIGNMENT_ALLOCATION_REGISTRY_H_
#define TIMBERSAW_ALIGNMENT_ALLOCATION_REGISTRY_H_
#include <cstdint>
#include <map>
#include <mutex>
#include <vector>
namespace TimberSaw {
// Run-local allocation identities. Tokens are never reused, even when addresses
// are reused; low bits bind a token to the requesting CN. No address-only frees.
class AlignmentAllocationRegistry {
 public:
  struct Slot { void* address; int pool; uint64_t bytes; };
  struct Usage { uint64_t live_tables, live_bytes, allocated_bytes, released_bytes,
                        released_tables, duplicate_releases, rejected_releases; };
  uint64_t Register(uint8_t owner, std::vector<Slot> slots) {
    std::lock_guard<std::mutex> lock(mutex_);
    const uint64_t id = (++sequence_ << 8) | owner;
    for (const auto& slot : slots) { live_bytes_ += slot.bytes; allocated_bytes_ += slot.bytes; }
    allocations_.emplace(id, std::move(slots));
    return id;
  }
  // Free each table's slots as one acknowledged batch. Hold the registry lock
  // until completion so a duplicate cannot be acknowledged before the free.
  template <typename Reclaim>
  bool Release(uint64_t id, uint8_t owner, Reclaim reclaim, uint64_t* bytes) {
    std::lock_guard<std::mutex> lock(mutex_);
    *bytes = 0;
    if (id == 0 || uint8_t(id) != owner || (id >> 8) > sequence_) {
      ++rejected_releases_; return false;
    }
    auto it = allocations_.find(id);
    if (it == allocations_.end()) { ++duplicate_releases_; return true; }
    for (const auto& slot : it->second) { reclaim(slot); *bytes += slot.bytes; }
    live_bytes_ -= *bytes; released_bytes_ += *bytes; ++released_tables_;
    allocations_.erase(it);
    return true;
  }
  Usage Snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return {allocations_.size(), live_bytes_, allocated_bytes_, released_bytes_,
            released_tables_, duplicate_releases_, rejected_releases_};
  }
 private:
  mutable std::mutex mutex_;
  std::map<uint64_t, std::vector<Slot>> allocations_;
  uint64_t sequence_ = 0, live_bytes_ = 0, allocated_bytes_ = 0,
           released_bytes_ = 0, released_tables_ = 0,
           duplicate_releases_ = 0, rejected_releases_ = 0;
};
}  // namespace TimberSaw
#endif
