#ifndef TIMBERSAW_SPACE_GC_POLICY_H_
#define TIMBERSAW_SPACE_GC_POLICY_H_
#include <cstdint>
#include <unordered_map>
#include <unordered_set>
#include <vector>
namespace TimberSaw {
constexpr uint64_t kGcMiB = 1024ull * 1024;
inline uint64_t AlignmentDataCapacity(uint64_t bytes) {
  return bytes <= kGcMiB ? kGcMiB : bytes <= 4*kGcMiB ? 4*kGcMiB : 8*kGcMiB;
}
inline uint64_t AlignmentIndexCapacity(uint64_t bytes) {
  return bytes <= 64*1024 ? 64*1024 : bytes <= 384*1024 ? 384*1024 :
         bytes <= kGcMiB ? kGcMiB : 8*kGcMiB;
}
struct SpaceGcFile {
  uint64_t id, logical_bytes;
  std::vector<uint64_t> owners;
};
struct SpaceGcEstimate {
  uint64_t copy_bytes=0, output_bytes=0, pinned_bytes=0, reclaimable_bytes=0, net_bytes=0;
  double garbage_ratio=0, score=0;
};
inline SpaceGcEstimate EstimateSpaceGc(
    const std::vector<SpaceGcFile>& all, const std::vector<size_t>& selected,
    const std::unordered_map<uint64_t,uint64_t>& owner_bytes) {
  std::unordered_map<uint64_t,size_t> refs, selected_refs;
  for (const auto& file : all) for (auto id : file.owners) ++refs[id];
  SpaceGcEstimate e;
  for (auto i : selected) {
    const auto& file=all.at(i); e.copy_bytes += file.logical_bytes;
    // 7 MiB output payloads plus data/index/filter rounding and a tail per
    // input table. Reservation is intentionally conservative, not a counter.
    e.output_bytes += file.logical_bytes + file.logical_bytes/2 + 4*kGcMiB;
    for(auto id:file.owners) ++selected_refs[id];
  }
  for(const auto& pair:selected_refs) {
    const uint64_t bytes=owner_bytes.at(pair.first);
    e.pinned_bytes += bytes;
    if(pair.second==refs.at(pair.first))e.reclaimable_bytes += bytes;
  }
  // The caller supplies garbage_ratio from PayloadGarbageAccounting.
  // Slot slack, indexes and live sibling payload are not garbage records.
  if(e.reclaimable_bytes>e.output_bytes)e.net_bytes=e.reclaimable_bytes-e.output_bytes;
  if(e.copy_bytes)e.score=double(e.net_bytes)/e.copy_bytes;
  return e;
}
inline bool SpaceGcEligible(const SpaceGcEstimate& e, bool pressure,
                            double configured_garbage_ratio, uint64_t used,
                            uint64_t budget) {
  return e.copy_bytes && e.net_bytes>=64*kGcMiB &&
      e.garbage_ratio >= (pressure ? 0.15 : configured_garbage_ratio) &&
      used <= budget && e.output_bytes <= budget-used;
}
} // namespace TimberSaw
#endif
