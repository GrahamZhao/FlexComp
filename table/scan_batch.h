#ifndef TIMBERSAW_SCAN_BATCH_H_
#define TIMBERSAW_SCAN_BATCH_H_

#include <algorithm>
#include <cstdint>
#include <limits>
#include <map>
#include "table/format.h"

namespace TimberSaw {
// Both layouts map exclusive chunk end offsets to MRs. FlexComp additionally
// packs the source file number in the high 32 bits; dLSM uses uint32_t offsets.
// Return the safe contiguous byte count starting at this record, or zero for
// an invalid mapping. Never join different files, MRs, rkeys, or target nodes.
template <typename Offset>
uint64_t ScanBatchReadLimit(const std::map<Offset, ibv_mr*>& regions,
                           const BlockHandle& handle, uint64_t capacity) {
  const uint64_t offset = handle.offset();
  if (offset > std::numeric_limits<Offset>::max()) return 0;
  auto region = regions.upper_bound(static_cast<Offset>(offset));
  if (region == regions.end() || region->second == nullptr) return 0;
  const uint64_t end = region->first;
  if ((end >> 32) != (offset >> 32)) return 0;
  const uint64_t end_low = end & 0xffffffffULL;
  const uint64_t length = region->second->length;
  if (length > end_low || (offset & 0xffffffffULL) < end_low - length) return 0;
  return std::min<uint64_t>(end - offset, capacity);
}
}  // namespace TimberSaw
#endif
