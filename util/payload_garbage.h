#ifndef TIMBERSAW_PAYLOAD_GARBAGE_H_
#define TIMBERSAW_PAYLOAD_GARBAGE_H_
#include <cstdint>
#include <unordered_map>
#include <unordered_set>
#include <vector>
namespace TimberSaw {
// Counts record payload, never allocated capacity, indexes or filters. Live
// references are from the entire current Version, including siblings outside
// a proposed GC candidate. Owners are unique within one DB/shard.
struct PayloadReference {
  uint64_t owner, physical_bytes, referenced_bytes;
};
struct PayloadGarbageFile {
  std::vector<PayloadReference> references;
  bool valid = true;
};
struct PayloadGarbageEstimate {
  uint64_t physical_bytes=0, referenced_bytes=0, garbage_bytes=0, owners=0;
  bool valid=true;
  double ratio() const {
    return valid && physical_bytes ? double(garbage_bytes)/physical_bytes : 0;
  }
};
class PayloadGarbageAccounting {
 public:
  explicit PayloadGarbageAccounting(const std::vector<PayloadGarbageFile>& files) {
    for(const auto& file:files) {
      valid_=valid_ && file.valid;
      for(const auto& ref:file.references) {
        auto inserted=owners_.emplace(ref.owner,Owner{ref.physical_bytes,0});
        auto& owner=inserted.first->second;
        valid_=valid_ && owner.physical==ref.physical_bytes;
        owner.referenced+=ref.referenced_bytes;
      }
    }
    for(const auto& p:owners_)valid_=valid_ && p.second.referenced<=p.second.physical;
  }
  PayloadGarbageEstimate All() const {
    std::unordered_set<uint64_t> ids;
    for(const auto& p:owners_)ids.insert(p.first);
    return ForOwners(ids);
  }
  PayloadGarbageEstimate ForOwners(const std::unordered_set<uint64_t>& ids) const {
    PayloadGarbageEstimate result;result.valid=valid_;
    for(auto id:ids) {
      auto found=owners_.find(id);
      if(found==owners_.end()){result.valid=false;continue;}
      const auto& owner=found->second;
      ++result.owners;result.physical_bytes+=owner.physical;
      result.referenced_bytes+=owner.referenced;
      if(owner.physical>=owner.referenced)result.garbage_bytes+=owner.physical-owner.referenced;
    }
    return result;
  }
 private:
  struct Owner {uint64_t physical,referenced;};
  std::unordered_map<uint64_t,Owner> owners_;
  bool valid_=true;
};
} // namespace TimberSaw
#endif
