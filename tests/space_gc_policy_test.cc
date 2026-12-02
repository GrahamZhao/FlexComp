#include <cstdio>
#include <cstdlib>
#include "util/space_gc_policy.h"
using namespace TimberSaw;
#define CHECK(x) do { if(!(x)){std::fprintf(stderr,"CHECK failed %d: %s\n",__LINE__,#x);std::abort();} }while(0)
int main(){
 constexpr uint64_t G=1ull<<30;
 std::vector<SpaceGcFile> files={{1,G,{10}},{2,G,{10}},{3,G,{20}}};
 std::unordered_map<uint64_t,uint64_t> owners={{10,8*G},{20,4*G}};
 auto partial=EstimateSpaceGc(files,{0},owners);
 CHECK(partial.pinned_bytes==8*G);CHECK(partial.reclaimable_bytes==0);CHECK(partial.net_bytes==0);
 auto group=EstimateSpaceGc(files,{0,1},owners);group.garbage_ratio=0.75;
 CHECK(group.pinned_bytes==8*G);CHECK(group.reclaimable_bytes==8*G);CHECK(group.copy_bytes==2*G);
 CHECK(SpaceGcEligible(group,false,0.40,72*G,128*G));
 CHECK(!SpaceGcEligible(group,true,0.40,127*G,128*G));
 auto all=EstimateSpaceGc(files,{0,1,2},owners);CHECK(all.reclaimable_bytes==12*G);
 // Pressure may reclaim profitable candidates below the normal garbage gate.
 auto modest=EstimateSpaceGc({{1,5*G/2,{10}}},{0},{{10,4*G}});
 CHECK(modest.net_bytes>0);CHECK(modest.garbage_ratio==0);
 modest.garbage_ratio=0.375;
 CHECK(!SpaceGcEligible(modest,false,0.40,72*G,128*G));
 CHECK(SpaceGcEligible(modest,true,0.40,72*G,128*G));
 CHECK(!SpaceGcEligible({},true,0.40,72*G,128*G));
 CHECK(AlignmentDataCapacity(kGcMiB)==kGcMiB);
 CHECK(AlignmentDataCapacity(kGcMiB+1)==4*kGcMiB);
 CHECK(AlignmentDataCapacity(4*kGcMiB)==4*kGcMiB);
 CHECK(AlignmentDataCapacity(4*kGcMiB+1)==8*kGcMiB);
 CHECK(AlignmentIndexCapacity(64*1024)==64*1024);
 CHECK(AlignmentIndexCapacity(64*1024+1)==384*1024);
 CHECK(AlignmentIndexCapacity(384*1024+1)==kGcMiB);
 CHECK(AlignmentIndexCapacity(kGcMiB+1)==8*kGcMiB);
 std::puts("PASS: shared-owner accounting, net reclamation, pressure gate, copy budget, data/index size boundaries");
}
