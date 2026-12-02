#include <cstdio>
#include <cstdlib>
#include "util/payload_garbage.h"
#include "util/space_gc_policy.h"
using namespace TimberSaw;
#define CHECK(x) do{if(!(x)){std::fprintf(stderr,"CHECK failed line %d: %s\n",__LINE__,#x);std::abort();}}while(0)
int main(){
 // One loaded owner split into sixteen virtual siblings: no discarded bytes.
 std::vector<PayloadGarbageFile> split(16);
 for(auto& f:split)f.references.push_back({10,16000,1000});
 PayloadGarbageAccounting load(split);
 auto a=load.All();CHECK(a.valid);CHECK(a.owners==1);CHECK(a.physical_bytes==16000);
 CHECK(a.referenced_bytes==16000);CHECK(a.garbage_bytes==0);CHECK(a.ratio()==0);
 // A partial candidate must include the live bytes of siblings outside it.
 CHECK(load.ForOwners({10}).ratio()==0);
 // Remove half the references via index merge; garbage becomes 50%.
 for(auto& f:split)f.references[0].referenced_bytes=500;
 a=PayloadGarbageAccounting(split).All();CHECK(a.valid);CHECK(a.garbage_bytes==8000);CHECK(a.ratio()==0.5);
 // Owner 20 remains a physical current table and contributes no garbage.
 split.push_back({{{20,4000,4000}},true});
 PayloadGarbageAccounting mixed(split);a=mixed.All();CHECK(a.physical_bytes==20000);
 CHECK(a.referenced_bytes==12000);CHECK(a.ratio()==0.4);
 CHECK(mixed.ForOwners({20}).ratio()==0);CHECK(mixed.ForOwners({10}).ratio()==0.5);
 // Physical GC output replaces a virtual reference: old owner is still pinned
 // by its sibling, so copied-away payload in the old owner is now dead there.
 std::vector<PayloadGarbageFile> partial={{{{10,16000,8000}},true},{{{30,8000,8000}},true}};
 a=PayloadGarbageAccounting(partial).All();CHECK(a.physical_bytes==24000);CHECK(a.garbage_bytes==8000);
 // Once the last old-owner reference disappears, exclude that freed owner.
 a=PayloadGarbageAccounting({{{{30,8000,8000}},true}}).All();CHECK(a.ratio()==0);CHECK(a.physical_bytes==8000);
 // Empty DB, variable record lengths, and invalid metadata are explicit.
 a=PayloadGarbageAccounting({}).All();CHECK(a.valid&&a.ratio()==0);
 a=PayloadGarbageAccounting({{{{40,997,111},{41,31,31}},true},{{{40,997,886}},true}}).All();CHECK(a.valid&&a.garbage_bytes==0);
 CHECK(!PayloadGarbageAccounting({{{{1,100,101}},true}}).All().valid);
 CHECK(!PayloadGarbageAccounting({{{{1,100,20}},true},{{{1,99,20}},true}}).All().valid);
 CHECK(!PayloadGarbageAccounting({{{{1,100,20}},false}}).All().valid);
 CHECK(!load.ForOwners({999}).valid);
 // Allocator slack must never supply a record-garbage trigger on its own.
 const uint64_t G=1ull<<30;
 auto e=EstimateSpaceGc({{1,G,{10}}},{0},{{10,8*G}});
 CHECK(e.net_bytes>0);CHECK(e.garbage_ratio==0);
 CHECK(!SpaceGcEligible(e,false,0.4,18*G,64*G));
 CHECK(!SpaceGcEligible(e,true,0.4,18*G,64*G));
 e.garbage_ratio=0.5;CHECK(SpaceGcEligible(e,false,0.4,18*G,64*G));
 std::puts("PASS: shared load owners, outside-candidate siblings, discarded references, physical tables, partial consolidation, variable lengths, invalid accounting, slot-slack separation");
}
