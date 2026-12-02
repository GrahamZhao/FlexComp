#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <vector>
#include "TimberSaw/env.h"
#include "db/version_edit.h"
#include "util/alignment_allocation_registry.h"
using namespace TimberSaw;
#define CHECK(x) do { if (!(x)) { fprintf(stderr,"CHECK %s:%d: %s\n",__FILE__,__LINE__,#x); abort(); } } while(0)
class TestEnv : public EnvWrapper {
 public: TestEnv():EnvWrapper(nullptr){}
 void Schedule(void(*)(void*),void*,ThreadPoolType)override{abort();}
 void JoinAllThreads(bool)override{abort();}
 void SetBackgroundThreads(int,ThreadPoolType)override{abort();}
};
extern "C" Env* __wrap__ZN9TimberSaw3Env7DefaultEv(){static TestEnv env;return &env;}
int main(){
 AlignmentAllocationRegistry registry;
 int storage=0; unsigned frees=0; uint64_t bytes=0;
 auto reclaim=[&](const AlignmentAllocationRegistry::Slot& s){CHECK(s.address==&storage);++frees;};
 const auto old=registry.Register(1,{{&storage,6,8192}});
 CHECK(!registry.Release(old,3,reclaim,&bytes));CHECK(frees==0);
 CHECK(!registry.Release(old+(1000ull<<8),1,reclaim,&bytes));
 CHECK(registry.Release(old,1,reclaim,&bytes));CHECK(bytes==8192&&frees==1);
 const auto replacement=registry.Register(1,{{&storage,6,8192}});
 CHECK(registry.Release(old,1,reclaim,&bytes));CHECK(bytes==0&&frees==1);
 CHECK(registry.Snapshot().live_tables==1);
 CHECK(registry.Release(replacement,1,reclaim,&bytes));CHECK(frees==2);
 const auto concurrent=registry.Register(1,{{&storage,6,8192}});
 std::vector<std::thread> workers;
 for(int i=0;i<16;++i)workers.emplace_back([&]{uint64_t b;CHECK(registry.Release(concurrent,1,reclaim,&b));});
 for(auto& t:workers)t.join();CHECK(frees==3);CHECK(registry.Snapshot().live_bytes==0);
 CHECK(registry.Snapshot().released_bytes==3*8192);
 // Actual metadata destructor and actual CN remote bitmap, without hardware.
 RDMA_Manager::node_id=1;
 config_t config={};auto manager=std::make_shared<RDMA_Manager>(config,8192);
 __wrap__ZN9TimberSaw3Env7DefaultEv()->rdma_mg=manager;
 char region[8192]={};ibv_mr mr={};mr.addr=region;mr.length=sizeof(region);
 auto* bitmap=new In_Use_Array(1,sizeof(region),&mr);
 CHECK(bitmap->allocate_memory_slot()==0);
 auto* per_node=new std::map<uint8_t,std::map<void*,In_Use_Array*>*>;
 auto* regions=new std::map<void*,In_Use_Array*>;(*regions)[region]=bitmap;(*per_node)[2]=regions;
 manager->Remote_Mem_Bitmap[FlushBuffer]=per_node;
 auto owner=std::make_shared<RemoteMemTableMetaData>(0,nullptr,2);
 owner->number=1; owner->physical_size=8192;
 owner->remote_data_mrs[8192]=new ibv_mr(mr);
 auto a=std::make_shared<RemoteMemTableMetaData>(0,nullptr,2);
 auto b=std::make_shared<RemoteMemTableMetaData>(0,nullptr,2);
 a->is_virtual=true;b->is_virtual=true;
 a->RetainReferencedParents({owner},{1}); b->RetainReferencedParents({a},{1});
 CHECK(b->parent_metas.size()==1 && b->parent_metas[0]==owner);
 auto newer=std::make_shared<RemoteMemTableMetaData>(0,nullptr,2);newer->number=2;
 auto output=std::make_shared<RemoteMemTableMetaData>(0,nullptr,2);output->is_virtual=true;
 output->RetainReferencedParents({a,newer},{2});
 CHECK(output->parent_metas.size()==1 && output->parent_metas[0]==newer);
 auto reader=b; // Old Version/iterator pin.
 owner.reset();a.reset();b.reset();CHECK(bitmap->used_slots()==1);
 reader.reset();CHECK(bitmap->used_slots()==0);CHECK(manager->remote_reclaimed_bytes_.load()==8192);
 // A decoded borrower must delete descriptors but never return the slot.
 CHECK(bitmap->allocate_memory_slot()==0);
 {auto borrowed=std::make_shared<RemoteMemTableMetaData>(0,nullptr,2);
  borrowed->borrowed_remote_maps=true;borrowed->remote_data_mrs[8192]=new ibv_mr(mr);}
 CHECK(bitmap->used_slots()==1);CHECK(manager->Deallocate_Remote_RDMA_Slot(region,2,FlushBuffer));
 // The existing manager destructor does not own-clean this thread-local helper.
 delete manager->read_buffer; manager->read_buffer=nullptr;
 output.reset(); newer.reset();
 __wrap__ZN9TimberSaw3Env7DefaultEv()->rdma_mg.reset();manager.reset();
 // Response must fit the CN's reply slot, including one data MR.
 CHECK(sizeof(AlignedTableReturnHeader)+sizeof(ChunkMRInfo)<=std::max(sizeof(RDMA_Request),sizeof(RDMA_Reply)));
 puts("PASS: pruned/flattened parents, shared parents/reader pin, borrowed metadata, duplicate/wrong-owner/stale-token releases, concurrent release, reply size");
}
