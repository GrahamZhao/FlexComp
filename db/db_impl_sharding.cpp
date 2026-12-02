#include "util/flexcomp_stats.h"
//
// Created by ruihong on 6/12/22.
//

#include "db_impl_sharding.h"

namespace TimberSaw {

namespace {

bool ParseBreakdownLine(const std::string& input, const char* key,
                        unsigned long long* value) {
  const std::string prefix = std::string(key) + ":";
  const auto pos = input.find(prefix);
  if (pos == std::string::npos) {
    return false;
  }
  return std::sscanf(input.c_str() + pos + prefix.size(), " %llu", value) == 1;
}

}  // namespace

DBImpl_Sharding::DBImpl_Sharding(const Options& options, const std::string& dbname) {
    assert(options.StringShardInfo->size() != 0);
    for (auto iter : *options.StringShardInfo) {
      Shard_Info.emplace_back(iter.first, iter.second);
    }
    for(const auto& iter : Shard_Info) {
      std::cout << "shard range :" << iter.second << "~" << iter.first << std::endl;
      //We can not set the target node id in DBImpl because we don't know what should be
      // the node id corresponding with this shard. (Is that true?) Probably not.

      // Now the shards are assigned to target memory nodes in a strictly round robin manner
      // according to the upper bound of shard. the third argument we set as 0,
      // to overload the function. The overloaded initial function will not create message
      // handling thread.
      auto sharded_db =
          new DBImpl(options, dbname, iter.second, iter.first);
      std::cout << "sharded db created" << std::endl;
      shards_pool.insert({iter.second, sharded_db});
    }
    int i = 0;
    int memory_node_num = Env::Default()->rdma_mg->memory_nodes.size();
    int target_mem_node_id = 0;
    for(auto & iter : shards_pool){
      target_mem_node_id = 2*(i%memory_node_num);
      assert(i < 256);
      iter.second->WaitForComputeMessageHandlingThread(target_mem_node_id, i);
      i++;
    }
    std::cout << "All shards have set up message handling thread" << std::endl;
    // you should not combine this two loops together because there is a wait function.
//    for(auto & iter : shards_pool){
//      iter.second->Wait_for_client_message_hanlding_setup();
//    }
}
DBImpl_Sharding::~DBImpl_Sharding() {
  for(auto iter : shards_pool){
//    delete[] iter.first.data();
    delete iter.second;
  }
}
Status DBImpl_Sharding::Put(const WriteOptions& options, const Slice& key,
                            const Slice& value) {
  DBImpl* db;
  if(Get_Target_Shard(db, key)){
    WriteBatch batch;
    batch.Put(key, value);
    assert(key.compare(db->lower_bound) >= 0);
    assert(key.compare(db->upper_bound) < 0);
    return db->Write(options, &batch);
  }else{
    // forward to other shards
    assert(false);
    return Status::Corruption("Shard not found\n");
  }

}
Status DBImpl_Sharding::Delete(const WriteOptions& options, const Slice& key) {
  DBImpl* db;
  if(Get_Target_Shard(db, key)){
    WriteBatch batch;
    batch.Delete(key);
    return db->Write(options, &batch);
  }else{
    // forward to other shards
    assert(false);
    return Status::Corruption("Shard not found\n");
  }

}
Status DBImpl_Sharding::Write(const WriteOptions& options,
                              WriteBatch* updates) {
  DBImpl* db = nullptr;
//  assert(false);
  //TODO: cross shard batch should be atomic.
  Slice first_key = updates->ParseFirst();
  assert(first_key.size() >0);
  if(Get_Target_Shard(db, first_key)){
    return db->Write(options, updates);
  }else{
    assert(false);
    return Status::Corruption("Shard not found\n");
  }

}
Status DBImpl_Sharding::Get(const ReadOptions& options, const Slice& key,
                            std::string* value) {
  DBImpl* db;
  if(Get_Target_Shard(db, key)){
    return db->Get(options, key, value);
  }else{
    assert(false);
    return Status::Corruption("Shard not found\n");
  }

}

Iterator* DBImpl_Sharding::NewIterator(const ReadOptions& options, const Slice& key) {
  // printf("DEBUG [Shard-1]: Sharding::NewIterator (with key: %s)\n", key.ToString().c_str());
  
  DBImpl* db = nullptr;
  if (Get_Target_Shard(db, key)) {
    if (db == nullptr) {
      printf("🚨 FATAL [Shard-1.1]: Get_Target_Shard returned true but db is NULL!\n");
      return nullptr;
    }
    // printf("DEBUG [Shard-1.2]: Routing to specific shard at %p\n", db);
    return db->NewIterator(options);
  } else {
    printf("🚨 FATAL [Shard-1.3]: Get_Target_Shard failed for key %s\n", key.ToString().c_str());
    assert(false);
  }

  // 这里的兜底逻辑其实永远不该走到
  db = shards_pool.begin()->second;
  return db->NewIterator(options);
}

Iterator* DBImpl_Sharding::NewIterator(const ReadOptions& options) {
  printf("DEBUG [Shard-2]: Sharding::NewIterator (No key, total shards: %zu)\n", shards_pool.size());

  if (shards_pool.empty()) {
    printf("🚨 FATAL [Shard-2.1]: shards_pool is EMPTY! Cannot create iterator.\n");
    return nullptr;
  }

  DBImpl* db = shards_pool.begin()->second;
  if (db == nullptr) {
    printf("🚨 FATAL [Shard-2.2]: First shard in pool is NULL!\n");
    return nullptr;
  }

  printf("DEBUG [Shard-2.3]: Creating iterator for the first shard.\n");
  return db->NewIterator(options);
}
//#ifdef BYTEADDRESSABLE
//Iterator* DBImpl_Sharding::NewSEQIterator(const ReadOptions& options) {
//  DBImpl* db = shards_pool.begin()->second;
//
//  return db->NewSEQIterator(options);
//}
//#endif
const Snapshot* DBImpl_Sharding::GetSnapshot() {
  //TODO: This is vital for the cross shard transaction.
  return nullptr;
}
void DBImpl_Sharding::ReleaseSnapshot(const Snapshot* snapshot) {}
bool DBImpl_Sharding::GetProperty(const Slice& property, std::string* value) {
  value->clear();
  // This is one process-wide snapshot, not a sum over shards.
  if (property == Slice("TimberSaw.flexcomp-stats")) {
    *value = FlexCompStats::Get().Snapshot(RDMA_Manager::node_id);
    return true;
  }
  if (property == Slice("TimberSaw.version-space")) {
    // Concatenate shard JSON objects; aggregation happens in offline analysis.
    std::string out = "{\"shards\":[";
    bool first = true;
    for (const auto& iter : shards_pool) {
      std::string shard_value;
      if (!iter.second->GetProperty(property, &shard_value)) return false;
      if (!first) out += ',';
      first = false;
      out += shard_value;
    }
    out += "]}";
    *value = out;
    return true;
  }
  if (property == Slice("TimberSaw.approximate-memory-usage")) {
    unsigned long long total_usage = 0;
    for (const auto& iter : shards_pool) {
      std::string shard_value;
      if (!iter.second->GetProperty(property, &shard_value)) {
        return false;
      }
      total_usage += std::strtoull(shard_value.c_str(), nullptr, 10);
    }
    *value = std::to_string(total_usage);
    return true;
  }

  if (property == Slice("TimberSaw.memory-usage-breakdown")) {
    unsigned long long memtable_usage = 0;
    unsigned long long mutable_memtable_usage = 0;
    unsigned long long immutable_memtable_usage = 0;
    unsigned long long table_cache_entries = 0;
    unsigned long long table_cache_local_usage = 0;
    unsigned long long data_cache_usage = 0;
    unsigned long long total_usage = 0;

    for (const auto& iter : shards_pool) {
      std::string shard_value;
      if (!iter.second->GetProperty(property, &shard_value)) {
        return false;
      }

      unsigned long long parsed = 0;
      if (ParseBreakdownLine(shard_value, "memtable_bytes", &parsed)) {
        memtable_usage += parsed;
      }
      if (ParseBreakdownLine(shard_value, "mutable_memtable_bytes", &parsed)) {
        mutable_memtable_usage += parsed;
      }
      if (ParseBreakdownLine(shard_value, "immutable_memtable_bytes", &parsed)) {
        immutable_memtable_usage += parsed;
      }
      if (ParseBreakdownLine(shard_value, "table_cache_entries", &parsed)) {
        table_cache_entries += parsed;
      } else if (ParseBreakdownLine(shard_value, "table_cache_bytes", &parsed)) {
        table_cache_entries += parsed;
      }
      if (ParseBreakdownLine(shard_value, "table_cache_local_bytes", &parsed)) {
        table_cache_local_usage += parsed;
      }
      if (ParseBreakdownLine(shard_value, "data_cache_bytes", &parsed)) {
        data_cache_usage += parsed;
      }
      if (ParseBreakdownLine(shard_value, "total_tracked_bytes", &parsed)) {
        total_usage += parsed;
      }
    }

    char buf[512];
    std::snprintf(
        buf, sizeof(buf),
        "memtable_bytes: %llu\n"
        "  mutable_memtable_bytes: %llu\n"
        "  immutable_memtable_bytes: %llu\n"
        "table_cache_entries: %llu\n"
        "table_cache_local_bytes: %llu\n"
        "data_cache_bytes: %llu\n"
        "total_tracked_bytes: %llu",
        memtable_usage, mutable_memtable_usage, immutable_memtable_usage,
        table_cache_entries, table_cache_local_usage, data_cache_usage,
        total_usage);
    value->append(buf);
    return true;
  }

  if (shards_pool.empty()) {
    return false;
  }
  return shards_pool.begin()->second->GetProperty(property, value);
}
void DBImpl_Sharding::GetApproximateSizes(const Range* range, int n,
                                          uint64_t* sizes) {
  //Not implemented
}
void DBImpl_Sharding::CompactRange(const Slice* begin, const Slice* end) {
  //Not implemented
  assert(false);
}
void DBImpl_Sharding::WaitforAllbgtasks(bool clear_mem) {
  for(auto iter : shards_pool){
    iter.second->WaitforAllbgtasks(clear_mem);
  }
}
}
