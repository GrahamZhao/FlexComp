// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/table_cache.h"

#include "db/filename.h"
#include "table/table_memoryside.h"
#include <utility>

#include "TimberSaw/env.h"
#include "TimberSaw/table.h"

#include "util/coding.h"

namespace TimberSaw {
#ifdef PROCESSANALYSIS
std::atomic<uint64_t> TableCache::GetTimeElapseSum = 0;
std::atomic<uint64_t> TableCache::GetNum = 0;
std::atomic<uint64_t> TableCache::filtered = 0;
std::atomic<uint64_t> TableCache::not_filtered = 0;
std::atomic<uint64_t> TableCache::DataBinarySearchTimeElapseSum = 0;
std::atomic<uint64_t> TableCache::IndexBinarySearchTimeElapseSum = 0;
std::atomic<uint64_t> TableCache::DataBlockFetchBeforeCacheElapseSum = 0;
std::atomic<uint64_t> TableCache::foundNum = 0;

std::atomic<uint64_t> TableCache::cache_hit_look_up_time = 0;
std::atomic<uint64_t> TableCache::cache_miss_block_fetch_time = 0;
std::atomic<uint64_t> TableCache::cache_hit = 0;
std::atomic<uint64_t> TableCache::cache_miss = 0;
#endif
struct SSTable {
//  RandomAccessFile* file;
//  std::weak_ptr<RemoteMemTableMetaData> remote_table;
  Table* table_compute = nullptr;
  Table_Memory_Side* table_memory = nullptr;
#ifdef DMTREE_MEMORY_USAGE
  std::atomic<uint64_t>* entry_count = nullptr;
  std::atomic<uint64_t>* local_bytes = nullptr;
  uint64_t local_bytes_value = 0;
#endif
};

#ifdef DMTREE_MEMORY_USAGE
uint64_t EstimateTableCacheEntryBytes(const Table* table) {
  return static_cast<uint64_t>(table->GetApproximateHeapUsage() +
                               sizeof(SSTable) + sizeof(uint64_t));
}
#endif

static void DeleteEntry_Compute(const Slice& key, void* value) {
  SSTable* tf = reinterpret_cast<SSTable*>(value);
#ifdef DMTREE_MEMORY_USAGE
  if (tf->entry_count != nullptr) {
    tf->entry_count->fetch_sub(1, std::memory_order_relaxed);
  }
  if (tf->local_bytes != nullptr) {
    tf->local_bytes->fetch_sub(tf->local_bytes_value, std::memory_order_relaxed);
  }
#endif
  delete tf->table_compute;
//  delete tf->file;
  delete tf;
}
static void DeleteEntry_Memory(const Slice& key, void* value) {
  SSTable* tf = reinterpret_cast<SSTable*>(value);
#ifdef DMTREE_MEMORY_USAGE
  if (tf->entry_count != nullptr) {
    tf->entry_count->fetch_sub(1, std::memory_order_relaxed);
  }
  if (tf->local_bytes != nullptr) {
    tf->local_bytes->fetch_sub(tf->local_bytes_value, std::memory_order_relaxed);
  }
#endif
  delete tf->table_memory;
  //  delete tf->file;
  delete tf;
}
static void UnrefEntry(void* arg1, void* arg2) {
  Cache* cache = reinterpret_cast<Cache*>(arg1);
  Cache::Handle* h = reinterpret_cast<Cache::Handle*>(arg2);
  cache->Release(h);
//  table_cache->Erase()
}

TableCache::TableCache(const std::string& dbname, const Options& options,
                       size_t entries)
    : env_(options.env),
      dbname_(dbname),
      options_(options),
      cache_(NewLRUCache(entries)) {}

TableCache::~TableCache() {
#ifdef PROCESSANALYSIS
  if (TableCache::GetNum.load() >0)
    printf("Cache Get time statics is %zu, %zu, %zu, need binary search: "
           "%zu, filtered %zu, foundNum is %zu\n",
           TableCache::GetTimeElapseSum.load(), TableCache::GetNum.load(),
           TableCache::GetTimeElapseSum.load()/TableCache::GetNum.load(),
           TableCache::not_filtered.load(), TableCache::filtered.load(),
           TableCache::foundNum.load());
  if (TableCache::not_filtered.load() > 0){
    printf("Average time elapse for Data binary search is %zu, "
           "Average time elapse for Index binary search is %zu,"
           " Average time elapse for data block fetch before table_cache is %zu\n",
           TableCache::DataBinarySearchTimeElapseSum.load()/TableCache::not_filtered.load(),
           TableCache::IndexBinarySearchTimeElapseSum.load()/TableCache::not_filtered.load(),
           TableCache::DataBlockFetchBeforeCacheElapseSum.load()/TableCache::not_filtered.load());
  }
  if (TableCache::cache_miss>0&&TableCache::cache_hit>0){
    printf("Cache hit Num %zu, average look up time %zu, Cache miss %zu, average Block Fetch time %zu\n",
           TableCache::cache_hit.load(),TableCache::cache_hit_look_up_time.load()/TableCache::cache_hit.load(),
           TableCache::cache_miss.load(),TableCache::cache_miss_block_fetch_time.load()/TableCache::cache_miss.load());
  }
#endif
  printf("Total number of entries within the cache is %zu\n", cache_->TotalCharge());
  delete cache_;
}

Status TableCache::InsertVirtualTable(Table* table) {
  // Ensure that the Rep object is valid.
  if (!table) {
    return Status::InvalidArgument("table or rep is null");
  }
  auto meta = table->rep->remote_table.lock();
  if (!meta) {
    return Status::InvalidArgument("remote_table metadata missing");
  }

  char key_buf[8];
  EncodeFixed64(key_buf, meta->number);  // 确保小端/大端一致
  Slice key(key_buf, sizeof(key_buf));

  Cache::Handle* handle = cache_->Lookup(key);
  if (handle) {
      cache_->Release(handle); // 🌟 把借来的句柄还回去，防止老缓存锁死
      delete table;            // 🌟 杀掉没用上的新表，防止新表泄露！
      return Status::OK();
  }

  uint64_t hash_value = meta->number % 32;
  std::lock_guard<std::mutex> lock(hash_mtx[hash_value]);

  handle = cache_->Lookup(key);
  if (handle) {
      cache_->Release(handle); // 🌟 把借来的句柄还回去，防止老缓存锁死
      delete table;            // 🌟 杀掉没用上的新表，防止新表泄露！
      return Status::OK();
  }

  // Wrap in SSTable
  SSTable* tf = new SSTable;
  tf->table_compute = table;
#ifdef DMTREE_MEMORY_USAGE
  tf->entry_count = &entry_count_;
  tf->local_bytes = &local_bytes_;
  tf->local_bytes_value = EstimateTableCacheEntryBytes(table);
#endif

#if TABLE_STRATEGY == 2
  size_t charge = table->GetIndexAndMetaSize();
#else
  size_t charge = 1;
#endif

  handle = cache_->Insert(key, tf, charge, &DeleteEntry_Compute);
#ifdef DMTREE_MEMORY_USAGE
  if (cache_->GetCapacity() > 0) {
    entry_count_.fetch_add(1, std::memory_order_relaxed);
    local_bytes_.fetch_add(tf->local_bytes_value, std::memory_order_relaxed);
  }
#endif

  // 🌟 必须加上这一行！释放掉由 Insert 带来的额外引用计数，让 LRU 正常接管
  cache_->Release(handle);

  // 登记花名册
  std::lock_guard<std::mutex> lck(roster_mtx_);
  table_roster_.insert(meta->number);
  return Status::OK();
}

Table* TableCache::GetTableAndHandle(const std::shared_ptr<RemoteMemTableMetaData>& meta, Cache::Handle** handle) {
  Status s = FindTable(meta, handle);
  if (s.ok() && *handle != nullptr) {
    SSTable* tf = reinterpret_cast<SSTable*>(cache_->Value(*handle));
    return tf->table_compute;
  }
  return nullptr;
}

void TableCache::ReleaseHandle(Cache::Handle* handle) {
  if (handle != nullptr) {
    cache_->Release(handle);
  }
}

void TableCache::RetireObsoleteFile(uint64_t file_number) {
  char buf[sizeof(file_number)];
  EncodeFixed64(buf, file_number);
  Slice key(buf, sizeof(buf));

  Cache::Handle* handle = cache_->Lookup(key);
  if (handle != nullptr) {
#ifdef DMTREE_MEMORY_USAGE
    SSTable* tf = reinterpret_cast<SSTable*>(cache_->Value(handle));
    if (tf != nullptr) {
      if (tf->entry_count != nullptr) {
        tf->entry_count->fetch_sub(1, std::memory_order_relaxed);
        tf->entry_count = nullptr;
      }
      if (tf->local_bytes != nullptr) {
        tf->local_bytes->fetch_sub(tf->local_bytes_value,
                                   std::memory_order_relaxed);
        tf->local_bytes = nullptr;
        tf->local_bytes_value = 0;
      }
    }
#endif
    cache_->Erase(key);
    cache_->Release(handle);
  }

  std::lock_guard<std::mutex> lck(roster_mtx_);
  table_roster_.erase(file_number);
}

void TableCache::PurgeObsoleteFiles(const std::set<uint64_t>& live_files) {
    std::vector<uint64_t> death_row;

    // 1. 对照生死簿，勾决死刑犯
    {
        std::lock_guard<std::mutex> lck(roster_mtx_);
        for (uint64_t file_num : table_roster_) {
            // 如果这个表不在 VersionSet 的存活名单里，说明它死透了！
            if (live_files.find(file_num) == live_files.end()) {
                death_row.push_back(file_num);
            }
        }
        // 从花名册中除名
        for (uint64_t dead_num : death_row) {
            table_roster_.erase(dead_num);
        }
    }

    // 2. 执行死刑（安全地逐个 Evict）
    for (uint64_t dead_num : death_row) {
        // 注意：如果你原来的 Evict 还需要 node_id，可以传进去（如果是存算分离可以存个 map 记录 node_id）
        // 这一步会安全地释放 Index/Filter 内存，如果需要通知 Memory Node 回收 RDMA 内存，也在这里发 RPC。
        Evict(dead_num, 0 /* 替换为你的 node_id */);
        // std::cout << "🧹 [GC] Safely Reclaimed Dead Table: " << dead_num << std::endl;
    }
}

Status TableCache::FindTable(
    const std::shared_ptr<RemoteMemTableMetaData>& Remote_memtable_meta,
    Cache::Handle** handle) {
  Status s = Status::OK();
//  char buf[sizeof(Remote_memtable_meta->number) + sizeof(Remote_memtable_meta->creator_node_id)];
//  EncodeFixed64(buf, Remote_memtable_meta->number);
//  memcpy(buf + sizeof(Remote_memtable_meta->number), &Remote_memtable_meta->creator_node_id,
//         sizeof(Remote_memtable_meta->creator_node_id));
//  char buf[sizeof(Remote_memtable_meta->number)];
//  EncodeFixed64(buf, Remote_memtable_meta->number);
//  Slice key(buf, sizeof(buf));
  //TODO: Why I did not add the creator node id into the table identifier, how to distinguish
  // table with the same file number accross memory nodes.
  // Answer: Every DB_Impl have its own table cache, so there will be never a table cache contain two SSTables with the same number
//  char buf[sizeof(Remote_memtable_meta->number)];
//  EncodeFixed64(buf, Remote_memtable_meta->number);
  Slice key((char*)&Remote_memtable_meta->number, sizeof(uint64_t));


  *handle = cache_->Lookup(key);
  if (*handle == nullptr) {
    // TODO: implement a hash lock to reduce the contention here, otherwise multiple
    // readers may get the same table and RDMA read the index block several times.
    uint64_t hash_value = Remote_memtable_meta->number%32;
    hash_mtx[hash_value].lock();
    *handle = cache_->Lookup(key);
    if (*handle == nullptr) {
//      printf("Cache misses!!!!!!!!!!!!!!!!\n");
      Table* table = nullptr;
//          printf("Did not find the table in the table_cache, file number is %lu \n ", Remote_memtable_meta->number);
      if (s.ok()) {
        s = Table::Open(options_, &table, Remote_memtable_meta);
      }
      //TODO(ruihong): add remotememtablemeta and Table to the table_cache entry.
      if (!s.ok()) {
        assert(table == nullptr);
        //      delete file;
        // We do not table_cache error results so that if the error is transient,
        // or somebody repairs the file, we recover automatically.
      } else {
        assert(table!= nullptr);
        SSTable* tf = new SSTable;
        //      tf->file = file;
        //      tf->remote_table = Remote_memtable_meta;
        tf->table_compute = table;
#ifdef DMTREE_MEMORY_USAGE
        tf->entry_count = &entry_count_;
        tf->local_bytes = &local_bytes_;
        tf->local_bytes_value = EstimateTableCacheEntryBytes(table);
#endif
        assert(table->rep != nullptr);
#if TABLE_STRATEGY==2
        *handle = cache_->Insert(key, tf, table->GetIndexAndMetaSize(), &DeleteEntry_Compute);
#else
        *handle = cache_->Insert(key, tf, 1, &DeleteEntry_Compute);
        // std::cout << "Insert real table: " << Remote_memtable_meta->number <<std::endl;
#endif
#ifdef DMTREE_MEMORY_USAGE
        if (cache_->GetCapacity() > 0) {
          entry_count_.fetch_add(1, std::memory_order_relaxed);
          local_bytes_.fetch_add(tf->local_bytes_value, std::memory_order_relaxed);
        }
#endif
      }
    }
    hash_mtx[hash_value].unlock();
  }

  return s;
}
Status TableCache::FindTable_MemorySide(
    const std::shared_ptr<RemoteMemTableMetaData>& Remote_memtable_meta,
    Table_Memory_Side*& table) {
{
  Status s;
  s = Table_Memory_Side::Open(options_, &table, Remote_memtable_meta);
//      DEBUG_arg("file number inserted to the table_cache is %lu ", Remote_memtable_meta.get()->number);
//      DEBUG_arg("Remote_memtable_meta pointer is %p\n", Remote_memtable_meta.get());
  return s;
}
//Status TableCache::FindTable_MemorySide(std::shared_ptr<RemoteMemTableMetaData> Remote_memtable_meta, Cache::Handle** handle){
//  {
//    Status s;
//    char buf[sizeof(Remote_memtable_meta->number) + sizeof(Remote_memtable_meta->creator_node_id)];
//    EncodeFixed64(buf, Remote_memtable_meta->number);
//    memcpy(buf + sizeof(Remote_memtable_meta->number), &Remote_memtable_meta->creator_node_id,
//           sizeof(Remote_memtable_meta->creator_node_id));
//    Slice key(buf, sizeof(buf));
//    *handle = table_cache->Lookup(key);
//    if (*handle == nullptr) {
//      Table_Memory_Side* table = nullptr;
//      //    DEBUG("FindTable_MemorySide\n");
//      if (s.ok()) {
//        s = Table_Memory_Side::Open(options_, &table, Remote_memtable_meta);
//        //      DEBUG_arg("file number inserted to the table_cache is %lu ", Remote_memtable_meta.get()->number);
//        //      DEBUG_arg("Remote_memtable_meta pointer is %p\n", Remote_memtable_meta.get());
//      }
//      //TODO(ruihong): add remotememtablemeta and Table to the table_cache entry.
//      if (!s.ok()) {
//        assert(table == nullptr);
//        //      delete file;
//        // We do not table_cache error results so that if the error is transient,
//        // or somebody repairs the file, we recover automatically.
//      } else {
//        SSTable* tf = new SSTable;
//        //      tf->file = file;
//        //      tf->remote_table = Remote_memtable_meta;
//        assert(table->Get_remote_table_ptr() != nullptr);
//        tf->table_memory = table;
//        assert(table->rep != nullptr);
//        //      assert(static_cast<RemoteMemTableMetaData*>(table->Get_remote_table_ptr())->number != 0);
//        *handle = table_cache->Insert(key, tf, 1, &DeleteEntry_Memory);
//      }
//    }
//    return s;
//  }


}

// zqy
static void ReleaseIteratorMetadata(void* pin, void*) {
  delete static_cast<std::shared_ptr<RemoteMemTableMetaData>*>(pin);
}

Iterator* TableCache::NewIndexIterator(
    const ReadOptions& options,
    const std::shared_ptr<RemoteMemTableMetaData>& remote_table, Table** tableptr) {
  if (tableptr != nullptr) {
    *tableptr = nullptr;
  }

  Cache::Handle* handle = nullptr;
  Status s = FindTable(remote_table, &handle);
  if (!s.ok()) {
    return NewErrorIterator(s);
  }

  Table* table = reinterpret_cast<SSTable*>(cache_->Value(handle))->table_compute;
//#ifndef BYTEADDRESSABLE
  Iterator* result = table->NewIndexIterator(options);
//#endif
//#ifdef BYTEADDRESSABLE
//  Iterator* result = table->NewSEQIterator(options);
//#endif
  result->RegisterCleanup(&UnrefEntry, cache_, handle);
  result->RegisterCleanup(&ReleaseIteratorMetadata,
      new std::shared_ptr<RemoteMemTableMetaData>(remote_table), nullptr);
  if (tableptr != nullptr) {
    *tableptr = table;
  }
  return result;
}

Iterator* TableCache::NewIterator(
    const ReadOptions& options,
    const std::shared_ptr<RemoteMemTableMetaData>& remote_table, Table** tableptr) {
  if (tableptr != nullptr) {
    *tableptr = nullptr;
  }

  Cache::Handle* handle = nullptr;
  Status s = FindTable(remote_table, &handle);
  if (!s.ok()) {
    return NewErrorIterator(s);
  }

  Table* table = reinterpret_cast<SSTable*>(cache_->Value(handle))->table_compute;
//#ifndef BYTEADDRESSABLE
  Iterator* result = table->NewIterator(options);
//#endif
//#ifdef BYTEADDRESSABLE
//  Iterator* result = table->NewSEQIterator(options);
//#endif
  result->RegisterCleanup(&UnrefEntry, cache_, handle);
  result->RegisterCleanup(&ReleaseIteratorMetadata,
      new std::shared_ptr<RemoteMemTableMetaData>(remote_table), nullptr);
  if (tableptr != nullptr) {
    *tableptr = table;
  }
  return result;
}
//#ifdef BYTEADDRESSABLE
//Iterator* TableCache::NewSEQIterator(
//    const ReadOptions& options,
//    std::shared_ptr<RemoteMemTableMetaData> remote_table, Table** tableptr) {
//  if (tableptr != nullptr) {
//    *tableptr = nullptr;
//  }
//
//  Cache::Handle* handle = nullptr;
//  Status s = FindTable(std::move(remote_table), &handle);
//  if (!s.ok()) {
//    return NewErrorIterator(s);
//  }
//
//  Table* table = reinterpret_cast<SSTable*>(cache_->Value(handle))->table_compute;
//  Iterator* result = table->NewSEQIterator(options);
//  result->RegisterCleanup(&UnrefEntry, cache_, handle);
//  if (tableptr != nullptr) {
//    *tableptr = table;
//  }
//  return result;
//}
//#endif
Iterator* TableCache::NewIterator_MemorySide(
    const ReadOptions& options,
    const std::shared_ptr<RemoteMemTableMetaData>& remote_table,
    Table_Memory_Side** tableptr) {
  if (tableptr != nullptr) {
    *tableptr = nullptr;
  }

  Cache::Handle* handle = nullptr;
//#ifndef NDEBUG
//  void* p = remote_table.get();
//
//  if (reinterpret_cast<long>(p) == 0x7fff94151070)
//    printf("check for NewIterator_MemorySide\n");
//#endif
  // TODO: Shall we garbage collect the Table_Memory_Side since we will not put it
  // into cache?
  Table_Memory_Side* table;
  Status s = FindTable_MemorySide(remote_table, table);
  if (!s.ok()) {
    return NewErrorIterator(s);
  }

//  Table_Memory_Side* table = reinterpret_cast<SSTable*>(table_cache->Value(handle))->table_memory;
  // The pointer of p will be different from what stored in the table_cache because the p is a new
  // created Remote memory metadata from the serialized buffer. so no need for the
  // assert of p == table->Get_rdma()
  assert(table->Get_remote_table_ptr()!= nullptr);
  Iterator* result = table->NewIterator(options);
//  result->RegisterCleanup(&UnrefEntry, table_cache, handle);
  if (tableptr != nullptr) {
    *tableptr = table;
  }
  return result;
}

Status TableCache::Get(const ReadOptions& options,
                       std::shared_ptr<RemoteMemTableMetaData> f,
                       const Slice& k, void* arg,
                       void (*handle_result)(void*, const Slice&,
                                             const Slice&)) {
  // 🕒 探针：记录整个 TableCache::Get 的总起点
  // auto t_global_start = std::chrono::high_resolution_clock::now();

#ifdef PROCESSANALYSIS
  auto start = std::chrono::high_resolution_clock::now();
#endif

  Cache::Handle* handle = nullptr;
  uint64_t internal_ns = 0;
  uint64_t release_ns = 0;

  // ---------------------------------------------------------
  // 🔍 嫌疑人 A：FindTable (缓存踩踏区 / RDMA 风暴区 / 锁竞争区)
  // ---------------------------------------------------------
  // auto t_find_start = std::chrono::high_resolution_clock::now();
  //TODO: not let concurrent thread finding the same tale and inserting the same
  // index block to the table_cache
  Status s = FindTable(f, &handle);
  // auto t_find_end = std::chrono::high_resolution_clock::now();

  if (s.ok()) {
    Table* t = reinterpret_cast<SSTable*>(cache_->Value(handle))->table_compute;

    // ---------------------------------------------------------
    // 🔍 嫌疑人 B：InternalGet (我们上一轮已证明它只花了几微秒)
    // ---------------------------------------------------------
    // auto t_internal_start = std::chrono::high_resolution_clock::now();
    s = t->InternalGet(options, k, arg, handle_result);
    // auto t_internal_end = std::chrono::high_resolution_clock::now();
    // internal_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_internal_end - t_internal_start).count();

    // ---------------------------------------------------------
    // 🔍 嫌疑人 C：Release (LRU 全局锁竞争)
    // ---------------------------------------------------------
    // auto t_release_start = std::chrono::high_resolution_clock::now();
    //if you want to bypass the lock in cache then commet the code below
    cache_->Release(handle);
    // auto t_release_end = std::chrono::high_resolution_clock::now();
    // release_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_release_end - t_release_start).count();
  }

  // auto t_global_end = std::chrono::high_resolution_clock::now();

#ifdef PROCESSANALYSIS
  auto stop = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//    std::printf("Get from SSTables (not found) time elapse is %zu\n",  duration.count());
  TableCache::GetTimeElapseSum.fetch_add(duration.count());
  TableCache::GetNum.fetch_add(1);
#endif

  // ---------------------------------------------------------
  // 🚨 终极审判：超过 100ms 立刻出具尸检报告
  // ---------------------------------------------------------
  // auto total_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_global_end - t_global_start).count();
  // if (total_ns > 10000000) {
    //  uint64_t find_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_find_end - t_find_start).count();

    //  printf("🚨 [TableCache::Get TAIL] Total: %lu ns | FindTable: %lu ns | InternalGet: %lu ns | Release: %lu ns | FileNum: %lu\n",
    //         total_ns, find_ns, internal_ns, release_ns, f->number);
  // }

  return s;
}
// Status TableCache::Get(const ReadOptions& options,
//                        std::shared_ptr<RemoteMemTableMetaData> f,
//                        const Slice& k, void* arg,
//                        void (*handle_result)(void*, const Slice&,
//                                              const Slice&)) {
// #ifdef PROCESSANALYSIS
//   auto start = std::chrono::high_resolution_clock::now();
// #endif
//   Cache::Handle* handle = nullptr;
//   //TODO: not let concurrent thread finding the same tale and inserting the same
//   // index block to the table_cache
//   Status s = FindTable(f, &handle);
//   if (s.ok()) {
//     Table* t = reinterpret_cast<SSTable*>(cache_->Value(handle))->table_compute;
//     s = t->InternalGet(options, k, arg, handle_result);
//     //if you want to bypass the lock in cache then commet the code below
//     cache_->Release(handle);
//   }
// #ifdef PROCESSANALYSIS
//   auto stop = std::chrono::high_resolution_clock::now();
//   auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
// //    std::printf("Get from SSTables (not found) time elapse is %zu\n",  duration.count());
//   TableCache::GetTimeElapseSum.fetch_add(duration.count());
//   TableCache::GetNum.fetch_add(1);
// #endif
//   return s;
// }

void TableCache::Evict(uint64_t file_number, uint8_t creator_node_id) {
//  char buf[sizeof(uint64_t) + sizeof(uint8_t)];
  //  memcpy(buf + sizeof(uint64_t), &creator_node_id,
  //         sizeof(uint8_t));
  char buf[sizeof(file_number)];
  EncodeFixed64(buf, file_number);

  cache_->Erase(Slice(buf, sizeof(buf)));
}

}  // namespace TimberSaw
