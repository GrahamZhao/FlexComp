// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "TimberSaw/table.h"
#include "util/scan_rdma_stats.h"

#include "db/table_cache.h"

#include "TimberSaw/cache.h"
#include "TimberSaw/comparator.h"
#include "TimberSaw/env.h"
#include "TimberSaw/filter_policy.h"
#include "TimberSaw/options.h"


#include "table/filter_block.h"
#include "table/format.h"
#include "table/two_level_iterator.h"
#include "util/coding.h"

#include "full_filter_block.h"
#include "byte_addressable_RA_iterator.h"

namespace TimberSaw {

//thread_local ibv_mr*  Table::Rep::mr_addr = nullptr;
//TODO: Make it compatible with multi-node setup.
Status Table::Open(const Options& options, Table** table,
                   const std::shared_ptr<RemoteMemTableMetaData>& Remote_table_meta) {
  ScanRdmaPhaseScope scan_table_open_phase(ScanRdmaPhase::TableOpen);
  *table = nullptr;
  assert(!Remote_table_meta->is_virtual);
  // Read the index block
  Status s = Status::OK();
  BlockContents index_block_contents;
  ReadOptions opt;
  if (options.paranoid_checks) {
    opt.verify_checksums = true;
  }
  ibv_mr* remote_mr = Remote_table_meta->remote_dataindex_mrs.begin()->second;
  s = ReadDataIndexBlock(
      remote_mr, opt,
      &index_block_contents, Remote_table_meta->shard_target_node_id);

  if (s.ok()) {
    // We've successfully read the footer and the index block: we're
    // ready to serve requests.
    Block* index_block;
    if (remote_mr->length < INDEX_BLOCK_SMALL){
      index_block = new Block(index_block_contents, IndexBlock_Small);

    } else{
      index_block = new Block(index_block_contents, IndexBlock);

    }
    Rep* rep = new Table::Rep(options);
//    rep->options = options;
//    rep->file = file;
    rep->remote_table = Remote_table_meta;
//    rep->metaindex_handle = footer.metaindex_handle();
    rep->index_block = index_block;
    assert(rep->index_block->size() > 0);
    rep->cache_id = (options.block_cache ? options.block_cache->NewId() : 0);
//    rep->filter_data = nullptr;
    rep->filter = nullptr;

    *table = new Table(rep);
    (*table)->ReadFilter();
//    (*table)->ReadMeta(footer);
  }else{
    assert(false);
  }

  return s;
}

void Table::ReadFilter() {
  if (rep->options.filter_policy == nullptr) {
    return;  // Do not need any metadata
  }
  // We might want to unify with ReadDataBlock() if we start
  // requiring checksum verification in Table::Open.
  ReadOptions opt;
  if (rep->options.paranoid_checks) {
    opt.verify_checksums = true;
  }
  BlockContents block;
  auto table_meta_data = rep->remote_table.lock();
  if (!ReadFilterBlock(
           table_meta_data->remote_filter_mrs.begin()->second, opt,
           &block, table_meta_data->shard_target_node_id)
           .ok()) {
    return;
  }
//  if (block.heap_allocated) {
//    rep_->filter_data = block.data.data();  // Will need to delete later
//  }
  rep->filter = new FullFilterBlockReader(
      block.data, rep->remote_table.lock()->rdma_mg, Compute);
}

Table::~Table() {
//  printf("garbage collect the local cache of table %lu", rep->cache_id);
  delete rep;
}


static void DeleteBlock(void* arg, void* ignored) {
  delete reinterpret_cast<Block*>(arg);
}

static void DeleteCachedBlock(const Slice& key, void* value) {
  Block* block = reinterpret_cast<Block*>(value);
  delete block;
}
static void ReleaseBlock(void* arg, void* h) {
  Cache* cache = reinterpret_cast<Cache*>(arg);
  Cache::Handle* handle = reinterpret_cast<Cache::Handle*>(h);
  cache->Release(handle);
}

Iterator* Table::BlockReader(void* arg, const ReadOptions& options,
                             const Slice& index_value) {
  Table* table = reinterpret_cast<Table*>(arg);
  Cache* block_cache = table->rep->options.block_cache;
  Block* block = nullptr;
  Cache::Handle* cache_handle = nullptr;

  // 🌟 探针：记录函数总起点
  auto t_global_start = std::chrono::high_resolution_clock::now();
  uint64_t lookup_ns = 0;
  uint64_t rdma_ns = 0;
  uint64_t insert_ns = 0;

  BlockHandle handle;
  Slice input = index_value;
  Status s = handle.DecodeFrom(&input);
  // We intentionally allow extra stuff in index_value so that we
  // can add more features in the future.

  if (s.ok()) {
    BlockContents contents;
    if (block_cache != nullptr) {
//      printf("There is a table_cache!!\n");
      char cache_key_buffer[16];
      EncodeFixed64(cache_key_buffer, table->rep->cache_id);
      EncodeFixed64(cache_key_buffer + 8, handle.offset());
      Slice key(cache_key_buffer, sizeof(cache_key_buffer));

#ifdef PROCESSANALYSIS
      auto start = std::chrono::high_resolution_clock::now();
#endif
      
      // ---------------------------------------------------------
      // 🔍 嫌疑人 A：Cache Lookup (全局 LRU 锁竞争)
      // ---------------------------------------------------------
      auto t_lookup_start = std::chrono::high_resolution_clock::now();
      cache_handle = block_cache->Lookup(key);
      auto t_lookup_end = std::chrono::high_resolution_clock::now();
      lookup_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_lookup_end - t_lookup_start).count();

#ifdef PROCESSANALYSIS
      auto stop = std::chrono::high_resolution_clock::now();
      auto lookup_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
#endif

      if (cache_handle != nullptr) {
        block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
//        printf("Cache hit\n");
#ifdef PROCESSANALYSIS
        TableCache::cache_hit.fetch_add(1);
        TableCache::cache_hit_look_up_time.fetch_add(lookup_duration.count());
#endif
      } else {
#ifdef PROCESSANALYSIS
        TableCache::cache_miss.fetch_add(1);
        start = std::chrono::high_resolution_clock::now();
#endif
        auto meta_ptr = table->rep->remote_table.lock();

        // ---------------------------------------------------------
        // 🌐 嫌疑人 B：ReadDataBlock (RDMA 请求，包含分配本地 MR 锁竞争)
        // ---------------------------------------------------------
        auto t_rdma_start = std::chrono::high_resolution_clock::now();
        s = ReadDataBlock(&meta_ptr->remote_data_mrs,
                          options, handle, &contents, meta_ptr->shard_target_node_id);
        auto t_rdma_end = std::chrono::high_resolution_clock::now();
        rdma_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_rdma_end - t_rdma_start).count();

#ifdef PROCESSANALYSIS
        stop = std::chrono::high_resolution_clock::now();
        auto blockfetch_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
        TableCache::cache_miss_block_fetch_time.fetch_add(blockfetch_duration.count());
#endif

        if (s.ok()) {
          block = new Block(contents, DataBlock);
          if (options.fill_cache) {
            // ---------------------------------------------------------
            // 📥 嫌疑人 C：Cache Insert (再次触发 LRU 全局锁，可能触发极其耗时的淘汰驱逐)
            // ---------------------------------------------------------
            auto t_insert_start = std::chrono::high_resolution_clock::now();
            cache_handle = block_cache->Insert(key, block, block->size(),
                                               &DeleteCachedBlock);
            auto t_insert_end = std::chrono::high_resolution_clock::now();
            insert_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_insert_end - t_insert_start).count();
          }
        }
      }
    } else {
//      printf("NO table_cache found!!\n");
      auto meta_ptr = table->rep->remote_table.lock();
      
      // 🌐 嫌疑人 B (无缓存分支)：ReadDataBlock
      auto t_rdma_start = std::chrono::high_resolution_clock::now();
      s = ReadDataBlock(&meta_ptr->remote_data_mrs,
                        options, handle, &contents, meta_ptr->shard_target_node_id);
      auto t_rdma_end = std::chrono::high_resolution_clock::now();
      rdma_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_rdma_end - t_rdma_start).count();
      
      if (s.ok()) {
        block = new Block(contents, DataBlock);
      }
    }
  }

  Iterator* iter;
  if (block != nullptr) {
    iter = block->NewIterator(table->rep->options.comparator);
    if (cache_handle == nullptr) {
      iter->RegisterCleanup(&DeleteBlock, block, nullptr);
    } else {
      // Realease the table_cache handle when we delete the block iterator
      iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
    }
  } else {
    iter = NewErrorIterator(s);
  }
  iter->SeekToFirst();
//  DEBUG_arg("First key after the block create %s", iter->key().ToString().c_str());

  // ---------------------------------------------------------
  // 🚨 终极审判：超过 100ms 立刻打印详细耗时分解！
  // ---------------------------------------------------------
  auto t_global_end = std::chrono::high_resolution_clock::now();
  auto total_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_global_end - t_global_start).count();

  if (total_ns > 100000000) { // 大于 100 毫秒
    printf("🚨 [BlockReader TAIL] Total: %lu ns | CacheLookup: %lu ns | ReadBlock(RDMA): %lu ns | CacheInsert: %lu ns | CacheHit: %s\n",
           total_ns, lookup_ns, rdma_ns, insert_ns, (cache_handle != nullptr && rdma_ns == 0) ? "YES" : "NO");
  }

  return iter;
}
// Convert an index iterator value (i.e., an encoded BlockHandle)
// into an iterator over the contents of the corresponding block.
// Note the block reader no does not support muliti compute nodes.
// Iterator* Table::BlockReader(void* arg, const ReadOptions& options,
//                              const Slice& index_value) {
//   Table* table = reinterpret_cast<Table*>(arg);
//   Cache* block_cache = table->rep->options.block_cache;
//   Block* block = nullptr;
//   Cache::Handle* cache_handle = nullptr;

//   BlockHandle handle;
//   Slice input = index_value;
//   Status s = handle.DecodeFrom(&input);
//   // We intentionally allow extra stuff in index_value so that we
//   // can add more features in the future.

//   if (s.ok()) {
//     BlockContents contents;
//     if (block_cache != nullptr) {
// //      printf("There is a table_cache!!\n");
//       char cache_key_buffer[16];
//       EncodeFixed64(cache_key_buffer, table->rep->cache_id);
//       EncodeFixed64(cache_key_buffer + 8, handle.offset());
//       Slice key(cache_key_buffer, sizeof(cache_key_buffer));
// #ifdef PROCESSANALYSIS
//       auto start = std::chrono::high_resolution_clock::now();
// #endif
//       cache_handle = block_cache->Lookup(key);
// #ifdef PROCESSANALYSIS
//       auto stop = std::chrono::high_resolution_clock::now();
//       auto lookup_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
// #endif
//       if (cache_handle != nullptr) {
//         block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
// //        printf("Cache hit\n");
// #ifdef PROCESSANALYSIS
//         TableCache::cache_hit.fetch_add(1);
//         TableCache::cache_hit_look_up_time.fetch_add(lookup_duration.count());
// #endif
//       } else {
// #ifdef PROCESSANALYSIS
//         TableCache::cache_miss.fetch_add(1);
// //        if(TableCache::cache_miss < TableCache::not_filtered){
// //          printf("warning\n");
// //        };
//         start = std::chrono::high_resolution_clock::now();

// #endif
//         auto meta_ptr = table->rep->remote_table.lock();

//         s = ReadDataBlock(&meta_ptr->remote_data_mrs,
//                           options, handle, &contents, meta_ptr->shard_target_node_id);
// #ifdef PROCESSANALYSIS
//         stop = std::chrono::high_resolution_clock::now();
//         auto blockfetch_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//         TableCache::cache_miss_block_fetch_time.fetch_add(blockfetch_duration.count());
// #endif

//         if (s.ok()) {
//           block = new Block(contents, DataBlock);
//           if (options.fill_cache) {
//             cache_handle = block_cache->Insert(key, block, block->size(),
//                                                &DeleteCachedBlock);
//           }
//         }
//       }
//     } else {
// //      printf("NO table_cache found!!\n");
//       auto meta_ptr = table->rep->remote_table.lock();
//       s = ReadDataBlock(&meta_ptr->remote_data_mrs,
//                         options, handle, &contents, meta_ptr->shard_target_node_id);
//       if (s.ok()) {
//         block = new Block(contents, DataBlock);
//       }
//     }
//   }

//   Iterator* iter;
//   if (block != nullptr) {
//     iter = block->NewIterator(table->rep->options.comparator);
//     if (cache_handle == nullptr) {
//       iter->RegisterCleanup(&DeleteBlock, block, nullptr);
//     } else {
//       // Realease the table_cache handle when we delete the block iterator
//       iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
//     }
//   } else {
//     iter = NewErrorIterator(s);
//   }
//   iter->SeekToFirst();
// //  DEBUG_arg("First key after the block create %s", iter->key().ToString().c_str());
//   return iter;
// }

// Iterator* Table::BlockReader_async(void* arg, const ReadOptions& options,
//                              const Slice& index_value) {
//   Table* table = reinterpret_cast<Table*>(arg);
//   Cache* block_cache = table->rep->options.block_cache;
//   Block* block = nullptr;
//   Cache::Handle* cache_handle = nullptr;

//   BlockHandle handle;
//   Slice input = index_value;
//   Status s = handle.DecodeFrom(&input);
//   // We intentionally allow extra stuff in index_value so that we
//   // can add more features in the future.

//   if (s.ok()) {
//     BlockContents contents;
//     if (block_cache != nullptr) {
//       //      printf("There is a table_cache!!\n");
//       char cache_key_buffer[16];
//       EncodeFixed64(cache_key_buffer, table->rep->cache_id);
//       EncodeFixed64(cache_key_buffer + 8, handle.offset());
//       Slice key(cache_key_buffer, sizeof(cache_key_buffer));
// #ifdef PROCESSANALYSIS
//       auto start = std::chrono::high_resolution_clock::now();
// #endif
//       cache_handle = block_cache->Lookup(key);
// #ifdef PROCESSANALYSIS
//       auto stop = std::chrono::high_resolution_clock::now();
//       auto lookup_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
// #endif
//       if (cache_handle != nullptr) {
//         block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
// //        printf("Cache hit\n");
// #ifdef PROCESSANALYSIS
//         TableCache::cache_hit.fetch_add(1);
//         TableCache::cache_hit_look_up_time.fetch_add(lookup_duration.count());
// #endif
//       } else {
// #ifdef PROCESSANALYSIS
//         TableCache::cache_miss.fetch_add(1);
//         //        if(TableCache::cache_miss < TableCache::not_filtered){
//         //          printf("warning\n");
//         //        };
//         start = std::chrono::high_resolution_clock::now();

// #endif
//         s = ReadDataBlock(&table->rep->remote_table.lock()->remote_data_mrs,
//                           options, handle, &contents, 0);
// #ifdef PROCESSANALYSIS
//         stop = std::chrono::high_resolution_clock::now();
//         auto blockfetch_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//         TableCache::cache_miss_block_fetch_time.fetch_add(blockfetch_duration.count());
// #endif

//         if (s.ok()) {
//           block = new Block(contents, DataBlock);
//           if (options.fill_cache) {
//             cache_handle = block_cache->Insert(key, block, block->size(),
//                                                &DeleteCachedBlock);
//           }
//         }
//       }
//     } else {
//       //      printf("NO table_cache found!!\n");
//       s = ReadDataBlock(&table->rep->remote_table.lock()->remote_data_mrs,
//                         options, handle, &contents, 0);
//       if (s.ok()) {
//         block = new Block(contents, DataBlock);
//       }
//     }
//   }

//   Iterator* iter;
//   if (block != nullptr) {
//     iter = block->NewIterator(table->rep->options.comparator);
//     if (cache_handle == nullptr) {
//       iter->RegisterCleanup(&DeleteBlock, block, nullptr);
//     } else {
//       // Realease the table_cache handle when we delete the block iterator
//       iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
//     }
//   } else {
//     iter = NewErrorIterator(s);
//   }
//   iter->SeekToFirst();
//   //  DEBUG_arg("First key after the block create %s", iter->key().ToString().c_str());
//   return iter;
// }
// Convert an index iterator value (i.e., an encoded BlockHandle)
// into an iterator over the contents of the corresponding block.
Slice Table::KVReader(void* arg, const ReadOptions& options,
                      const Slice& index_value) {
  Table* table = reinterpret_cast<Table*>(arg);
  // 依然复用 block_cache 作为 KV 的 data_cache
  Cache* data_cache = table->rep->options.block_cache; 
  Cache::Handle* cache_handle = nullptr;

  BlockHandle handle;
  Slice input = index_value;
  Status s = handle.DecodeFrom(&input);
  // We intentionally allow extra stuff in index_value so that we
  // can add more features in the future.
  assert(s.ok());
  
  Slice result;

  if (data_cache != nullptr) {
    // 1. 构造唯一的 Cache Key
    char cache_key_buffer[16];
    EncodeFixed64(cache_key_buffer, table->rep->cache_id);
    EncodeFixed64(cache_key_buffer + 8, handle.offset());
    Slice key(cache_key_buffer, sizeof(cache_key_buffer));

    // 2. 查找 Cache
    cache_handle = data_cache->Lookup(key);

    if (cache_handle != nullptr) {
      // 【缓存命中】
      // 从 Cache 中取出 std::string*
      std::string* cached_val = reinterpret_cast<std::string*>(data_cache->Value(cache_handle));
      // 让 result 内部的指针指向 Cache 里的内存块
      result = Slice(*cached_val);
      
    } else {
      // 【缓存未命中】
      auto table_meta = table->rep->remote_table.lock();
      
      // 发起 RDMA 请求读取底层数据
      ReadKVPair(&table_meta->remote_data_mrs, options, handle,
                 &result, table_meta->shard_target_node_id);

      // 如果成功读取，且允许填入缓存
      if (options.fill_cache && result.size() > 0) {
        // 必须在堆上分配内存（Cache 机制要求）
        std::string* cache_val = new std::string(result.data(), result.size());

        // 插入 Cache，并绑定清理析构函数
        cache_handle = data_cache->Insert(
            key, cache_val, cache_val->capacity(),
            [](const Slice& /*k*/, void* value) {
              delete reinterpret_cast<std::string*>(value);
            });

        // 让 result 指向 Cache 中持久的内存块
        result = Slice(*cache_val);
      }
    }
  } else {
    // 【未开启 Cache 的兜底路径】
    auto table_meta = table->rep->remote_table.lock();
    ReadKVPair(&table_meta->remote_data_mrs, options, handle,
               &result, table_meta->shard_target_node_id);
  }
  if (cache_handle != nullptr) {
    data_cache->Release(cache_handle); 
  }

  return result;
}

Iterator* Table::NewIndexIterator(const ReadOptions& options) const {
  return rep->index_block->NewIterator(rep->options.comparator);
}

Iterator* Table::NewIterator(const ReadOptions& options) const {
  auto table_meta = rep->remote_table.lock();
  if (table_meta->table_type == byte_addressable){
    // Follow the sorted index for every byte-addressable table.  Remote
    // physical chunks are not guaranteed to have the same order after
    // compaction/data reorganization, so a physical-address walk can move
    // backwards in key order.
    return new ByteAddressableRAIterator(
        rep->index_block->NewIterator(rep->options.comparator),
        &Table::KVReader, const_cast<Table*>(this), options, true);
  }else{
//    printf("BLock based table created, table number is %lu\n", table_meta->number);
    return NewTwoLevelIterator(
        rep->index_block->NewIterator(rep->options.comparator),
        &Table::BlockReader, const_cast<Table*>(this), options);
  }

}
//Iterator* Table::NewSEQIterator(const ReadOptions& options) const {
//
//}
// Status Table::InternalGet(const ReadOptions& options, const Slice& k, void* arg,
//                           void (*handle_result)(void*, const Slice&, const Slice&)) {
//   Status s;
  
//   // 🕒 [探针] 阶段 0：总起点
//   auto t_start = std::chrono::high_resolution_clock::now();

//   FullFilterBlockReader* filter = rep->filter;
//   bool may_match = true;
  
//   // ---------------------------------------------------------
//   // 1. Bloom Filter 检查阶段
//   // ---------------------------------------------------------
//   if (filter != nullptr) {
//     may_match = filter->KeyMayMatch(ExtractUserKey(k));
//   } else {
//     // std::cout << "filter is null" << std::endl;
//   }
  
//   // 🕒 [探针] 阶段 1：Filter 结束
//   auto t_filter = std::chrono::high_resolution_clock::now();

//   if (!may_match) {
//     return s; // 被 Filter 挡住，直接返回
//   }

//   // ---------------------------------------------------------
//   // 2. Index Block 二分查找阶段
//   // ---------------------------------------------------------
//   Iterator* iiter = rep->index_block->NewIterator(rep->options.comparator);

//   // 🕒 [中间点]
//   auto t_mid_idx = std::chrono::high_resolution_clock::now();

//   iiter->Seek(k);

//   // 🕒 [探针] 阶段 2：Index 查找结束
//   auto t_index = std::chrono::high_resolution_clock::now();

//   // 初始化后续探针时间戳，防止未执行时计算报错
//   auto t_lock = t_index;
//   auto t_rdma_start = t_index;
//   auto t_rdma_end = t_index;
//   auto t_handle = t_index;

//   // ---------------------------------------------------------
//   // 3. 远端数据抓取阶段 (存算分离 Byte Addressable 模式)
//   // ---------------------------------------------------------
//   if (iiter->Valid()) {
//     auto table_meta = rep->remote_table.lock(); 
//     t_lock = std::chrono::high_resolution_clock::now(); // 🕒 [探针] lock 耗时
    
//     ParsedInternalKey parsed_key;
//     Saver* saver_ = reinterpret_cast<Saver*>(arg);
    
//     if (ParseInternalKey(iiter->key(), &parsed_key)) {
//       if (saver_->ucmp->Compare(parsed_key.user_key, saver_->user_key) == 0) {
        
//         // 🌟 绝杀拦截：如果是 Deletion，直接终止
//         if (parsed_key.type == kTypeDeletion) {
//            saver_->state = kNotFound;
//            delete iiter; // 🚨 修复内存泄漏：提前 return 前必须 delete
//            return s; 
//         }

//         Slice handle = iiter->value();
//         BlockHandle bhandle;
//         bhandle.DecodeFrom(&handle);
//         Slice KV;
        
//         // 🌐 发起远端 RDMA 读请求
//         t_rdma_start = std::chrono::high_resolution_clock::now();
//         s = ReadKVPair(&table_meta->remote_data_mrs, options,
//                        bhandle, &KV, table_meta->shard_target_node_id);
//         t_rdma_end = std::chrono::high_resolution_clock::now(); // 🕒 [探针] RDMA 耗时
                         
//         // ⚙️ 处理提取回来的 KV 结果
//         if (s.ok()) {
//             (*handle_result)(arg, parsed_key.user_key, KV); 
//         }
//         t_handle = std::chrono::high_resolution_clock::now(); // 🕒 [探针] Callback 耗时
//       }
//     }
//   }
  
//   // ---------------------------------------------------------
//   // 4. 迭代器清理阶段
//   // ---------------------------------------------------------
//   auto t_before_delete = std::chrono::high_resolution_clock::now();
//   delete iiter;
//   auto t_delete = std::chrono::high_resolution_clock::now(); // 🕒 [探针] 析构耗时

//   // ---------------------------------------------------------
//   // 🚨 终极审判：计算总时间，超过 100ms 立即出具超级“尸检报告”
//   // ---------------------------------------------------------
//   auto total_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_delete - t_start).count();
  
//   // if (total_ns > 10000000) { 
//   //   printf("🚨 [BACS InternalGet TAIL] Total: %lu ns\n"
//   //          "   | Filter: %lu ns\n"
//   //          "   | IndexSeek: %lu ns | NewIter: %lu ns | Seek: %lu ns\n"
//   //          "   | LockMeta: %lu ns\n"
//   //          "   | RDMA_ReadKVPair: %lu ns\n"
//   //          "   | HandleResult: %lu ns\n"
//   //          "   | DeleteIter: %lu ns\n",
//   //          total_ns,
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_filter - t_start).count(),
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_index - t_filter).count(),
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_mid_idx - t_filter).count(),
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_index - t_mid_idx).count(),
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_lock - t_index).count(),
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_rdma_end - t_rdma_start).count(),
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_handle - t_rdma_end).count(),
//   //          std::chrono::duration_cast<std::chrono::nanoseconds>(t_delete - t_before_delete).count());
//   // }

//   return s;
// }

Status Table::InternalGet(const ReadOptions& options, const Slice& k, void* arg,
                          void (*handle_result)(void*, const Slice&, const Slice&)) {
  Status s;
  
  // ---------------------------------------------------------
  // 1. Bloom Filter 检查阶段
  // ---------------------------------------------------------
  FullFilterBlockReader* filter = rep->filter;
  bool may_match = true;
  
  if (filter != nullptr) {
    may_match = filter->KeyMayMatch(ExtractUserKey(k));
  }

  if (!may_match) {
    return s; // 被 Filter 挡住，直接返回
  }

  // ---------------------------------------------------------
  // 2. Index Block 二分查找阶段
  // ---------------------------------------------------------
  Iterator* iiter = rep->index_block->NewIterator(rep->options.comparator);
  iiter->Seek(k);

  // ---------------------------------------------------------
  // 3. 远端数据抓取与 Cache 介入阶段 (存算分离 Byte Addressable)
  // ---------------------------------------------------------
  if (iiter->Valid()) {
    auto table_meta = rep->remote_table.lock(); 
    ParsedInternalKey parsed_key;
    Saver* saver_ = reinterpret_cast<Saver*>(arg);

    if (!table_meta) {
      delete iiter;
      return Status::Corruption(
          "byte-addressable table metadata expired during Get");
    }
    
    if (ParseInternalKey(iiter->key(), &parsed_key)) {
      if (saver_->ucmp->Compare(parsed_key.user_key, saver_->user_key) == 0) {
        
        // Propagate the complete internal deletion key to SaveValue.  Marking
        // it as kNotFound would incorrectly continue searching older files.
        if (parsed_key.type == kTypeDeletion) {
          (*handle_result)(arg, iiter->key(), Slice());
          delete iiter;
          return s;
        }

        Slice handle = iiter->value();
        BlockHandle bhandle;
        s = bhandle.DecodeFrom(&handle);
        if (!s.ok()) {
          delete iiter;
          return s;
        }
        Slice KV;
        
        // 🌟 Cache 拦截逻辑
        Cache* data_cache = rep->options.block_cache;
        Cache::Handle* cache_handle = nullptr;
        char cache_key_buffer[16];
        Slice key;

        if (data_cache != nullptr) {
          EncodeFixed64(cache_key_buffer, rep->cache_id);
          EncodeFixed64(cache_key_buffer + 8, bhandle.offset());
          key = Slice(cache_key_buffer, sizeof(cache_key_buffer));
          cache_handle = data_cache->Lookup(key);
        }

        if (cache_handle != nullptr) {
          // 命中 Cache
          std::string* cached_val = reinterpret_cast<std::string*>(data_cache->Value(cache_handle));
          KV = Slice(*cached_val);
          s = Status::OK();
        } else {
          // 未命中 Cache：发起远端 RDMA 读请求
          s = ReadKVPair(&table_meta->remote_data_mrs, options,
                         bhandle, &KV, table_meta->shard_target_node_id);

          // 读取成功且开启 fill_cache，将结果放入 Cache
          if (s.ok() && data_cache != nullptr && options.fill_cache && KV.size() > 0) {
            std::string* cache_val = new std::string(KV.data(), KV.size());
            cache_handle = data_cache->Insert(
                key, cache_val, cache_val->capacity(),
                [](const Slice&, void* value) {
                  delete reinterpret_cast<std::string*>(value);
                });
            KV = Slice(*cache_val);
          }
        }
                         
        // A BACS data record is encoded as
        //   fixed32(internal_key_size), fixed32(value_size), internal_key, value.
        // SaveValue expects the complete internal key, not the user-key portion
        // stored in the index.  Passing parsed_key.user_key made every value
        // entry fail ParseInternalKey() and surface as "corrupted key".
        if (s.ok()) {
          Slice encoded_record = KV;
          uint32_t stored_key_size = 0;
          uint32_t stored_value_size = 0;
          if (!GetFixed32(&encoded_record, &stored_key_size) ||
              !GetFixed32(&encoded_record, &stored_value_size) ||
              stored_key_size > encoded_record.size() ||
              stored_value_size != encoded_record.size() - stored_key_size) {
            s = Status::Corruption(
                "bad byte-addressable KV record length");
          } else {
            const Slice stored_internal_key(encoded_record.data(),
                                            stored_key_size);
            encoded_record.remove_prefix(stored_key_size);
            const Slice stored_value(encoded_record.data(), stored_value_size);

            if (stored_internal_key.compare(iiter->key()) != 0) {
              s = Status::Corruption(
                  "byte-addressable index/data key mismatch");
            } else {
              (*handle_result)(arg, stored_internal_key, stored_value);
            }
          }
        }
        
        // 🛡️ 完美的闭环：handle_result 已处理完数据，立刻释放 Handle 绝无内存泄漏。
        if (cache_handle != nullptr) {
          data_cache->Release(cache_handle);
        }
      }
    }
  }
  
  // ---------------------------------------------------------
  // 4. 迭代器清理阶段
  // ---------------------------------------------------------
  delete iiter;

  return s;
}

// Status Table::InternalGet(const ReadOptions& options, const Slice& k, void* arg,
//                           void (*handle_result)(void*, const Slice&,
//                                                 const Slice&)) {
//   Status s;
//   FullFilterBlockReader* filter = rep->filter;
//   if (filter != nullptr && !filter->KeyMayMatch(ExtractUserKey(k))) {
//     // Not found
// #ifdef PROCESSANALYSIS
//     int dummy = 0;
//     TableCache::filtered.fetch_add(1);
// #endif
// #ifdef BLOOMANALYSIS
//     //assert that bloom filter is correct
//     Iterator* iiter = rep_->index_block->NewIterator(rep_->options.comparator);

//     iiter->Seek(k);//binary search for block index
//     if (iiter->Valid()) {
//       Slice handle_value = iiter->value();
//       BlockHandle handle;

//       Iterator* block_iter = BlockReader(this, options, iiter->value());
//       block_iter->Seek(k);
//       if (block_iter->Valid()) {
//         (*handle_result)(arg, block_iter->key(), block_iter->value());
//         assert(*block_iter->key().data() == 0);

//       }
//       Saver* saver = reinterpret_cast<Saver*>(arg);
// //      assert(saver->state == kNotFound);
//       if(saver->state == kNotFound){
// //        printf("filtered key not found\n");
//         int dummy = 0;
//       }else{
//         assert(false);
//         exit(1);
// //        printf("filtered key found\n");
//         int dummy = 0;
//       }
//       delete block_iter;
//     }
// #endif
//   } else {
//     if (rep->remote_table.lock()->table_type == block_based){
//       Iterator* iiter = rep->index_block->NewIterator(rep->options.comparator);
// #ifdef PROCESSANALYSIS
//       auto start = std::chrono::high_resolution_clock::now();
// #endif
//       iiter->Seek(k);//binary search for block index
// #ifdef PROCESSANALYSIS
//       auto stop = std::chrono::high_resolution_clock::now();
//       auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//       //    std::printf("Block Reader time elapse is %zu\n",  duration.count());
//       TableCache::IndexBinarySearchTimeElapseSum.fetch_add(duration.count());
// #endif
//       if (iiter->Valid()) {

//         Slice handle_value = iiter->value();

//         BlockHandle handle;
// #ifdef PROCESSANALYSIS
//         TableCache::not_filtered.fetch_add(1);

//         start = std::chrono::high_resolution_clock::now();
// #endif
//         Iterator* block_iter = BlockReader(this, options, iiter->value());
// #ifdef PROCESSANALYSIS
//         stop = std::chrono::high_resolution_clock::now();
//         duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//         //    std::printf("Block Reader time elapse is %zu\n",  duration.count());
//         TableCache::DataBlockFetchBeforeCacheElapseSum.fetch_add(duration.count());
// #endif
// #ifdef PROCESSANALYSIS
//         start = std::chrono::high_resolution_clock::now();
// #endif
//         block_iter->Seek(k);
// #ifdef PROCESSANALYSIS
//         stop = std::chrono::high_resolution_clock::now();
//         duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//         //    std::printf("Block Reader time elapse is %zu\n",  duration.count());
//         TableCache::DataBinarySearchTimeElapseSum.fetch_add(duration.count());
// #endif
//         if (block_iter->Valid()) {
//           (*handle_result)(arg, block_iter->key(), block_iter->value());
//           assert(*block_iter->key().data() == 0);
//         }
//         s = block_iter->status();
//         delete block_iter;

// #ifdef PROCESSANALYSIS
//         Saver* saver = reinterpret_cast<Saver*>(arg);
//         if(saver->state == kFound){
//           TableCache::foundNum.fetch_add(1);
//         }
// #endif

//       }else{
//         printf("block iterator invalid\n");
//         exit(1);
//       }
//       delete iiter;
//     }else{
// #ifdef PROCESSANALYSIS
//       auto start = std::chrono::high_resolution_clock::now();
//       TableCache::not_filtered.fetch_add(1);
// #endif

//       //    Iterator* iter = NewIterator(options);
//       //    iter->Seek(k);
//       // todo: Can we directly search by the index block without create a iterator?
//       Iterator* iiter = rep->index_block->NewIterator(rep->options.comparator);
//       iiter->Seek(k);
// #ifdef PROCESSANALYSIS
//       auto stop = std::chrono::high_resolution_clock::now();
//       auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//       //    std::printf("Block Reader time elapse is %zu\n",  duration.count());
//       TableCache::IndexBinarySearchTimeElapseSum.fetch_add(duration.count());
// #endif
//       if (iiter->Valid()){
//         //Early leave if the key does not match.
//         ParsedInternalKey parsed_key;
//         Saver* saver_ = reinterpret_cast<Saver*>(arg);
//         if (!ParseInternalKey(iiter->key(), &parsed_key)) {
//           // TOTHINK: may be the parse internal key is too slow?
//           saver_->state = kCorrupt;
//         } else {
//           if (saver_->ucmp->Compare(parsed_key.user_key, saver_->user_key) !=0) {
//             delete iiter;
//             return s;
//           }
//         }
//         // if the key is what we want, fetch the value from the remote memory
//         Slice handle = iiter->value();
//         BlockHandle bhandle;
//         bhandle.DecodeFrom(&handle);
//         //      rdma_mg->Deallocate_Local_RDMA_Slot(mr_addr, DataChunk);

//         auto rdma_mg = Env::Default()->rdma_mg;
//         Slice KV;
//         Slice key;
//         Slice value;
//         auto table_meta = rep->remote_table.lock();

//         s = ReadKVPair(&table_meta->remote_data_mrs, options,
//                        bhandle, &KV, table_meta->shard_target_node_id);

//         char* mr_addr = (char*)KV.data();
//         uint32_t key_size, value_size;
//         GetFixed32(&KV, &key_size);
//         GetFixed32(&KV, &value_size);
//         assert(key_size + value_size == KV.size());


//         key = Slice(KV.data(), key_size);
//         KV.remove_prefix(key_size);
//         assert(KV.size() == value_size);
//         value = KV;
//         (*handle_result)(arg, key, value);
//         //      rdma_mg->Deallocate_Local_RDMA_Slot(mr_addr, DataChunk);
//       }
//       delete iiter;

//     }


//   }

//   return s;
// }
//void Table::GetKV(Iterator* iiter) {
//
//}
uint64_t Table::ApproximateOffsetOf(const Slice& key) const {
  Iterator* index_iter = rep->index_block->NewIterator(rep->options.comparator);
  index_iter->Seek(key);
  uint64_t result;
  if (index_iter->Valid()) {
    BlockHandle handle;
    Slice input = index_iter->value();
    Status s = handle.DecodeFrom(&input);
    if (s.ok()) {
      result = handle.offset();
    } else {
      // Strange: we can't decode the block handle in the index block.
      // We'll just return the offset of the metaindex block, which is
      // close to the whole file size for this case.
      result = rep->metaindex_handle.offset();
    }
  } else {
    // key is past the last key in the file.  Approximate the offset
    // by returning the offset of the metaindex block (which is
    // right near the end of the file).
    result = rep->metaindex_handle.offset();
  }
  delete index_iter;
  return result;
}


}  // namespace TimberSaw
