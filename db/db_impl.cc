#include "util/flexcomp_stats.h"
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl.h"
#include "util/scan_rdma_stats.h"
#include "db/db_impl_sharding.h"
#include "db/builder.h"
#include "db/db_iter.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/memtable_list.h"
#include "db/table_cache.h"
#include "db/version_set.h"
#include "db/write_batch_internal.h"
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <fstream>
#include <set>
#include <string>
#include <utility>
#include <vector>
#include <numa.h>

#include "TimberSaw/db.h"
#include "TimberSaw/env.h"
#include "TimberSaw/status.h"
#include "TimberSaw/table.h"

#include "port/port.h"
#include "table/block.h"
#include "table/merger.h"
#include "table/table_builder_computeside.h"
#include "table/table_builder_bacs.h"
#include "table/two_level_iterator.h"
#include "util/coding.h"
#include "util/logging.h"
#include "util/mutexlock.h"
#include "util/crc32c.h"

namespace TimberSaw {


int SuperVersion::dummy = 0;
void* const SuperVersion::kSVInUse = &SuperVersion::dummy;
void* const SuperVersion::kSVObsolete = nullptr;
void SuperVersionUnrefHandle(void* ptr) {
  // UnrefHandle is called when a thread exists or a ThreadLocalPtr gets
  // destroyed. When former happens, the thread shouldn't see kSVInUse.
  // When latter happens, we are in ~ColumnFamilyData(), no get should happen as
  // well.
  SuperVersion* sv = static_cast<SuperVersion*>(ptr);
  bool was_last_ref __attribute__((__unused__));
  was_last_ref = sv->Unref();
  // Thread-local SuperVersions can't outlive ColumnFamilyData::super_version_.
  // This is important because we can't do SuperVersion cleanup here.
  // That would require locking DB mutex, which would deadlock because
  // SuperVersionUnrefHandle is called with locked ThreadLocalPtr mutex.
  assert(!was_last_ref);
}
// Information kept for every waiting writer
struct DBImpl::Writer {
  explicit Writer(port::Mutex* mu)
      : batch(nullptr), sync(false), done(false), cv(mu) {}

  Status status;
  WriteBatch* batch;
  bool sync;
  bool done;
  port::CondVar cv;
};

namespace {

std::string FormatTimestampMicros(uint64_t micros) {
  const time_t seconds = static_cast<time_t>(micros / 1000000);
  const int millis = static_cast<int>((micros % 1000000) / 1000);
  tm local_tm;
  localtime_r(&seconds, &local_tm);

  char buffer[64];
  std::snprintf(buffer, sizeof(buffer), "%04d-%02d-%02d %02d:%02d:%02d.%03d",
                local_tm.tm_year + 1900, local_tm.tm_mon + 1,
                local_tm.tm_mday, local_tm.tm_hour, local_tm.tm_min,
                local_tm.tm_sec, millis);
  return std::string(buffer);
}

void PrintTimedEvent(const char* tag, uint64_t start_micros,
                     uint64_t end_micros) {
  const std::string start_text = FormatTimestampMicros(start_micros);
  const std::string end_text = FormatTimestampMicros(end_micros);
  std::printf("[%s] START: %s, END: %s\n", tag, start_text.c_str(),
              end_text.c_str());
  std::fflush(stdout);
}

void PrintCompactionTimedEvent(const char* tag, uint64_t start_micros,
                               uint64_t end_micros, int level,
                               int first_level_inputs,
                               int second_level_inputs) {
  const std::string start_text = FormatTimestampMicros(start_micros);
  const std::string end_text = FormatTimestampMicros(end_micros);
  std::printf(
      "[%s] START: %s, END: %s, Level: %d, Input files: [%d, %d], Total "
      "time: %llu us\n",
      tag, start_text.c_str(), end_text.c_str(), level, first_level_inputs,
      second_level_inputs,
      static_cast<unsigned long long>(end_micros - start_micros));
  std::fflush(stdout);
}

}  // namespace




Options SanitizeOptions(const std::string& dbname,
                        const InternalKeyComparator* icmp,
                        const InternalFilterPolicy* ipolicy,
                        const Options& src) {
  Options result = src;
  result.comparator = icmp;
  result.filter_policy = (src.filter_policy != nullptr) ? ipolicy : nullptr;
//  ClipToRange(&result.max_open_files, 64 + kNumNonTableCacheFiles, 100000);
//  ClipToRange(&result.write_buffer_size, 64 << 10, 1 << 30);
//  ClipToRange(&result.max_file_size, 1 << 20, 1 << 30);
//  ClipToRange(&result.block_size, 1 << 10, 4 << 20);
  //TODO: recover the info log below try to understand why it will fail.
  if (result.info_log == nullptr) {
    // Open a log file in the same directory as the db
    src.env->CreateDir(dbname);  // In case it does not exist
    src.env->RenameFile(InfoLogFileName(dbname), OldInfoLogFileName(dbname));
    Status s = src.env->NewLogger(InfoLogFileName(dbname), &result.info_log);
    if (!s.ok()) {
      // No place suitable for logging
      result.info_log = nullptr;
    }
  }
//  if (result.block_cache == nullptr) {
//    result.block_cache = NewLRUCache(64 << 20);
//  }
  return result;
}

static size_t TableCacheSize(const Options& sanitized_options) {
#if TABLE_STRATEGY==2
  return sanitized_options.max_table_cache_size*TABLE_CACHE_SCALING_FACTOR;
#else
  // Reserve ten files or so for other uses and give the rest to TableCache.
  return sanitized_options.max_open_files - kNumNonTableCacheFiles;
#endif

}
SuperVersion::~SuperVersion() {
  for (auto td : to_delete) {
    delete td;
  }
}

SuperVersion* SuperVersion::Ref() {
  refs.fetch_add(1, std::memory_order_relaxed);
  return this;
}

bool SuperVersion::Unref() {
  // fetch_sub returns the previous value of ref
  uint32_t previous_refs = refs.fetch_sub(1);
  assert(previous_refs > 0);
  // TODO: change it back to assert(refs >=0);
  assert(refs >=0);
  return previous_refs == 1;

}

void SuperVersion::Cleanup() {
  assert(refs.load(std::memory_order_relaxed) == 0);
  imm->Unref();
  mem->Unref();
  // in case that the version list is messed up, do not delete it.
//  std::unique_lock<std::mutex> lck(*versionset_mutex);
  current->Unref(4);
//  lck.unlock();
  delete this;

}
SuperVersion::SuperVersion(MemTable* new_mem, MemTableListVersion* new_imm,
                           Version* new_current)
    :version_number(0), refs(0) {
  //Guarded by superversion_mtx, so those pointer will always be valide
  mem = new_mem;
  imm = new_imm;
  current = new_current;
  mem->Ref();
  imm->Ref();
  current->Ref(4);
}


DBImpl::DBImpl(const Options& raw_options, const std::string& dbname)
    : env_(raw_options.env),
      internal_comparator_(raw_options.comparator),
      internal_filter_policy_(raw_options.filter_policy),
      options_(SanitizeOptions(dbname, &internal_comparator_,
                               &internal_filter_policy_, raw_options)),
      owns_info_log_(options_.info_log != raw_options.info_log),
      owns_cache_(options_.block_cache != raw_options.block_cache),
      dbname_(dbname),

      table_cache_(new TableCache(dbname_, options_, TableCacheSize(options_))),

      db_lock_(nullptr),
      shutting_down_(false),
//      write_stall_cv(&write_stall_mutex_),
      mem_(nullptr),
      imm_(config::Immutable_FlushTrigger, config::Immutable_StopWritesTrigger,
           64 * 1024 * 1024 * config::Immutable_StopWritesTrigger),
      has_imm_(false),
      logfile_(nullptr),
      logfile_number_(0),
      log_(nullptr),
      seed_(0),
      tmp_batch_(new WriteBatch),
      background_compaction_scheduled_(false),
      manual_compaction_(nullptr),
      versions_(new VersionSet(dbname_, &options_, table_cache_,
                               &internal_comparator_, &superversion_memlist_mtx)),
      super_version_number_(0),
      super_version(nullptr), local_sv_(new ThreadLocalPtr(&SuperVersionUnrefHandle))
#ifdef PROCESSANALYSIS
      ,Total_time_elapse(0),
      flush_times(0)
#endif
{
  printf("DBImpl start\n");
#ifdef WITHPERSISTENCE
  env_->rdma_mg->Set_DB_handler(this);
#endif

//  for(auto iter : options_.ShardInfo){
//    versions_pool.insert({iter.first,
//         new VersionSet(dbname_, &options_, table_cache_, &internal_comparator_,
//                        &superversion_memlist_mtx, iter.first, iter.second)})
//  }
//  versions_pool = options_.ShardInfo
//        main_comm_threads.emplace_back(Clientmessagehandler());
  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
    mtx_imme = rdma_mg->mtx_imme_map.at(shard_target_node_id);
    imm_gen = rdma_mg->imm_gen_map.at(shard_target_node_id);
    imme_data = rdma_mg->imme_data_map.at(shard_target_node_id);
    byte_len = rdma_mg->byte_len_map.at(shard_target_node_id);
    cv_imme = rdma_mg->cv_imme_map.at(shard_target_node_id);


    //TODO: Make client handling thread only 1 per compute node-memory node connection.
//    main_comm_threads.emplace_back(
//        &DBImpl::client_message_polling_and_handling_thread, this, "main");
    while(rdma_mg->RPC_handler_thread_ready_num.load() != rdma_mg->memory_nodes.size());

    if (RDMA_Manager::node_id == 1){
      // every memory ndoe only get synced option one time from compute node 1
      for (int i = 0; i <  rdma_mg->memory_nodes.size(); ++i) {
        sync_option_to_remote(2*i);
      }

    }

//    for (int i = 0; i < rdma_mg->memory_nodes.size(); ++i) {
//      main_comm_threads.emplace_back(
//          &DBImpl::client_message_polling_and_handling_thread, this, "main");
//      main_comm_threads.back().detach();
//    }

    printf("communication thread created\n");
    //Wait for the clearance of pending receive work request from the last DB open.
//    {
//      std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
//      while (RPC_handler_thread_ready_num == 0) {
//        printf("Start to sleep\n");
//        write_stall_cv.wait(lck);
//        printf("Waked up\n");
//      }
//    }
    env_->SetBackgroundThreads(options_.max_background_flushes,ThreadPoolType::FlushThreadPool);
#ifdef PERFECT_THREAD_NUMBER_FOR_BGTHREADS
    int available_cpu_num = numa_num_task_cpus();
    while (!rdma_mg->remote_core_number_received.load());
    env_->SetBackgroundThreads(available_cpu_num + rdma_mg->remote_core_number_map.at(shard_target_node_id),ThreadPoolType::CompactionThreadPool);
    options_.MaxSubcompaction = available_cpu_num;

#else
    env_->SetBackgroundThreads(options_.max_background_compactions,ThreadPoolType::CompactionThreadPool);

#endif
    Unpin_bg_pool_.SetBackgroundThreads(1);
//    if (options_.block_cache != nullptr){
//      size_t size_in_gb = options_.block_cache->GetCapacity()/(1024*1024*1024) +1 +1;
//      for (size_t i = 0; i < size_in_gb; ++i) {
//        ibv_mr* mr;
//        char* buff;
//        rdma_mg->Local_Memory_Register(&buff, &mr, 1024*1024*1024, DataChunk);
//      }
//    }
    // Preallocate the RDMA local buffer. ADD extra 1GB to make sure covering all the table_cache.

//    ibv_mr contents = {};
//    rdma_mg->Allocate_Local_RDMA_Slot(contents, "DataBlock");
//    rdma_mg->Deallocate_Local_RDMA_Slot(contents.addr, "DataBlock");
//      rdma_mg->Remote_Memory_Register(1024*1024*1024);
//        std::string trial("trial");
//        rdma_mg->Remote_Query_Pair_Connection(trial);
//        std::shared_lock<std::shared_mutex> l(rdma_mg->qp_cq_map_mutex);
//
//        if (rdma_mg->res->qp_map.find(trial) != rdma_mg->res->qp_map.end()){
//          ibv_qp* qp = rdma_mg->res->qp_map.at(trial);
//          assert(rdma_mg->res->qp_main_connection_info.find(trial)!= rdma_mg->res->qp_main_connection_info.end());
//          l.unlock();
//          rdma_mg->modify_qp_to_reset(qp);
//          rdma_mg->connect_qp(qp, trial);
//        }else{
//          l.unlock();
//          rdma_mg->Remote_Query_Pair_Connection(trial);
//          l.lock();
//          ibv_qp* qp = rdma_mg->res->qp_map.at(trial);
//          l.unlock();
//        }
//      main_comm_threads.back().detach();
    printf("DBImpl finished\n");
//    ActivateRemoteCPURefresh();
    printf("Refresher start\n");
}
//This functon does not contain the creation of the client message handling thread
DBImpl::DBImpl(const Options& raw_options, const std::string& dbname,
               const std::string ub, const std::string lb)
    : upper_bound(ub),
      lower_bound(lb),
      env_(raw_options.env),
      internal_comparator_(raw_options.comparator),
      internal_filter_policy_(raw_options.filter_policy),
      options_(SanitizeOptions(dbname, &internal_comparator_,
                               &internal_filter_policy_, raw_options)),
      owns_info_log_(options_.info_log != raw_options.info_log),
      owns_cache_(options_.block_cache != raw_options.block_cache),
      dbname_(dbname),
      table_cache_(new TableCache(dbname_, options_, TableCacheSize(options_))),
      db_lock_(nullptr),
      shutting_down_(false),
      //      write_stall_cv(&write_stall_mutex_),
      mem_(nullptr),
      imm_(config::Immutable_FlushTrigger, config::Immutable_StopWritesTrigger,
           64ull * 1024 * 1024 * config::Immutable_StopWritesTrigger),
      has_imm_(false),
      logfile_(nullptr),
      logfile_number_(0),
      log_(nullptr),
      seed_(0),
      tmp_batch_(new WriteBatch),
      background_compaction_scheduled_(false),
      manual_compaction_(nullptr),
      versions_(new VersionSet(dbname_, &options_, table_cache_,
                               &internal_comparator_, &superversion_memlist_mtx)),
      super_version_number_(0),
      super_version(nullptr), local_sv_(new ThreadLocalPtr(&SuperVersionUnrefHandle)),
      shard_target_node_id(0)
{

  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  while(rdma_mg->RPC_handler_thread_ready_num.load() != rdma_mg->memory_nodes.size());

  if (RDMA_Manager::node_id == 1){
      // every memory ndoe only get synced option one time from compute node 1
      for (int i = 0; i <  rdma_mg->memory_nodes.size(); ++i) {
        sync_option_to_remote(2*i);
      }

  }
  // TODO: DBImpl is not a singleton, better to move the funciton below to a singleton.
  env_->SetBackgroundThreads(options_.max_background_flushes,ThreadPoolType::FlushThreadPool);
#ifdef PERFECT_THREAD_NUMBER_FOR_BGTHREADS
  int available_cpu_num = numa_num_task_cpus();
  while (!rdma_mg->remote_core_number_received.load());
  env_->SetBackgroundThreads(available_cpu_num + rdma_mg->remote_core_number_map.at(shard_target_node_id),ThreadPoolType::CompactionThreadPool);
  options_.MaxSubcompaction = available_cpu_num;

#else
  env_->SetBackgroundThreads(options_.max_background_compactions,ThreadPoolType::CompactionThreadPool);

#endif
}

DBImpl::~DBImpl() {
  printf("DBImpl deallocated\n");
  printf("Cache entried used is %f\n", table_cache_->CheckUtilizaitonOfCache());

  // -------------------------------------------------------------------
  // 🌟 第一步：立刻挂出“停业”牌子！绝对禁止后台启动任何新任务！
  // -------------------------------------------------------------------
  shutting_down_.store(true, std::memory_order_release);

  // -------------------------------------------------------------------
  // 🌟 第二步：如果有锁或者条件变量，最好在这里 notify_all 一下，
  // 唤醒那些可能正在 Sleep 或者 Wait 的后台线程，让它们看到 shutting_down_ == true 并退出。
  // (比如 bg_cv_.notify_all(); 如果你的代码里有的话)
  // -------------------------------------------------------------------

  // -------------------------------------------------------------------
  // 🌟 第三步：等待所有已有的后台任务主动结束。
  // -------------------------------------------------------------------
  // WaitforAllbgtasks(false);
  // std::cout << "All bg tasks finished\n" << std::endl;
  // 等待通信线程结束
  // for(int i = 0; i < main_comm_threads.size(); i++){
  //   main_comm_threads[i].join();
  // }

  // -------------------------------------------------------------------
  // 🌟 第四步：解封绝对底线防线！（把这段注释打开！）
  // 确保哪怕 ThreadPool 还在，属于当前 DB 的 compaction 任务也已经彻底归零。
  // -------------------------------------------------------------------
  // while (background_compaction_scheduled_ > 0) { // 加上 > 0 防止隐式类型问题
  //   env_->SleepForMicroseconds(10);
  // }
#ifdef PROCESSANALYSIS
  if (RDMA_Manager::ReadCount.load() != 0)
    printf("RDMA read operatoion average time duration: %zu, ReadNuM is%zu, "
        "total time is %zu\n",
        RDMA_Manager::RDMAReadTimeElapseSum.load()/RDMA_Manager::ReadCount.load(),
        RDMA_Manager::ReadCount.load(), RDMA_Manager::RDMAReadTimeElapseSum.load());
#endif
#ifdef GETANALYSIS
  if (RDMA_Manager::ReadCount1.load() != 0)
    printf("****Find MR average time duration: %zu, Allocate MR is %zu, "
        "Read NUm is %zu ****\n",
        RDMA_Manager::RDMAFindmrElapseSum.load()/RDMA_Manager::ReadCount1.load(),
        RDMA_Manager::RDMAMemoryAllocElapseSum.load()/RDMA_Manager::ReadCount1.load(), RDMA_Manager::ReadCount1.load());
#endif
//  undefine_mutex.Unlock();

  if (db_lock_ != nullptr) {
    env_->UnlockFile(db_lock_);
  }
  delete local_sv_;
  if (super_version!= nullptr && super_version->Unref())
    super_version->Cleanup();
//  if (local_sv_.get()->Get() != nullptr){
//    CleanupSuperVersion(static_cast<SuperVersion*>(local_sv_.get()->Get()));
//  }
//  local_sv_->Reset(nullptr);

  delete versions_;
  if (mem_ != nullptr) mem_.load()->SimpleDelete();
//  if (imm_ != nullptr) imm_.load()->SimpleDelete();
//  if (imm_ != nullptr) delete imm_;
  delete tmp_batch_;
  delete log_;
  delete logfile_;
  delete table_cache_;

  if (owns_info_log_) {
    delete options_.info_log;
  }
  if (owns_cache_) {
    delete options_.block_cache;
  }
#ifdef PROCESSANALYSIS
  if (flush_times.load() >0)
    printf("Memtable total flush time, number of flush, average flush time are %zu, %zu, %zu\n",
           Total_time_elapse.load(), flush_times.load(),
           Total_time_elapse.load()/flush_times.load());
#endif
}
// put the memtable to immutable table and flush all immutable to remote memory if the
// immutable trigger is 1. Wait for all the background task to finish.
void DBImpl::WaitforAllbgtasks(bool clear_mem) {
//  slow_down_compaction.store(false);
  if (clear_mem){
    std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
    MemTable* mem = mem_.load();
    //Use an iterator to check whether the current memtable is empty, if it is not
    // flush it before exit.
    Iterator* iter = mem->NewIterator();
    iter->SeekToFirst();
    if(iter->Valid()){
      mem->NotFullTableflush();
      MemTable* temp_mem = new MemTable(internal_comparator_);
      DEBUG_arg("Not full flushed table first seq number is %lu", mem->GetFirstseq());
      // Get the real largest seq because it is not a full table flush
      uint64_t last_mem_seq = mem->Getlargest_seq();
      temp_mem->SetFirstSeq(last_mem_seq+1);
      // starting from this sequenctial number, the data should write to the new memtable
      // set the immutable as seq_num - 1
      temp_mem->SetLargestSeq(last_mem_seq + MEMTABLE_SEQ_SIZE);
      temp_mem->Ref();
      mem->SetFlushState(MemTable::FLUSH_REQUESTED);
      mem_.store(temp_mem);
      //set the flush flag for imm
      assert(imm_.current_memtable_num() <= config::Immutable_StopWritesTrigger);
      imm_.Add(mem);
      has_imm_.store(true, std::memory_order_release);
      InstallSuperVersion();
      // if we have create a new table then the new table will definite be
      // the table we will write.

      //        imm_mtx.unlock();
      MaybeScheduleFlushOrCompaction();
    }

    lck.unlock();
  }
  // Reset the trigger
//  int temp = config::Immutable_FlushTrigger;

  while (imm_.IsFlushDoable()){
    usleep(10);
    ForceCompactMemTable();
  };
  MaybeScheduleFlushOrCompaction();
  // Trim all the immutable histories
  imm_.TrimHistory(nullptr, (config::Immutable_StopWritesTrigger + 16)* 64ull*1024*1024);
  InstallSuperVersion();
  bool version_not_ready = true;
  bool immutable_list_not_ready = true;
  // Note there could be ongoing compaction thread unfinished, even if the two
  // conditions are both false.
  while( version_not_ready || immutable_list_not_ready){
    MaybeScheduleFlushOrCompaction();
    //TODO: we can implement a wait here.
    usleep(100000);
    version_not_ready = versions_->AllCompactionNotFinished();

    immutable_list_not_ready = imm_.AllFlushNotFinished();
  }

  return ;

//  config::Immutable_FlushTrigger = temp;
  //chuqing: activate here, didnot work
  // ActivateRemoteCPURefresh();
  
}
Status DBImpl::NewDB() {
  VersionEdit new_db(0);
  new_db.SetComparatorName(user_comparator()->Name());
  new_db.SetLogNumber(0);
  new_db.SetNextFile(2);
  new_db.SetLastSequence(0);

  const std::string manifest = DescriptorFileName(dbname_, 1);
  WritableFile* file;
  Status s = env_->NewWritableFile(manifest, &file);
  if (!s.ok()) {
    return s;
  }
  {
    log::Writer log(file);
    std::string record;
    new_db.EncodeTo(&record);
    s = log.AddRecord(record);
    if (s.ok()) {
      s = file->Sync();
    }
    if (s.ok()) {
      s = file->Close();
    }
  }
  delete file;
  if (s.ok()) {
    // Make "CURRENT" file that points to the new manifest file.
    s = SetCurrentFile(env_, dbname_, 1);
  } else {
    env_->RemoveFile(manifest);
  }
  return s;
}

void DBImpl::MaybeIgnoreError(Status* s) const {
  if (s->ok() || options_.paranoid_checks) {
    // No change needed
  } else {
    Log(options_.info_log, "Ignoring error %s", s->ToString().c_str());
    *s = Status::OK();
  }
}

void DBImpl::RemoveObsoleteFiles() {
  // undefine_mutex.AssertHeld(); // 如果你的锁机制还在用这个，就保留

  if (!bg_error_.ok()) {
    // After a background error, we don't know whether a new version may
    // or may not have been committed, so we cannot safely garbage collect.
    return;
  }

  // 🌟 1. 收集生死簿：生成当前所有【绝对存活】的文件号集合
  std::set<uint64_t> live;
  // for (auto out : pending_outputs_) {
  //     live.insert(out); // 正在生成的输出文件绝对不能删
  // }
  versions_->AddLiveFiles(&live);

  // 🌟 2. 存算分离专属 GC：清洗纯内存和远端虚拟表
  // 将生死簿交给 TableCache，让它把不在簿子上的 Virtual Table 彻底超度！
  if (table_cache_ != nullptr) {
      table_cache_->PurgeObsoleteFiles(live);
  }

  // ---------------------------------------------------------
  // 3. 原生逻辑：清理本地残留的物理日志、Manifest 和锁文件
  // ---------------------------------------------------------
  std::vector<std::string> filenames;
  env_->GetChildren(dbname_, &filenames);  // Ignoring errors on purpose
  uint64_t number;
  FileType type;
  std::vector<std::string> files_to_delete;
  
  for (std::string& filename : filenames) {
    if (ParseFileName(filename, &number, &type)) {
      bool keep = true;
      switch (type) {
        case kLogFile:
          keep = ((number >= versions_->LogNumber()) ||
                  (number == versions_->PrevLogNumber()));
          break;
        case kDescriptorFile:
          // Keep my manifest file, and any newer incarnations'
          keep = (number >= versions_->ManifestFileNumber());
          break;
        case kTableFile:
          // 如果本地有退化落盘的 SSTable，也顺手用生死簿判定
          keep = (live.find(number) != live.end());
          break;
        case kTempFile:
          keep = (live.find(number) != live.end());
          break;
        case kCurrentFile:
        case kDBLockFile:
        case kInfoLogFile:
          keep = true;
          break;
      }

      if (!keep) {
        files_to_delete.push_back(std::move(filename));
        // 这里只是打印，不用调用 table_cache_->Evict，上面第二步已经做过了
        Log(options_.info_log, "Delete local type=%d #%lld\n", static_cast<int>(type),
            static_cast<unsigned long long>(number));
      }
    }
  }

  // 执行本地物理删除
  for (const std::string& filename : files_to_delete) {
    env_->RemoveFile(dbname_ + "/" + filename);
  }
}

Status DBImpl::Recover(VersionEdit* edit, bool* save_manifest) {
  undefine_mutex.AssertHeld();

  // Ignore error from CreateDir since the creation of the DB is
  // committed only when the descriptor is created, and this directory
  // may already exist from a previous failed creation attempt.
  env_->CreateDir(dbname_);
  assert(db_lock_ == nullptr);
  Status s = Status::OK();
//  Status s = env_->LockFile(LockFileName(dbname_), &db_lock_);
//  if (!s.ok()) {
//    return s;
//  }

  if (!env_->FileExists(CurrentFileName(dbname_))) {
    if (options_.create_if_missing) {
      Log(options_.info_log, "Creating DB %s since it was missing.",
          dbname_.c_str());
      s = NewDB();
      if (!s.ok()) {
        return s;
      }
    } else {
      return Status::InvalidArgument(
          dbname_, "does not exist (create_if_missing is false)");
    }
  } else {
    if (options_.error_if_exists) {
      return Status::InvalidArgument(dbname_,
                                     "exists (error_if_exists is true)");
    }
  }

  s = versions_->Recover(save_manifest);
  if (!s.ok()) {
    return s;
  }
  SequenceNumber max_sequence(0);

  // Recover from all newer log files than the ones named in the
  // descriptor (new log files may have been added by the previous
  // incarnation without registering them in the descriptor).
  //
  // Note that PrevLogNumber() is no longer used, but we pay
  // attention to it in case we are recovering a database
  // produced by an older version of TimberSaw.
  const uint64_t min_log = versions_->LogNumber();
  const uint64_t prev_log = versions_->PrevLogNumber();
  std::vector<std::string> filenames;
  s = env_->GetChildren(dbname_, &filenames);
  if (!s.ok()) {
    return s;
  }
  std::set<uint64_t> expected;
  versions_->AddLiveFiles(&expected);
  uint64_t number;
  FileType type;
  std::vector<uint64_t> logs;
  for (size_t i = 0; i < filenames.size(); i++) {
    if (ParseFileName(filenames[i], &number, &type)) {
      expected.erase(number);
      if (type == kLogFile && ((number >= min_log) || (number == prev_log)))
        logs.push_back(number);
    }
  }
  if (!expected.empty()) {
    char buf[50];
    std::snprintf(buf, sizeof(buf), "%d missing files; e.g.",
                  static_cast<int>(expected.size()));
    return Status::Corruption(buf, TableFileName(dbname_, *(expected.begin())));
  }

  // Recover in the order in which the logs were generated
  std::sort(logs.begin(), logs.end());
  for (size_t i = 0; i < logs.size(); i++) {
    s = RecoverLogFile(logs[i], (i == logs.size() - 1), save_manifest, edit,
                       &max_sequence);
    if (!s.ok()) {
      return s;
    }

    // The previous incarnation may not have written any MANIFEST
    // records after allocating this log number.  So we manually
    // update the file number allocation counter in VersionSet.
    versions_->MarkFileNumberUsed(logs[i]);
  }

  if (versions_->LastSequence() < max_sequence) {
    versions_->SetLastSequence(max_sequence);
  }

  return Status::OK();
}

Status DBImpl::RecoverLogFile(uint64_t log_number, bool last_log,
                              bool* save_manifest, VersionEdit* edit,
                              SequenceNumber* max_sequence) {
  struct LogReporter : public log::Reader::Reporter {
    Env* env;
    Logger* info_log;
    const char* fname;
    Status* status;  // null if options_.paranoid_checks==false
    void Corruption(size_t bytes, const Status& s) override {
      Log(info_log, "%s%s: dropping %d bytes; %s",
          (this->status == nullptr ? "(ignoring error) " : ""), fname,
          static_cast<int>(bytes), s.ToString().c_str());
      if (this->status != nullptr && this->status->ok()) *this->status = s;
    }
  };

  undefine_mutex.AssertHeld();

  // Open the log file
  std::string fname = LogFileName(dbname_, log_number);
  SequentialFile* file;
  Status status = env_->NewSequentialFile(fname, &file);
  if (!status.ok()) {
    MaybeIgnoreError(&status);
    return status;
  }

  // Create the log reader.
  LogReporter reporter;
  reporter.env = env_;
  reporter.info_log = options_.info_log;
  reporter.fname = fname.c_str();
  reporter.status = (options_.paranoid_checks ? &status : nullptr);
  // We intentionally make log::Reader do checksumming even if
  // paranoid_checks==false so that corruptions cause entire commits
  // to be skipped instead of propagating bad information (like overly
  // large sequence numbers).
  log::Reader reader(file, &reporter, true /*checksum*/, 0 /*initial_offset*/);
  Log(options_.info_log, "Recovering log #%llu",
      (unsigned long long)log_number);

  // Read all the records and add to a memtable
  std::string scratch;
  Slice record;
  WriteBatch batch;
  int compactions = 0;
  MemTable* mem = nullptr;
  while (reader.ReadRecord(&record, &scratch) && status.ok()) {
    if (record.size() < 12) {
      reporter.Corruption(record.size(),
                          Status::Corruption("log record too small"));
      continue;
    }
    WriteBatchInternal::SetContents(&batch, record);

    if (mem == nullptr) {
      mem = new MemTable(internal_comparator_);
      mem->Ref();
    }
    status = WriteBatchInternal::InsertInto(&batch, mem);
    MaybeIgnoreError(&status);
    if (!status.ok()) {
      break;
    }
    const SequenceNumber last_seq = WriteBatchInternal::Sequence(&batch) +
                                    WriteBatchInternal::Count(&batch) - 1;
    if (last_seq > *max_sequence) {
      *max_sequence = last_seq;
    }

    if (mem->ApproximateMemoryUsage() > options_.write_buffer_size) {
      compactions++;
      *save_manifest = true;
      status = WriteLevel0Table(mem, edit, nullptr);
      mem->Unref();
      mem = nullptr;
      if (!status.ok()) {
        // Reflect errors immediately so that conditions like full
        // file-systems cause the DB::Open() to fail.
        break;
      }
    }
  }

  delete file;

  // See if we should keep reusing the last log file.
  if (status.ok() && options_.reuse_logs && last_log && compactions == 0) {
    assert(logfile_ == nullptr);
    assert(log_ == nullptr);
    assert(mem_ == nullptr);
    uint64_t lfile_size;
    if (env_->GetFileSize(fname, &lfile_size).ok() &&
        env_->NewAppendableFile(fname, &logfile_).ok()) {
      Log(options_.info_log, "Reusing old log %s \n", fname.c_str());
      log_ = new log::Writer(logfile_, lfile_size);
      logfile_number_ = log_number;
      if (mem != nullptr) {
        mem_.store(mem);
        mem = nullptr;
      } else {
        // mem can be nullptr if lognum exists but was empty.
        mem_.store(new MemTable(internal_comparator_));
        mem_.load()->Ref();
      }
    }
  }

  if (mem != nullptr) {
    // mem did not get reused; compact it.
    if (status.ok()) {
      *save_manifest = true;
      status = WriteLevel0Table(mem, edit, nullptr);
    }
    mem->Unref();
  }

  return status;
}

Status DBImpl::WriteLevel0Table(FlushJob* job, VersionEdit* edit) {
//  undefine_mutex.AssertHeld();
  const uint64_t start_micros = env_->NowMicros();
  //Mark all memtable as FLUSHPROCESSING.
  job->SetAllMemStateProcessing();
  std::shared_ptr<RemoteMemTableMetaData> meta = std::make_shared<RemoteMemTableMetaData>(0,versions_->table_cache_,
                                               shard_target_node_id);
  job->sst = meta;
  meta->number = versions_->NewFileNumber();
  DEBUG_arg("new file number for flushing is %lu\n", meta->number);
//  pending_outputs_.insert(meta->number);
  Iterator* iter = imm_.MakeInputIterator(job);
  Log(options_.info_log, "Level-0 table #%llu: started",
      (unsigned long long)meta->number);
//  printf("now system start to serializae mem %p\n", mem);
  Status s;
  {
//    undefine_mutex.Unlock();
#if TABLE_STRATEGY==0
    s = job->BuildTable(dbname_, env_, options_, table_cache_, iter, meta,
                        Flush, shard_target_node_id, block_based);
#elif  TABLE_STRATEGY==1
    s = job->BuildTable(dbname_, env_, options_, table_cache_, iter, meta,
                        Flush, shard_target_node_id, byte_addressable);
#else
    s = job->BuildTable(dbname_, env_, options_, table_cache_, iter, meta,
                        Flush, shard_target_node_id, byte_addressable);
#endif
//    undefine_mutex.Lock();
  }
//  printf("remote table use count after building %ld\n", meta.use_count());
//  Log(options_.info_log, "Level-0 table #%llu: %lld bytes %s",
//      (unsigned long long)meta.number, (unsigned long long)meta.file_size,
//      s.ToString().c_str());
  delete iter;
//  pending_outputs_.erase(meta->number);

  // Note that if file_size is zero, the file has been deleted and
  // should not be added to the manifest.
  int level = 0;

  if (s.ok() && meta->file_size > 0) {
//    const Slice min_user_key = meta->smallest.user_key();
//    const Slice max_user_key = meta->largest.user_key();
//    if (base != nullptr) {
//      level = base->PickLevelForMemTableOutput(min_user_key, max_user_key);
//    }
    meta->level = 0;
    // memtable and Version share the same metadata owner; no ownership transfer.
    //No need to add file here, we will add to the version edit in Try install flush
    // result
//    edit->AddFile(0, meta);
//    assert(edit->GetNewFilesNum()==1);
  }

  CompactionStats stats;
  stats.micros = env_->NowMicros() - start_micros;
  stats.bytes_written = meta->file_size;
  stats_[level].Add(stats);
//  write_stall_mutex_.AssertNotHeld();
  return s;
}
Status DBImpl::WriteLevel0Table(MemTable* job, VersionEdit* edit,
                                Version* base) {
//  undefine_mutex.AssertHeld();
  //The program should never goes here.
  assert(false);
  const uint64_t start_micros = env_->NowMicros();
  std::shared_ptr<RemoteMemTableMetaData> meta = std::make_shared<RemoteMemTableMetaData>(0, versions_->table_cache_,
                                               shard_target_node_id);
  meta->number = versions_->NewFileNumber();
//  pending_outputs_.insert(meta->number);
  Iterator* iter = job->NewIterator();
  Log(options_.info_log, "Level-0 table #%llu: started",
      (unsigned long long)meta->number);
//  printf("now system start to serializae mem %p\n", mem);
  Status s;
  {
//    undefine_mutex.Unlock();
    s = BuildTable(dbname_, env_, options_, table_cache_, iter, meta, Flush);
//    undefine_mutex.Lock();
  }
//  printf("remote table use count after building %ld\n", meta.use_count());
//  Log(options_.info_log, "Level-0 table #%llu: %lld bytes %s",
//      (unsigned long long)meta.number, (unsigned long long)meta.file_size,
//      s.ToString().c_str());
  delete iter;
//  pending_outputs_.erase(meta->number);

  // Note that if file_size is zero, the file has been deleted and
  // should not be added to the manifest.
  int level = 0;
  if (s.ok() && meta->file_size > 0) {
    const Slice min_user_key = meta->smallest.user_key();
    const Slice max_user_key = meta->largest.user_key();
    if (base != nullptr) {
      level = base->PickLevelForMemTableOutput(min_user_key, max_user_key);
    }
//    edit->AddFile(level, meta);
  }

  CompactionStats stats;
  stats.micros = env_->NowMicros() - start_micros;
  stats.bytes_written = meta->file_size;
  stats_[level].Add(stats);
//  write_stall_mutex_.AssertNotHeld();
  return s;
}

//void DBImpl::CompactMemTable() {
////  undefine_mutex.AssertHeld();
//  //TOTHINK What will happen if we remove the mutex in the future?
//  MemTable* mem = mem_.load();
//  MemTable* imm = imm_.load();
//  assert(imm != nullptr);
//  assert(!imm->CheckFlushInProcess());
//
//  // Save the contents of the memtable as a new Table
//  VersionEdit edit;
//  Version* base = versions_->current();
//  // wait for the ongoing writes for 1 millisecond.
//  size_t counter = 0;
//  // wait for the immutable to get ready to flush. the signal here is prepare for
//  // the case that the thread this immutable is under the control of conditional
//  // variable.
////-----------------seldom Lock----------------------------
//  while(!imm->able_to_flush){
//    counter++;
//    if (counter==500){
//      printf("signal all the wait threads\n");
//      usleep(10);
//      write_stall_cv.SignalAll();
//      counter = 0;
//    }
//  }
////---------------Lock free version -----------------------
////  while(!imm->able_to_flush){
////
////    counter++;
////    if (counter==5000){
//////      printf("signal all the wait threads\n");
//////      write_stall_cv.SignalAll();
////      usleep(10);
////      counter = 0;
////    }
////  }
//
//  imm->SetFlushState(MemTable::FLUSH_PROCESSING);
//  base->Ref();
//  Status s = WriteLevel0Table(imm, &edit, base);
//  base->Unref();
//
//  if (s.ok() && shutting_down_.load(std::memory_order_acquire)) {
//    s = Status::IOError("Deleting DB during memtable compaction");
//  }
//
//  // Replace immutable memtable with the generated Table
//  // TODO: use tryinstall flush result here
//  if (s.ok()) {
//    edit.SetPrevLogNumber(0);
//    edit.SetLogNumber(logfile_number_);  // Earlier logs no longer needed
//    s = versions_->LogAndApply(&edit);
//  }else{
//    printf("version apply failed");
//  }
////-------------------- seldom Lock version----------------
//  if (s.ok()) {
//    // Commit to the new state
////    printf("imm table head node %p has is still alive\n", mem->GetTable()->GetHeadNode()->Next(0));
//    imm_mtx.lock();
//    MemTable* imm = imm_.load();
//
//    imm->Unref();
////    printf("mem %p has been deleted\n", imm);
////    printf("mem %p has is still alive\n", mem);
////    printf("After mem dereference head node of the imm %p\n", mem->GetTable()->GetHeadNode()->Next(0));
//    imm_.store(nullptr);
//    imm_mtx.unlock();
//
//    write_stall_cv.SignalAll();
//    has_imm_.store(false, std::memory_order_release);
//    // TODO how to remove the obsoleted remote memtable?
////    RemoveObsoleteFiles();
//// ----------------Lock-free version below--------------------
////  if (s.ok()) {
////    // Commit to the new state
//////    printf("imm table head node %p has is still alive\n", mem->GetTable()->GetHeadNode()->Next(0));
//////    undefine_mutex.Lock();
////    MemTable* imm = imm_.load();
////
////    imm->Unref();
//////    printf("mem %p has been deleted\n", imm);
//////    printf("mem %p has is still alive\n", mem);
//////    printf("After mem dereference head node of the imm %p\n", mem->GetTable()->GetHeadNode()->Next(0));
////    imm_.store(nullptr);
//////    undefine_mutex.Unlock();
//////    write_stall_cv.SignalAll();
////    has_imm_.store(false, std::memory_order_release);
////    // TODO how to remove the obsoleted remote memtable?
//////    RemoveObsoleteFiles();
//  } else {
//    RecordBackgroundError(s);
//  }
//}
void DBImpl::CompactMemTable() {
//  undefine_mutex.AssertHeld();
  //TOTHINK What will happen if we remove the mutex in the future?

  // Save the contents of the memtable as a new Table
  VersionEdit edit(0);
//  Version* base = versions_->current();
  // wait for the ongoing writes for 1 millisecond.
  size_t counter = 0;
  // wait for the immutable to get ready to flush. the signal here is prepare for
  // the case that the thread this immutable is under the control of conditional
  // variable.
  //TODO: sometimes there is a racing bug below, need to fix it after the deadline
  FlushJob f_job(&write_stall_cv, &internal_comparator_);
  { //This code should synchronized outside the superversion mutex, since nothing
    // has been changed for superversion.
//    std::unique_lock<std::mutex> l(imm_.imm_mtx);
    std::unique_lock<std::mutex> l(superversion_memlist_mtx);
    if (imm_.IsFlushPending())
      imm_.PickMemtablesToFlush(&f_job.mem_vec);
    else
      return;
  }
  DEBUG_arg("picked metable number is %lu", f_job.mem_vec.size());
  f_job.Waitforpendingwriter();

//  imm->SetFlushState(MemTable::FLUSH_PROCESSING);
//  base->Ref();
#ifdef PROCESSANALYSIS
//  auto start = std::chrono::high_resolution_clock::now();
#endif
//  const uint64_t flush_start_micros = env_->NowMicros();
  Status s = WriteLevel0Table(&f_job, &edit);
#ifdef PROCESSANALYSIS
//  auto stop = std::chrono::high_resolution_clock::now();
//  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(stop - start);
//  Total_time_elapse.fetch_add(duration.count());
//  flush_times.fetch_add(1);
//#ifndef NDEBUG
//      printf("memtable flushing time elapse (%ld) us, immutable num is %lu\n", duration.count(), f_job.mem_vec.size());
//#endif
#endif
  //  base->Unref();
//  assert(edit.GetNewFilesNum()==1);

  TryInstallMemtableFlushResults(&f_job, versions_, f_job.sst, &edit);
//  MaybeScheduleFlushOrCompaction();
  // The index checking below is supposed to be deleted.
//  if (s.ok()) {
//    // Verify that the table is usable
//    for(const auto& meta : *edit.GetNewFiles()){
////      printf("delete flushed table\n");
//      Iterator* it = table_cache_->NewIterator(ReadOptions(), meta.second);
//      s = it->status();
//      delete it;
//
//    }
//    //#ifndef NDEBUG
//    //      it->SeekToFirst();
//    //      size_t counter = 0;
//    //      while(it->Valid()){
//    //        counter++;
//    //        it->Next();
//    //      }
//    //      assert(counter = Not_drop_counter);
//    //#endif
//  }
  if (s.ok() && shutting_down_.load(std::memory_order_acquire)) {
    s = Status::IOError("Deleting DB during memtable compaction");
  }
//  const uint64_t flush_end_micros = env_->NowMicros();
//  PrintTimedEvent("Flush", flush_start_micros, flush_end_micros);
}
void DBImpl::ForceCompactMemTable() {
  //  undefine_mutex.AssertHeld();
  //TOTHINK What will happen if we remove the mutex in the future?

  // Save the contents of the memtable as a new Table
  VersionEdit edit(0);
  //  Version* base = versions_->current();
  // wait for the ongoing writes for 1 millisecond.
  size_t counter = 0;
  // wait for the immutable to get ready to flush. the signal here is prepare for
  // the case that the thread this immutable is under the control of conditional
  // variable.
  FlushJob f_job(&write_stall_cv, &internal_comparator_);
  { //This code should synchronized outside the superversion mutex, since nothing
    // has been changed for superversion.
    std::unique_lock<std::mutex> l(FlushPickMTX);
    if (imm_.IsFlushDoable()){
      imm_.PickMemtablesToFlush(&f_job.mem_vec);
    }else{
      return ;
    }

  }
  DEBUG_arg("picked metable number is %lu", f_job.mem_vec.size());
  f_job.Waitforpendingwriter();

//  imm->SetFlushState(MemTable::FLUSH_PROCESSING);
//  base->Ref();
#ifdef PROCESSANALYSIS
//  auto start = std::chrono::high_resolution_clock::now();
#endif
//  const uint64_t flush_start_micros = env_->NowMicros();
  Status s = WriteLevel0Table(&f_job, &edit);
#ifdef PROCESSANALYSIS
//  auto stop = std::chrono::high_resolution_clock::now();
//  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(stop - start);
//  Total_time_elapse.fetch_add(duration.count());
//  flush_times.fetch_add(1);
  //#ifndef NDEBUG
//  printf("memtable flushing time elapse (%ld) us, immutable num is %lu\n", duration.count(), f_job.mem_vec.size());
//#endif
#endif
  //  base->Unref();
  //  assert(edit.GetNewFilesNum()==1);

  TryInstallMemtableFlushResults(&f_job, versions_, f_job.sst, &edit);
  //  MaybeScheduleFlushOrCompaction();
  if (s.ok() && shutting_down_.load(std::memory_order_acquire)) {
    s = Status::IOError("Deleting DB during memtable compaction");
  }
//  const uint64_t flush_end_micros = env_->NowMicros();
//  PrintTimedEvent("Flush", flush_start_micros, flush_end_micros);
}
//NOte: deprecated function
void DBImpl::CompactRange(const Slice* begin, const Slice* end) {
  int max_level_with_files = 1;
  {
    MutexLock l(&undefine_mutex);
    Version* base = versions_->current();
    for (int level = 1; level < config::kNumLevels; level++) {
      if (base->OverlapInLevel(level, begin, end)) {
        max_level_with_files = level;
      }
    }
  }
//  TEST_CompactMemTable();  // TODO(sanjay): Skip if memtable does not overlap
  for (int level = 0; level < max_level_with_files; level++) {
    TEST_CompactRange(level, begin, end);
  }
}

void DBImpl::TEST_CompactRange(int level, const Slice* begin,
                               const Slice* end) {
  assert(level >= 0);
  assert(level + 1 < config::kNumLevels);

  InternalKey begin_storage, end_storage;

  ManualCompaction manual;
  manual.level = level;
  manual.done = false;
  if (begin == nullptr) {
    manual.begin = nullptr;
  } else {
    begin_storage = InternalKey(*begin, kMaxSequenceNumber, kValueTypeForSeek);
    manual.begin = &begin_storage;
  }
  if (end == nullptr) {
    manual.end = nullptr;
  } else {
    end_storage = InternalKey(*end, 0, static_cast<ValueType>(0));
    manual.end = &end_storage;
  }

//  MutexLock l(&undefine_mutex);
//  while (!manual.done && !shutting_down_.load(std::memory_order_acquire) &&
//         bg_error_.ok()) {
//    if (manual_compaction_ == nullptr) {  // Idle
//      manual_compaction_ = &manual;
//      MaybeScheduleFlushOrCompaction();
//    } else {  // Running either my compaction or another compaction.
//      write_stall_cv.wait(imm_mtx);
//    }
//  }
  if (manual_compaction_ == &manual) {
    // Cancel my manual compaction since we aborted early for some reason.
    manual_compaction_ = nullptr;
  }
}

//Status DBImpl::TEST_CompactMemTable() {
//  // nullptr batch means just wait for earlier writes to be done
//  Status s = Write(WriteOptions(), nullptr);
//  if (s.ok()) {
//    // Wait until the compaction completes
//    MutexLock l(&undefine_mutex);
//    while (imm_ != nullptr && bg_error_.ok()) {
//      write_stall_cv.Wait();
//    }
//    if (imm_ != nullptr) {
//      s = bg_error_;
//    }
//  }
//  return s;
//}

void DBImpl::RecordBackgroundError(const Status& s) {
//  undefine_mutex.AssertHeld();
  if (bg_error_.ok()) {
    bg_error_ = s;
    write_stall_cv.notify_all();
  }
}

void DBImpl::MaybeScheduleSpaceGc() {
  auto mg=env_->rdma_mg;
  if(mg->space_gc_inflight_.load()) { versions_->space_gc_priority_.store(false); return; }
  if(env_->NowMicros()<next_space_gc_plan_us_.load())return;
  bool expected=false;
  if(!space_gc_planner_queued_.compare_exchange_strong(expected,true))return;
  versions_->space_gc_priority_.store(mg->space_gc_pressure_.load());
  env_->Schedule(&DBImpl::BGSpaceGcPlan,this);
}

void DBImpl::BGSpaceGcPlan(void* arg) { static_cast<DBImpl*>(arg)->PlanSpaceGc(); }

void DBImpl::PlanSpaceGc() {
  auto mg=env_->rdma_mg;
  next_space_gc_plan_us_.store(env_->NowMicros()+100000);
  if(shutting_down_.load() || mg->space_gc_inflight_.load()) {
    versions_->space_gc_priority_.store(false); space_gc_planner_queued_.store(false); return;
  }
  const uint64_t used=mg->MemoryPressureBytes();
  if(used>=mg->space_gc_high_bytes_)mg->space_gc_pressure_.store(true);
  else if(used<=mg->space_gc_low_bytes_)mg->space_gc_pressure_.store(false);
  const bool pressure=mg->space_gc_pressure_.load();
  std::unique_lock<std::mutex> lock(superversion_memlist_mtx);
  Version* current=versions_->current();
  std::vector<SpaceGcFile> files;
  std::vector<PayloadGarbageFile> payload_files;
  std::vector<std::shared_ptr<RemoteMemTableMetaData>> metas;
  std::vector<int> levels;
  std::unordered_map<uint64_t,uint64_t> owner_bytes;
  std::vector<size_t> by_level[config::kNumLevels];
  bool busy=false;
  for(int level=0;level<config::kNumLevels;++level) {
    const bool level_busy=versions_->level_is_locked_[level].load() || !current->in_progress[level].empty();
    busy=busy||level_busy;
    for(const auto& meta:current->FilesForSpaceGc(level)) {
      SpaceGcFile file{meta->number,meta->file_size,{}};
      payload_files.push_back(meta->GarbageAccountingFile());
      if(meta->is_virtual) {
        for(const auto& owner:meta->parent_metas) {
          file.owners.push_back(owner->number);owner_bytes[owner->number]=owner->AllocatedSlotBytes();
        }
      } else {file.owners.push_back(meta->number);owner_bytes[meta->number]=meta->AllocatedSlotBytes();}
      const size_t i=files.size();files.push_back(std::move(file));metas.push_back(meta);levels.push_back(level);
      if(level>0 && !level_busy && meta->is_virtual && !meta->UnderCompaction)by_level[level].push_back(i);
    }
  }
  const PayloadGarbageAccounting payload_accounting(payload_files);
  std::vector<size_t> best;
  SpaceGcEstimate best_est;
  auto consider=[&](const std::vector<size_t>& candidate) {
    if(candidate.empty())return;
    auto e=EstimateSpaceGc(files,candidate,owner_bytes);
    std::unordered_set<uint64_t> selected_owners;
    for(auto i:candidate)for(auto id:files[i].owners)selected_owners.insert(id);
    const auto garbage=payload_accounting.ForOwners(selected_owners);
    if(!garbage.valid)return;
    e.garbage_ratio=garbage.ratio();
    if(SpaceGcEligible(e,pressure,options_.garbage_ratio_threshold,used,mg->space_gc_budget_bytes_) &&
       (best.empty() || e.score>best_est.score)) {best=candidate;best_est=e;}
  };
  // Runs are cheap to clean when they own their inputs exclusively. A whole
  // level (including L3+) or the available cross-level union can release
  // shared physical inputs which no individual virtual output can release.
  std::vector<size_t> all_virtual;
  for(int level=1;level<config::kNumLevels;++level) {
    consider(by_level[level]);
    std::map<uint64_t,std::vector<size_t>> runs;
    for(auto i:by_level[level])runs[metas[i]->sub_level_id].push_back(i);
    for(const auto& run:runs)consider(run.second);
    all_virtual.insert(all_virtual.end(),by_level[level].begin(),by_level[level].end());
  }
  consider(all_virtual);
  if(best.empty()) {
    versions_->space_gc_priority_.store(pressure && busy);
    lock.unlock();space_gc_planner_queued_.store(false);
    if(pressure && busy) {
      // Let an already-running merge finish, but don't let fresh merge jobs
      // repeatedly take the GC candidate first. No foreground rate limiter.
      env_->SleepForMicroseconds(1000);next_space_gc_plan_us_.store(0);MaybeScheduleSpaceGc();
    }
    return;
  }
  bool expected=false;
  if(!mg->space_gc_inflight_.compare_exchange_strong(expected,true)) {
    versions_->space_gc_priority_.store(false);space_gc_planner_queued_.store(false);return;
  }
  auto* task=new SpaceGcTask;
  task->db=this;task->estimate=best_est;task->used_before=used;
  std::unordered_set<int> selected_levels;
  for(auto i:best) {
    metas[i]->UnderCompaction=true;task->files.push_back(metas[i]);selected_levels.insert(levels[i]);
  }
  for(auto level:selected_levels) {versions_->level_is_locked_[level].store(true);task->levels.push_back(level);}
  mg->space_gc_reserved_bytes_.store(best_est.output_bytes);
  mg->space_gc_batches_.fetch_add(1);
  versions_->space_gc_priority_.store(false);
  std::fprintf(stderr,"[SpaceGC] event=scheduled pressure=%u used_bytes=%llu tables=%zu levels=%zu copy_bytes=%llu output_reserve_bytes=%llu reclaimable_bytes=%llu net_bytes=%llu garbage_ratio=%.6f\n",
      pressure,(unsigned long long)used,task->files.size(),task->levels.size(),
      (unsigned long long)best_est.copy_bytes,(unsigned long long)best_est.output_bytes,
      (unsigned long long)best_est.reclaimable_bytes,(unsigned long long)best_est.net_bytes,best_est.garbage_ratio);
  lock.unlock();space_gc_planner_queued_.store(false);
  FlexCompStats::Get().Trigger(RDMA_Manager::node_id,task->levels.front(),task->files.size(),true);
  env_->Schedule(&DBImpl::BGSpaceGcRun,task);
}

void DBImpl::BGSpaceGcRun(void* arg) {
  std::unique_ptr<SpaceGcTask> task(static_cast<SpaceGcTask*>(arg));
  DBImpl* db=task->db;auto mg=db->env_->rdma_mg;
  const uint64_t begin=db->env_->NowMicros();
  Status status;
  for(const auto& meta:task->files) {
    Cache::Handle* handle=nullptr;
    Table* table=db->table_cache_->GetTableAndHandle(meta,&handle);
    if(!table) {status=Status::Corruption("Space GC input table unavailable");break;}
    status=db->DataAlignment(table,meta->shard_target_node_id);
    db->table_cache_->ReleaseHandle(handle);
    if(!status.ok())break;
  }
  {
    std::lock_guard<std::mutex> lock(db->superversion_memlist_mtx);
    for(const auto& meta:task->files)meta->UnderCompaction=false;
    for(auto level:task->levels)db->versions_->level_is_locked_[level].store(false);
  }
  // Drop the batch's own pins before accounting or selecting the next batch.
  task->files.clear();
  mg->space_gc_reserved_bytes_.store(0);mg->space_gc_inflight_.store(false);
  if(!status.ok()) {mg->space_gc_failures_.fetch_add(1);db->RecordBackgroundError(status);}
  const uint64_t after=mg->MemoryPressureBytes();
  std::fprintf(stderr,"[SpaceGC] event=finished ok=%u elapsed_us=%llu used_before=%llu used_after=%llu\n",
      status.ok(),(unsigned long long)(db->env_->NowMicros()-begin),
      (unsigned long long)task->used_before,(unsigned long long)after);
  db->write_stall_cv.notify_all();db->next_space_gc_plan_us_.store(0);db->MaybeScheduleFlushOrCompaction();
}

void DBImpl::MaybeScheduleFlushOrCompaction() {
  // Diagnostic logging only: retain the original gate order and predicates.
  const auto alignment_skip = [this](int level, const char* reason, double score) {
    if (FlexCompStats::LoggingEnabled()) {
    std::fprintf(stderr, "[FlexCompAlignmentCheck] node_id=%u db=%p event=level_skip level=%d reason=%s compaction_score=%.9f total_jumps=not_evaluated jump_threshold=%llu tiering_max_level=%d\n",
        static_cast<unsigned>(RDMA_Manager::node_id), static_cast<void*>(this),
        level, reason, score,
        static_cast<unsigned long long>(options_.jump_count_threshold), options_.tiering_max_level);
    }
  };
  // undefine_mutex.AssertHeld();
  // In my implementation the Maybeschedule Compaction will only be triggered once
  // by the thread which CAS the memtable successfully.
  if (shutting_down_.load(std::memory_order_acquire)) {
    // DB is being deleted; no more background compactions
    alignment_skip(-1, "shutting_down", -1.0);
    return;
  } else if (!bg_error_.ok()) {
    // Already got an error; no more changes
    alignment_skip(-1, "background_error", -1.0);
    return;
  }
  
  MaybeScheduleSpaceGc();
  DEBUG("May be schedule a background task! \n");
  
  // ---------------------------------------------------------
  // 1. 优先处理 Flush 任务 (绝对最高优先级)
  // ---------------------------------------------------------
  if (imm_.IsFlushPending()) {
    void* function_args = nullptr;
    BGThreadMetadata* thread_pool_args = new BGThreadMetadata{.db = this, .func_args = function_args};
    ThreadPoolType type = ThreadPoolType::FlushThreadPool;
    
    if (env_->Queue_Length_Quiry(type) > 256) {
      //If there has already be enough compaction scheduled, then drop this one
      alignment_skip(-1, "flush_queue_limit", -1.0);
      return;
    }
    env_->Schedule(BGWork_Flush, static_cast<void*>(thread_pool_args), type);
    DEBUG("Schedule a flushing !\n");
  }

  // ---------------------------------------------------------
  // 2. 🌟 优先处理 IndexMerge / 传统 Compaction 任务 (第二优先级)
  // ---------------------------------------------------------
  if (versions_->NeedsCompaction()) {
    void* function_args = nullptr;
    BGThreadMetadata* thread_pool_args1 = new BGThreadMetadata{.db = this, .func_args = function_args};
    BGThreadMetadata* thread_pool_args2 = new BGThreadMetadata{.db = this, .func_args = function_args};
    
    env_->Schedule(BGWork_Compaction, static_cast<void*>(thread_pool_args1), ThreadPoolType::CompactionThreadPool);
    env_->Schedule(BGWork_Compaction, static_cast<void*>(thread_pool_args2), ThreadPoolType::CompactionThreadPool);

    DEBUG("Schedule a Compaction !\n");
  }

  // ---------------------------------------------------------
  // Space GC is selected by the serialized background planner. It considers
  // every level and reserves copy space before claiming input tables.
}

void DBImpl::BGWork_Flush(void* thread_arg) {
  BGThreadMetadata* p = static_cast<BGThreadMetadata*>(thread_arg);
  ((DBImpl*)p->db)->BackgroundFlush(p->func_args);
  delete static_cast<BGThreadMetadata*>(thread_arg);
}
void DBImpl::BGWork_Compaction(void* thread_arg) {
  BGThreadMetadata* p = static_cast<BGThreadMetadata*>(thread_arg);
  ((DBImpl*)p->db)->BackgroundCompaction(p->func_args);
  delete static_cast<BGThreadMetadata*>(thread_arg);
}
void DBImpl::BackgroundCall() {
  //Tothink: why there is a Lock, which data structure is this mutex protecting
//  undefine_mutex.Lock();
//  assert(background_compaction_scheduled_);
  if (shutting_down_.load(std::memory_order_acquire)) {
    // No more background work when shutting down.
  } else if (!bg_error_.ok()) {
    // No more background work after a background error.
  } else {
    void* dummay_p = nullptr;
    BackgroundCompaction(dummay_p);
  }

  background_compaction_scheduled_ = false;

  // Previous compaction may have produced too many files in a level,
  // so reschedule another compaction if needed.
  MaybeScheduleFlushOrCompaction();
//  undefine_mutex.Unlock();
}
void DBImpl::BackgroundFlush(void* p) {
  //Tothink: why there is a Lock, which data structure is this mutex protecting
//  undefine_mutex.Lock();
//  assert(background_compaction_scheduled_);
  if (shutting_down_.load(std::memory_order_acquire)) {
    // No more background work when shutting down.
  } else if (!bg_error_.ok()) {
    // No more background work after a background error.
  } else if (imm_.IsFlushPending()) {

    CompactMemTable();

    DEBUG_arg("First level's file number is %d", versions_->NumLevelFiles(0));
    DEBUG("Memtable flushed\n");
  }

//  background_compaction_scheduled_ = false;

  // Previous compaction may have produced too many files in a level,
  // so reschedule another compaction if needed.
  MaybeScheduleFlushOrCompaction();
//  undefine_mutex.Unlock();
}
#ifndef NEARDATACOMPACTION   
void DBImpl::BackgroundCompaction(void* p) {
  //  write_stall_mutex_.AssertNotHeld();
  static_assert(false, "Should not be here");
  if (shutting_down_.load(std::memory_order_acquire)) {
    // No more background work when shutting down.
  } else if (!bg_error_.ok()) {
    // No more background work after a background error.
  } else if (versions_->NeedsCompaction()) {
    Compaction* c;
    bool is_manual = (manual_compaction_ != nullptr);
    InternalKey manual_end;
    if (is_manual) {
      ManualCompaction* m = manual_compaction_;
      c = versions_->CompactRange(m->level, m->begin, m->end);
      m->done = (c == nullptr);
      if (c != nullptr) {
        manual_end = c->input(0, c->num_input_files(0) - 1)->largest;
      }
      Log(options_.info_log,
          "Manual compaction at level-%d from %s .. %s; will stop at %s\n",
          m->level, (m->begin ? m->begin->DebugString().c_str() : "(begin)"),
          (m->end ? m->end->DebugString().c_str() : "(end)"),
          (m->done ? "(end)" : manual_end.DebugString().c_str()));
    } else {
      c = versions_->PickCompaction();
      //if there is no task to pick up, just return.
      if (c== nullptr){
        DEBUG("compaction task executed but not found doable task.\n");
        delete c;
        return;
      }

    }
    //    write_stall_mutex_.AssertNotHeld();
    Status status;
    if (c == nullptr) {
      // Nothing to do
    } else if (!is_manual && c->IsTrivialMove()) {
      // Move file to next level
      assert(c->num_input_files(0) == 1);
      std::shared_ptr<RemoteMemTableMetaData> f = c->input(0, 0);
      c->edit()->RemoveFile(c->level(), f->number, f->creator_node_id);
      c->edit()->AddFile(c->level() + 1, f);
      {
        std::unique_lock<std::mutex> l(superversion_memlist_mtx);
        f->level = c->level() + 1;
        c->ReleaseInputs();
        status = versions_->LogAndApply(c->edit());
        InstallSuperVersion();
      }

      if (!status.ok()) {
        RecordBackgroundError(status);
      }
      VersionSet::LevelSummaryStorage tmp;
      Log(options_.info_log, "Moved #%lld to level-%d %lld bytes %s: %s\n",
          static_cast<unsigned long long>(f->number), c->level() + 1,
          static_cast<unsigned long long>(f->file_size),
          status.ToString().c_str(), versions_->LevelSummary(&tmp));
      DEBUG("Trival compaction\n");
    } else {
//      if(CheckwhetherPushdownorNOt){
//        NearDataCompaction()
//      }else{
//
//      }
      CompactionState* compact = new CompactionState(c);

//      auto start = std::chrono::high_resolution_clock::now();
      //      write_stall_mutex_.AssertNotHeld();
      // Only when there is enough input level files and output level files will the subcompaction triggered

      if (options_.usesubcompaction && c->num_input_files(0)>=4 && c->num_input_files(1)>1){
        status = DoCompactionWorkWithSubcompaction(compact);
        // status = DoIndexMergeWithSubcompaction(compact);
      }else{
        // status = DoIndexMerge(compact);
        status = DoCompactionWork(compact);
      }

//      auto stop = std::chrono::high_resolution_clock::now();
//      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(stop - start);
//      printf("Table compaction time elapse (%ld) us, compaction level is %d, first level file number %d, the second level file number %d \n",
//             duration.count(), compact->compaction->level(), compact->compaction->num_input_files(0),compact->compaction->num_input_files(1) );
      DEBUG("Non-trivalcompaction!\n");
      std::cout << "compaction task table number in the first level"<<compact->compaction->inputs_[0].size() << std::endl;
      if (!status.ok()) {
        RecordBackgroundError(status);
      }
      CleanupCompaction(compact);
      //    RemoveObsoleteFiles();
    }
    delete c;

    if (status.ok()) {
      // Done
    } else if (shutting_down_.load(std::memory_order_acquire)) {
      // Ignore compaction errors found during shutting down
    } else {
      Log(options_.info_log, "Compaction error: %s", status.ToString().c_str());
    }

    if (is_manual) {
      ManualCompaction* m = manual_compaction_;
      if (!status.ok()) {
        m->done = true;
      }
      if (!m->done) {
        // We only compacted part of the requested range.  Update *m
        // to the range that is left to be compacted.
        m->tmp_storage = manual_end;
        m->begin = &m->tmp_storage;
      }
      manual_compaction_ = nullptr;
    }
  }
  MaybeScheduleFlushOrCompaction();

}
#endif   

//void DBImpl::ActivateRemoteCPURefresh(){
//  /**
//  Keep updating a DB public variable 'server_cpu_utilization' by receive
//  the RDMA_Write from compute nodes, 100ms once
//  **/
//
//  //TODO(Chuqing): distinguish different compute nodes for multi-nodes case
//  //TODO(Chuqing): where to initialize, seem that never be called
//
//  std::fprintf(stdout, "Call activate remote cpu refresh, now is %.4Lf\n", server_cpu_percent);
//  std::thread keep_refresh_remote_cpu_utilizaton([&](){
//    std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
//    // register the memory block from the remote memory
//    RDMA_Request* send_pointer;
//    ibv_mr send_mr = {};
//    ibv_mr receive_mr = {};
//    rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
//    rdma_mg->Allocate_Local_RDMA_Slot(receive_mr, Message);
//
//    send_pointer = (RDMA_Request*)send_mr.addr;
//    send_pointer->command = create_cpu_refresher;
//    send_pointer->buffer = receive_mr.addr;
//    send_pointer->rkey = receive_mr.rkey;
//
//    RDMA_Reply* receive_pointer;
//    receive_pointer = (RDMA_Reply*)receive_mr.addr;
//    *receive_pointer = {};
//
//    rdma_mg->post_send<RDMA_Request>(&send_mr, shard_target_node_id, std::string("main"));
//    ibv_wc wc[2] = {};
//    if (rdma_mg->poll_completion(wc, 1, std::string("main"), true,
//                                 shard_target_node_id)){
//      fprintf(stderr, "failed to poll send for remote memory register\n");
//      return ;
//    }
//    // wait until remote (mn) write the cpu utilization to the buffer
//    rdma_mg->poll_reply_buffer(receive_pointer);
//
//    std::ofstream outfile;
//    outfile.open("cn_refresh.txt", std::ios::out);
//
//    while(1){
//      if(receive_pointer->content.cpu_info.cpu_util > 0.0)
//        this->server_cpu_percent = receive_pointer->content.cpu_info.cpu_util;
//      // std::fprintf(stdout, "in refresher: %.4lf\n", server_cpu_percent);
//      outfile << "in refresher:" << server_cpu_percent << std::endl;
//      std::this_thread::sleep_for(std::chrono::milliseconds(CPU_UTILIZATION_CACULATE_INTERVAL));
//    }
//
//    outfile.close();
//  });
//  keep_refresh_remote_cpu_utilizaton.detach();
//  //a random wait, just a try
//  std::this_thread::sleep_for(std::chrono::milliseconds(5));
//  return;
//}

long double DBImpl::RequestRemoteUtilization(){
  long double mn_percent = 0;

  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  // register the memory block from the remote memory
  RDMA_Request* send_pointer;
  ibv_mr send_mr = {};
  ibv_mr receive_mr = {};
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
  rdma_mg->Allocate_Local_RDMA_Slot(receive_mr, Message);
  
  send_pointer = (RDMA_Request*)send_mr.addr;
  send_pointer->command = request_cpu_utilization;
  send_pointer->buffer = receive_mr.addr;
  send_pointer->rkey = receive_mr.rkey;
  
  RDMA_Reply* receive_pointer;
  receive_pointer = (RDMA_Reply*)receive_mr.addr;
  *receive_pointer = {};

  // send rdma message
  ibv_wc wc[2] = {};
  if (rdma_mg->post_send_and_poll<RDMA_Request>(
          &send_mr, shard_target_node_id, std::string("main"), wc, 1)) {
    fprintf(stderr, "failed to poll send for remote memory register\n");
    return -2.0;
  }
  // wait until remote (mn) write the cpu utilization to the buffer
  rdma_mg->poll_reply_buffer(receive_pointer);
  mn_percent = receive_pointer->content.cpu_info.cpu_util;

  return mn_percent;
}

bool DBImpl::CheckWhetherPushDownorNot(Compaction* compact) {
#if NEARDATACOMPACTION==2
  // Decide whether pushdown, now we get the mn_perecnt by heartbeat
  //TODO(chuqing): also decide by number of cores?
  
  // std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  // long double cn_percent = rdma_mg->rpter.getCurrentValue();

  // long double mn_percent = RequestRemoteUtilization();
//  long double mn_percent = this->server_cpu_percent;
  retry:
  auto rdma_mg = env_->rdma_mg;
//  double mn_percent = rdma_mg->server_cpu_percent.at(shard_target_node_id)->load();
  //TODO(chuqing): need to fix the heartbeat implementation

  // std::fprintf(stdout, "Remote CPU utilization: %Lf \n", mn_percent);
  double task_parallelism = compact->num_input_files(1);


  // core number * CPU utilization percentage which represented the available cores estimated.
  double LocalCPU_utilization = rdma_mg->local_cpu_percent.load();

  double  RemoteCPU_utilization= rdma_mg->server_cpu_percent.at(shard_target_node_id)->load();
  // represent dynamically available core number.

  // sometimes LocalCPU_utilization will be larger than 100. If so, making dynamic_compute_available_core as 0;
  double dynamic_compute_available_core = (LocalCPU_utilization > 100.0 ? 0:(100.0 - LocalCPU_utilization)) *
                                            rdma_mg->local_compute_core_number/100.0;
  double dynamic_remote_available_core = rdma_mg->remote_core_number_map.at(shard_target_node_id) *
                                                 (RemoteCPU_utilization > 100.0 ? 0 : (100.0-RemoteCPU_utilization))/100.0;
  //  printf("task parallelism is %f, dynamic_compute_available_core is %f, dynamic_remote_available_core is %f\n",
//         task_parallelism, dynamic_compute_available_core,dynamic_remote_available_core);
  //TODO(chuqing): may need to be improved
  if (compact->level() == 0){
    double static_compute_achievable_parallelism = (rdma_mg->local_compute_core_number >  task_parallelism? task_parallelism: rdma_mg->local_compute_core_number);
    double static_memory_achievable_parallelism = (rdma_mg->remote_core_number_map.at(shard_target_node_id) >  task_parallelism? task_parallelism: rdma_mg->remote_core_number_map.at(shard_target_node_id));
    //TODO (ruihong): Always pushing down level 0 compaction may not be a good choice. T
    // The strategy should be depends on the relationship between remote CPU number
    // and the maximum subcompaction the level 0 compaction can provide.
    // E.g. If a level 0 compaction can be divided into 10 subcompaction conducting by 10 cores, but
    // the remote server only contains 1 core. Then doing the level 0 compaction in compute
    // node is better, because there could be more parallelism be explored.
    double final_estimated_time_compute = 0.0;
    double final_estimated_time_memory = 0.0;
#ifdef CHECK_COMPACTION_TIME
//    compact->small_compaction = true;
    compact->Local_CPU_util_At_Moment = LocalCPU_utilization;
    compact->Remote_CPU_util_At_Moment = RemoteCPU_utilization;
    compact->dynamic_remote_available_core = dynamic_remote_available_core;
    compact->dynamic_local_available_core = dynamic_compute_available_core;
#endif
    // calculate the estimated execution time by static core number if it last long, use static score, if last not longer than 10 file compaction, then use dynamic score.
//    if ((compact->num_input_files(0) + compact->num_input_files(1))/(static_memory_achievable_parallelism > compact->num_input_files(1) ? compact->num_input_files(1): static_memory_achievable_parallelism) <= 4){
      if ((compact->num_input_files(0) + compact->num_input_files(1))<30){
//    if ((compact->num_input_files(0) + compact->num_input_files(1))/((static_memory_achievable_parallelism + static_compute_achievable_parallelism)/2.0 > compact->num_input_files(1) ? compact->num_input_files(1): (static_memory_achievable_parallelism + static_compute_achievable_parallelism)/2.0) <= 2){
#ifdef CHECK_COMPACTION_TIME
      compact->small_compaction = true;
//      compact->Local_CPU_util_At_Moment = LocalCPU_utilization;
//      compact->Remote_CPU_util_At_Moment = RemoteCPU_utilization;
//      compact->dynamic_remote_available_core = dynamic_remote_available_core;
//      compact->dynamic_local_available_core = dynamic_compute_available_core;
#endif
//      static_compute_achievable_parallelism + static_memory_achievable_parallelism
      // execution time is longer than a normal compaction task then use dynamic score
      // Strategy 1: predict the level 0 execution time by dynamical info.
      // supposing the table compaction task volume is A, then the run time for local compaciton T = A/min(available cores, maximum parallelism)
      // supposing the table compaction task volume is A, then the run time for remote compaciton T = A* (accelerate factor)/min(available cores, maximum parallelism)
      // BY experiment the accelerate factor is about 1/2
      final_estimated_time_compute = 1.0/(dynamic_compute_available_core >  task_parallelism? task_parallelism: dynamic_compute_available_core);
      final_estimated_time_memory = 1.0*8.0/(17.0*(dynamic_remote_available_core >  task_parallelism? task_parallelism: dynamic_remote_available_core));
      // the accelerate factor here should be smaller than that in the "else". If a compaciton is fast then, the remote memory should
    }else{
      // Strategy 2: predict the level 0 execution time by STATIC info.
      // supposing the table compaction task volume is A, then the run time for local compaciton T = A/min(static core number, maximum parallelism)
      // supposing the table compaction task volume is A, then the run time for remote compaciton T = A* (accelerate factor)/min(static core number, maximum parallelism)
      // The other level compaction should make room for the level 0 compactions.

      // We may still use the dynamic available core number here because, the frontend reader and writer can eat up the CPU resources,
      // static core numbers is too optimistic.
      final_estimated_time_compute = 1.0/ static_compute_achievable_parallelism;
//      final_estimated_time_compute = 1.0/(dynamic_compute_available_core >  task_parallelism? task_parallelism: dynamic_compute_available_core);
      final_estimated_time_memory = 1.0*8.0/(17.0* static_memory_achievable_parallelism);

    }

    // strategy 2: could be problematic if two compute node share the same memory node, so dynamically decide the side by available computing resource is better.

    if (final_estimated_time_compute < final_estimated_time_memory){
      printf("estimate compute time %f, estimate memory time %f, the file size estimation is %f, "
          "local cpu utilization is %f,remtoe cpu utilization is %f\n",
             final_estimated_time_compute, final_estimated_time_memory,
             (compact->num_input_files(0) + compact->num_input_files(0))/
                 (static_compute_achievable_parallelism + static_memory_achievable_parallelism),
             LocalCPU_utilization, RemoteCPU_utilization);
      rdma_mg->local_compaction_issued.store(true);
      return false;
    }else{
      return true;
    }
  } else {
    //TODO(ruihong): One possible problem for current implementation is the lagging for Remote CPU utilization heartbeat.
    // The heart beat should be frequent enough. Otherwise the compute node may push down more compaction than expected,
    // making the compute node idle
    // E.g. Since the remote compaction can be cached in the task queue of the thread pool, all the bg thread in compute node
    // may push down the compactions in the remote memory.
    //  There will be no available thread in the thread pull for the compaction on the compute node.
    // Three solutions: 1) update the Remote CPU utilization very frequently. 2)creating much more bg thread in the compute node.(bad choice ignore this) 3) set a limitation in the code
    // to limit the in processing pushdown compaction (may have problem to decide what should be the ).

    // TODO(ruihong): if the CN is under high utilization. We may sleep here to make
    //  the compaction tasks smaller than core number, so that there would be less context switch overhead.

    //TODO(ruihong): if there is a lower mn utilization, then pushdown,
    // else if there is a higher mn utilization, then do the compaction in the compute node

    //TODO: if there is a level 0 compaction running at the remote side, try to make room, similar for the compute node side.
    if (dynamic_remote_available_core > 0.2){
      //A smaller threshold is good for 6 remote cores, but bad for 1 remote core.
//      && !rdma_mg->remote_compaction_issued.at(shard_target_node_id)->load()
      // supposing the remote computing power is enough.
//      if (dynamic_remote_available_core < 1.5){
//        rdma_mg->remote_compaction_issued.at(shard_target_node_id)->store(true);
//      }
      if (dynamic_remote_available_core > 1){
        return true;
      }
      if ((std::rand()%10)/10.0 < ((dynamic_remote_available_core-0.2)/0.8)){
        return true;
      }else{
        return false;
      }
//      return true;
    }else if (dynamic_compute_available_core > 0.5 && !rdma_mg->local_compaction_issued.load() ){
      // supposing the local computing power is enough.
      printf("dynamic remote available core is %f, dynamic local available core is %f\n",dynamic_remote_available_core, dynamic_compute_available_core);
//      if (dynamic_compute_available_core > 1){
//        rdma_mg->local_compaction_issued.store(true);
//
//        return false;
//      }
//      //Issue the near data compaciton with probability
//      if ((std::rand()%10)/10.0 < (1.0-dynamic_compute_available_core)/0.8){
//        rdma_mg->local_compaction_issued.store(true);
//
//        return false;
//      }else{
//        usleep(compact->level()*500);
//        goto retry;
//      }
        rdma_mg->local_compaction_issued.store(true);
      return false;
    }else{
      //if local computing power is not enough sleep for a while to avoid context switching overhead.
      // TODO: THis could be more fine-grained.
//      while(rdma_mg->local_cpu_percent.load()*)
//      printf("remote computing power is smaller than 0.05, and compute node CPU utilization is less than 1 core");
      usleep(compact->level()*500);
      goto retry;
      //      return false;
    }
//    return (mn_percent <= 80.0);
  }

#elif NEARDATACOMPACTION == 0
  return false;
#else
  return true;
#endif

}
bool DBImpl::CheckByteaddressableOrNot(Compaction* compact) {
#if TABLE_STRATEGY==0
  return false;
#elif TABLE_STRATEGY==1
  return true;
#else
  if (print_counter.fetch_add(1) == 5){
//    printf("Cache utilization is %f\n", table_cache_->CheckUtilizaitonOfCache());
    print_counter.store(0);
  }
  size_t A_space = table_cache_->CheckAvailableSpace();
  // There are kNumShards*INDEX_BLOCK_BIG hardware unavailable in the capacity.
  //How to deal with the overflow problem
//  size_t real_A_space = A_space >kNumShards*INDEX_BLOCK_BIG ? A_space - kNumShards*INDEX_BLOCK_BIG:0;
  size_t real_A_space = A_space;
  double level_factor = (static_cast<double>(config::kNumLevels)- static_cast<double>(compact->level()))/(static_cast<double>(config::kNumLevels));

  double real_A_after_Factor = static_cast<double>(real_A_space)*level_factor;
  if (static_cast<double>(real_A_after_Factor) <= 0){
    return false;
  }
  if (static_cast<double>(real_A_after_Factor) > TABLE_TYPE_ADJUST_THRESHOLD){
    return true;
  }

  //smoothie the converting , otherwise the converting becomes suddenly and intensively
  if ((std::rand()%10)/10.0 <= (TABLE_TYPE_ADJUST_THRESHOLD - real_A_after_Factor)/TABLE_TYPE_ADJUST_THRESHOLD){
    //          printf("Judge as block based Real A space is %zu, level factor is %f\n", real_A_space, level_factor);
    return false;
  }else{
    return true;
  }

  assert(false);
  return true;
//  if (real_A_after_Factor <= TABLE_TYPE_ADJUST_THRESHOLD){
//    //smoothie the converting , otherwise the converting becomes suddenly and intensively
//    if ((std::rand()%10)/10.0 <= (TABLE_TYPE_ADJUST_THRESHOLD - real_A_after_Factor)/TABLE_TYPE_ADJUST_THRESHOLD){
////          printf("Judge as block based Real A space is %zu, level factor is %f\n", real_A_space, level_factor);
//      return false;
//    }else{
//      return true;
//    }
//    // return false;
//  }else{
//    if ((std::rand()%10)/10.0 <= (real_A_after_Factor - TABLE_TYPE_ADJUST_THRESHOLD)/TABLE_TYPE_ADJUST_THRESHOLD){
////                printf("Judge as byte_addressble Real A space is %zu, level factor is %f\n", real_A_space, level_factor);
//      return true;
//    }else{
//      return false;
//    }
//    // return true;
//  }
//  return true;
//  if ( real_A_space> 512ull*1024ull*1024ull){
//    return true;
//  }else if (static_cast<double>(real_A_space)*level_factor <= TABLE_TYPE_ADJUST_THRESHOLD){
//    printf("Judge as block based Real A space is %zu, level factor is %f\n", real_A_space, level_factor);
//    //The score funciton is explain as below:
//    // if the available space is smaller than 0.5 GB then the coordinator
////    rand()/10 <
//    return false;
//  }else{
//    printf("Judge as byte-addressable Real A space is %zu, level factor is %f\n", real_A_space, level_factor);
//
//    return true;
//  }


//  if(util + static_cast<double>(compact->level())/config::kNumLevels*0.1 <0.95){
//
//  }else if (util + static_cast<double>(compact->level())/config::kNumLevels*0.1 <0.96)
//  if (byte_addressable_boundary == -1)[[unlikely]]{
//    byte_addressable_boundary = versions_->top_level;
//  }
//  if (compact->level() >= byte_addressable_boundary-1){
//    return true;
//  }
//  if (util >0.95){
//
//  }

#endif

}

#ifdef NEARDATACOMPACTION
void DBImpl::BackgroundCompaction(void* p) {
//  if (slow_down_compaction.load()){
//    usleep(50);
//  }
//  write_stall_mutex_.AssertNotHeld();
//  assert(false);
  if (shutting_down_.load(std::memory_order_acquire)) {
    // No more background work when shutting down.
  } else if (!bg_error_.ok()) {
    // No more background work after a background error.
  } else if (versions_->NeedsCompaction()) {
    Compaction* c;
    bool is_manual = (manual_compaction_ != nullptr);
    InternalKey manual_end;
    if (is_manual) {
      ManualCompaction* m = manual_compaction_;
      c = versions_->CompactRange(m->level, m->begin, m->end);
      m->done = (c == nullptr);
      if (c != nullptr) {
        manual_end = c->input(0, c->num_input_files(0) - 1)->largest;
      }
      Log(options_.info_log,
          "Manual compaction at level-%d from %s .. %s; will stop at %s\n",
          m->level, (m->begin ? m->begin->DebugString().c_str() : "(begin)"),
          (m->end ? m->end->DebugString().c_str() : "(end)"),
          (m->done ? "(end)" : manual_end.DebugString().c_str()));
    } else {
      c = versions_->PickCompaction(&superversion_memlist_mtx);
      //if there is no task to pick up, just return.
      if (c== nullptr){
        DEBUG("compaction task executed but not found doable task.\n");
        delete c;
        return;
      }

    }
//    write_stall_mutex_.AssertNotHeld();

    Status status;
    if (c == nullptr) {
      // Nothing to do
    } else {
      bool need_push_down = CheckWhetherPushDownorNot(c);
      if(CheckByteaddressableOrNot(c)){
//        printf("SHould create as a byte-addressable SSTable\n");
        c->table_type = byte_addressable;
      }else{
//        printf("SHould create as a block based SSTable\n");
        c->table_type = block_based;
      }

//      versions_->table_cache_.
      if (!is_manual && c->IsTrivialMove()) {
        // Move file to next level
        assert(c->num_input_files(0) == 1);
        std::shared_ptr<RemoteMemTableMetaData> f = c->input(0, 0);
        c->edit()->RemoveFile(c->level(), f->number, f->creator_node_id);
        c->edit()->AddFile(c->level() + 1, f);
        {
          std::unique_lock<std::mutex> l_sv(superversion_memlist_mtx);
//          std::unique_lock<std::mutex> l_vs(versionset_mtx, std::defer_lock);
          f->level = c->level() + 1;
          status = versions_->LogAndApply(c->edit());
          //trival move need to clear the UnderCompaction flag
          f->UnderCompaction = false;
          c->ReleaseInputs();
#ifdef WITHPERSISTENCE
          //different from normal compaction
          // TODO: SSTable persistency for compaction on compute side is not available yet.
          Edit_sync_to_remote(c->edit(), shard_target_node_id);
#endif  
//#ifndef WITHPERSISTENCE
//          l_vs.unlock();
//#endif

          InstallSuperVersion();
        }

        if (!status.ok()) {
          RecordBackgroundError(status);
        }
//        VersionSet::LevelSummaryStorage tmp;
//        Log(options_.info_log, "Moved #%lld to level-%d %lld bytes %s: %s\n",
//            static_cast<unsigned long long>(f->number), c->level() + 1,
//            static_cast<unsigned long long>(f->file_size),
//            status.ToString().c_str(), versions_->LevelSummary(&tmp));
       DEBUG_arg("Trival compaction< level 0 file number is %d\n", c->num_input_files(0));
//      } else if (options_.near_data_compaction && need_push_down) {
      } else if (need_push_down) {
       // try to let the CPU print the average CPU utilizaiton when compaciotn is triggered.
//       if (!compaction_start){
//          env_->rdma_mg->Print_Remote_CPU_RPC(0);
//          compaction_start = true;
//       }
//        const uint64_t compaction_start_micros = env_->NowMicros();
//        auto start = std::chrono::high_resolution_clock::now();

        // The neardata compaction branch
        // std::cout<< "NearDataCompaction:Error! " << std::endl;
        // NearDataCompaction(c);
        CompactionState* compact = new CompactionState(c);
        // 🌟 1. 计算参与本次 Compaction 的总文件数
        int total_input_files = c->num_input_files(0) + c->num_input_files(1);
        // printf("🔨 [EXECUTER] Received task for Level %d. Ready to work!\n", c->level());
        // 🌟 2. Tiering + Leveling 通用判断逻辑
        // 只要开启了多线程选项，并且真的有合并工作要做 (至少 2 个文件)，直接火力全开！
        if (options_.usesubcompaction && total_input_files >= 2) {
          status = DoIndexMergeWithSubcompaction(compact);
        } else {
          status = DoIndexMerge(compact);
        }

        // 🌟 修复 1：近数据合并分支忘了调用 Cleanup
        if (!status.ok()) {
          RecordBackgroundError(status);
        }
        CleanupCompaction(compact); 
        // 🌟 修复 1 结束

//        auto stop = std::chrono::high_resolution_clock::now();
//        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(stop - start);
//        const uint64_t compaction_end_micros = env_->NowMicros();
//        PrintTimedEvent("Compaction-NDP", compaction_start_micros,
//                        compaction_end_micros);
#ifdef CHECK_COMPACTION_TIME
        // if (c->level() == 0){

//        if (c->small_compaction){
//          uint64_t total_size = 0;
//          uint64_t total_size_in_MB = 0;
//          total_size = c->Total_data_size();
//          total_size_in_MB = total_size/1024/1024;
//          printf("[Local Memory]level %d compaction first level file number %d, "
//              "second level file number %d time elapse %ld, CPU_util_snap %f, available core snap %f"
//              "Total data size in MB is !%lu\n",
//                 c->level(), c->num_input_files(0), c->num_input_files(1), duration.count(),
//              c->Remote_CPU_util_At_Moment, c->dynamic_remote_available_core, total_size_in_MB);
        // }
#endif

//        }
//        MaybeScheduleFlushOrCompaction();
//        return;
      } else {
//        const int compaction_level = c->level();
//        const int first_level_inputs = c->num_input_files(0);
//        const int second_level_inputs = c->num_input_files(1);
//        const uint64_t compaction_start_micros = env_->NowMicros();
//        auto start = std::chrono::high_resolution_clock::now();

        // Normal compaction branch
        CompactionState* compact = new CompactionState(c);
        // 🌟 1. 计算参与本次 Compaction 的总文件数
        int total_input_files = c->num_input_files(0) + c->num_input_files(1);

        // 🌟 2. Tiering + Leveling 通用判断逻辑
        // 只要开启了多线程选项，并且真的有合并工作要做 (至少 2 个文件)，直接火力全开！
        if (options_.usesubcompaction && total_input_files >= 2) {
//        if (options_.usesubcompaction && c->num_input_files(1)>1){

          // status = DoCompactionWorkWithSubcompaction(compact);
          status = DoIndexMergeWithSubcompaction(compact);
        } else {
          // status = DoCompactionWork(compact);
          status = DoIndexMerge(compact);
        }

        // printf("Table compaction time elapse (%ld) us, compaction level is %d, first level file number %d, the second level file number %d \n",
        //        duration.count(), compact->compaction->level(), compact->compaction->num_input_files(0),compact->compaction->num_input_files(1) );
        DEBUG("Non-trivalcompaction!\n");
        // std::cout << "compaction task table number in the first level"<<compact->compaction->inputs_[0].size() << std::endl;
        if (!status.ok()) {
          RecordBackgroundError(status);
        }
        CleanupCompaction(compact);
        RemoveObsoleteFiles();
//        const uint64_t compaction_end_micros = env_->NowMicros();
//        PrintCompactionTimedEvent("Compaction", compaction_start_micros,
//                                  compaction_end_micros, compaction_level,
//                                  first_level_inputs, second_level_inputs);
//        auto stop = std::chrono::high_resolution_clock::now();
//        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(stop - start);
//        if (c->level() == 0) {
#ifdef CHECK_COMPACTION_TIME

        if (c->small_compaction) {
//          uint64_t total_size = 0;
//          uint64_t total_size_in_MB = 0;
//          total_size = c->Total_data_size();
//          total_size_in_MB = total_size/1024/1024;
//          printf(
//              "[Compute] level %d compaction first level file number %d, "
//              "second level file number %d time elapse %ld, CPU_util_snap %f, "
//              "available core snap %f, Total data size in MB is %lu\n",
//              c->level(), c->num_input_files(0), c->num_input_files(1),
//              duration.count(), c->Local_CPU_util_At_Moment, c->dynamic_local_available_core, total_size_in_MB);
        }
#endif
//        if (c->num_input_files(0) == 1 && c->num_input_files(1) == 1) {
//          printf(
//              "[Compute] level 0 compaction first level file size %lu, second level file size %lu time elapse %ld\n",
//              c->input(0,0)->file_size, c->input(1,0)->file_size, duration.count());
//        }
      }

    }
    // 1. 释放该层的全局锁
    // printf("🔨 [EXECUTER] Received task for Level %d. Finished!\n", c->level());
    versions_->level_is_locked_[c->level()].store(false, std::memory_order_release); // 2. 释放该层的局部锁
    delete c;

    if (status.ok()) {
      // Done
    } else if (shutting_down_.load(std::memory_order_acquire)) {
      // Ignore compaction errors found during shutting down
    } else {
      Log(options_.info_log, "Compaction error: %s", status.ToString().c_str());
    }

    if (is_manual) {
      ManualCompaction* m = manual_compaction_;
      if (!status.ok()) {
        m->done = true;
      }
      if (!m->done) {
        // We only compacted part of the requested range.  Update *m
        // to the range that is left to be compacted.
        m->tmp_storage = manual_end;
        m->begin = &m->tmp_storage;
      }
      manual_compaction_ = nullptr;
    }
  }

  MaybeScheduleFlushOrCompaction();

}
#endif
void DBImpl::CleanupCompaction(CompactionState* compact) {
//  undefine_mutex.AssertHeld();
  if (compact->builder != nullptr) {
    // May happen if we get a shutdown call in the middle of compaction
    compact->builder->Abandon();
    delete compact->builder;
  } else {
//    assert(compact->outfile == nullptr);
  }
//  delete compact->outfile;
  for (size_t i = 0; i < compact->outputs.size(); i++) {
    const CompactionOutput& out = compact->outputs[i];
//    pending_outputs_.erase(out.number);
  }
  delete compact;
}
Status DBImpl::OpenCompactionOutputFile(SubcompactionState* compact) {
  assert(compact != nullptr);
  assert(compact->builder == nullptr);
  uint64_t file_number;
  {
//    undefine_mutex.Lock();
    file_number = versions_->NewFileNumber();
//    pending_outputs_.insert(file_number);
    CompactionOutput out;
    out.number = file_number;
    out.smallest.Clear();
    out.largest.Clear();
    compact->outputs.push_back(out);
//    undefine_mutex.Unlock();
  }

  // Make the output file
//  std::string fname = TableFileName(dbname_, file_number);
//  Status s = env_->NewWritableFile(fname, &compact->outfile);
  Status s = Status::OK();
  if (s.ok()) {
    if (compact->compaction->table_type == block_based){
      compact->builder = new TableBuilder_ComputeSide(
          options_, Compact, shard_target_node_id);
    }else{
      compact->builder = new TableBuilder_BACS(options_, Compact, shard_target_node_id, false);
      compact->builder->SetFileNum(file_number);
    }

  }
  return s;
}
Status DBImpl::OpenCompactionOutputFile(CompactionState* compact) {
  assert(compact != nullptr);
  assert(compact->builder == nullptr);
  uint64_t file_number;
  {
//    undefine_mutex.Lock();
    file_number = versions_->NewFileNumber();
//    pending_outputs_.insert(file_number);
    CompactionOutput out;
    out.number = file_number;
    out.smallest.Clear();
    out.largest.Clear();
    compact->outputs.push_back(out);
//    undefine_mutex.Unlock();
  }

  // Make the output file
//  std::string fname = TableFileName(dbname_, file_number);
//  Status s = env_->NewWritableFile(fname, &compact->outfile);
  Status s = Status::OK();
  if (s.ok()) {
    if (compact->compaction->table_type == block_based){
//      printf("Create block based SSTables\n");
      compact->builder = new TableBuilder_ComputeSide(
          options_, Compact, shard_target_node_id);
    }else{
//      printf("Create byte_addressable based SSTables\n");
      compact->builder = new TableBuilder_BACS(options_, Compact, shard_target_node_id, false);
      compact->builder->SetFileNum(file_number);
    }
  }
  return s;
}

Status DBImpl::FinishIndexMergeFile(SubcompactionState* compact,
                                    Iterator* input) {
  assert(compact != nullptr);
  assert(compact->builder != nullptr);

  const uint64_t output_number = compact->current_output()->number;
  assert(output_number != 0);

  const uint64_t current_entries = compact->builder->NumEntries();
  Status s = input->status();

  if (!s.ok()) {
    printf("iterator Error!!!!!!!!!!!, Error: %s\n", s.ToString().c_str());
    compact->builder->Abandon();
  } else if (current_entries == 0) {
    // 🌟 拦截 0 条数据的空壳表，防止产生幽灵虚表！
    // 多线程切分边界时，极易产生全被 drop 的空区间
    compact->builder->Abandon();
    delete compact->builder;
    compact->builder = nullptr;
    compact->outputs.pop_back(); 
    std::cout << "⚠️ Sub-Table " << output_number << " is EMPTY, Abandoned!" << std::endl;
    return Status::OK(); 
  }

  // 🌟 【绝对核心】：不要调用 compact->builder->Finish()！
  // 虚拟表不需要走刷盘流程，直接提取纯净数据即可！
  const uint64_t current_bytes = compact->builder->FileSize();
  compact->current_output()->file_size = current_bytes;

  // 提取数据并闭合 Block
  compact->current_output()->index_entries = compact->builder->NumEntries();
  compact->current_output()->referenced_source_files = compact->builder->ReferencedSourceFiles();
  compact->current_output()->referenced_source_bytes = compact->builder->ReferencedSourceBytes();
  compact->current_output()->index_block = compact->builder->IndexBlock();
  compact->current_output()->filter = compact->builder->FilterBlock();
  
  compact->total_bytes += current_bytes;
  // IndexBlock/FilterBlock return deep copies; destroy the original builders normally.
  // printf("🔍[SubIndexMerge] Table %lu: size = %lu\n", 
        // output_number, compact->current_output()->index_block->size());
  // 直接销毁 Builder，干净利落
  delete compact->builder;
  compact->builder = nullptr;

  if (s.ok() && current_entries > 0) {
    Log(options_.info_log, "Generated Virtual table (Sub) #%llu@%d: %lld keys, %lld bytes",
        (unsigned long long)output_number, compact->compaction->level(),
        (unsigned long long)current_entries,
        (unsigned long long)current_bytes);
  }
  
  return s;
}

Status DBImpl::FinishIndexMergeFile(CompactionState* compact, Iterator* input) {
  assert(compact != nullptr);
  assert(compact->builder != nullptr);

  const uint64_t output_number = compact->current_output()->number;
  const uint64_t current_entries = compact->builder->NumEntries();
  Status s = input->status();

  if (!s.ok()) {
    printf("iterator Error!!!!!!!!!!!, Error: %s\n", s.ToString().c_str());
    compact->builder->Abandon();
  } else if (current_entries == 0) {
    // 🌟 拦截 0 条数据的空壳表，防止产生幽灵表！
    compact->builder->Abandon();
    delete compact->builder;
    compact->builder = nullptr;
    compact->outputs.pop_back(); 
    std::cout << "⚠️ Table " << output_number << " is EMPTY, Abandoned!" << std::endl;
    return Status::OK(); 
  }

  // 🌟 【绝对核心】：不要调用 compact->builder->Finish()！
  // 虚拟表不需要走刷盘流程，直接提取纯净数据即可！
  
  const uint64_t current_bytes = compact->builder->FileSize();
  compact->current_output()->file_size = current_bytes;
  
  // 这两行不仅提取了数据，还会触发上面写好的内部结算，完美闭环！
  compact->current_output()->index_entries = compact->builder->NumEntries();
  compact->current_output()->referenced_source_files = compact->builder->ReferencedSourceFiles();
  compact->current_output()->referenced_source_bytes = compact->builder->ReferencedSourceBytes();
  compact->current_output()->index_block = compact->builder->IndexBlock();
  compact->current_output()->filter = compact->builder->FilterBlock();

  compact->total_bytes += current_bytes;
  // IndexBlock/FilterBlock return deep copies; destroy the original builders normally.
  printf("🔍[IndexMerge] Table %lu: size = %lu\n", 
        output_number, compact->current_output()->index_block->size());
  delete compact->builder; // 直接销毁，干净利落
  compact->builder = nullptr;

  if (s.ok() && current_entries > 0) {
    Log(options_.info_log, "Generated Virtual table #%llu@%d: %lld keys, %lld bytes",
        (unsigned long long)output_number, compact->compaction->level(),
        (unsigned long long)current_entries,
        (unsigned long long)current_bytes);
  }
  return s;
}

Status DBImpl::FinishCompactionOutputFile(SubcompactionState* compact,
                                          Iterator* input) {
  assert(compact != nullptr);
//  assert(compact->outfile != nullptr);
  assert(compact->builder != nullptr);

  const uint64_t output_number = compact->current_output()->number;
  assert(output_number != 0);

  // Check for iterator errors
  Status s = input->status();
  const uint64_t current_entries = compact->builder->NumEntries();
  if (s.ok()) {
    s = compact->builder->Finish();
  } else {
    printf("iterator Error!!!!!!!!!!!, Error: %s\n", s.ToString().c_str());
    compact->builder->Abandon();
  }

  compact->builder->get_datablocks_map(compact->current_output()->remote_data_mrs);
  compact->builder->get_dataindexblocks_map(compact->current_output()->remote_dataindex_mrs);
  compact->builder->get_filter_map(compact->current_output()->remote_filter_mrs);
#ifndef NDEBUG
  uint64_t file_size = 0;
  for(auto iter : compact->current_output()->remote_data_mrs){
    file_size += iter.second->length;
  }
#endif
  const uint64_t current_bytes = compact->builder->FileSize();
  compact->current_output()->file_size = current_bytes;
  assert(file_size == current_bytes);
  compact->total_bytes += current_bytes;
  delete compact->builder;
  compact->builder = nullptr;

  // Finish and check for file errors
//  if (s.ok()) {
//    s = compact->outfile->Sync();
//  }
//  if (s.ok()) {
//    s = compact->outfile->Close();
//  }
//  delete compact->outfile;
//  compact->outfile = nullptr;

  if (s.ok() && current_entries > 0) {
    // Verify that the table is usable
//    Iterator* iter =
//        table_cache_->NewIterator(ReadOptions(), output_number, current_bytes);
//    s = iter->status();
//    delete iter;
    if (s.ok()) {
      Log(options_.info_log, "Generated table #%llu@%d: %lld keys, %lld bytes",
          (unsigned long long)output_number, compact->compaction->level(),
          (unsigned long long)current_entries,
          (unsigned long long)current_bytes);
    }
  }
  return s;
}
Status DBImpl::FinishCompactionOutputFile(CompactionState* compact,
                                          Iterator* input) {
  assert(compact != nullptr);
//  assert(compact->outfile != nullptr);
  assert(compact->builder != nullptr);

  const uint64_t output_number = compact->current_output()->number;
  assert(output_number != 0);

  // Check for iterator errors
  Status s = input->status();
  const uint64_t current_entries = compact->builder->NumEntries();
  if (s.ok()) {
    s = compact->builder->Finish();
  } else {
    printf("iterator Error!!!!!!!!!!!, Error: %s\n", s.ToString().c_str());
    compact->builder->Abandon();
  }

  compact->builder->get_datablocks_map(compact->current_output()->remote_data_mrs);
  compact->builder->get_dataindexblocks_map(compact->current_output()->remote_dataindex_mrs);
  compact->builder->get_filter_map(compact->current_output()->remote_filter_mrs);
#ifndef NDEBUG
  uint64_t file_size = 0;
  for(auto iter : compact->current_output()->remote_data_mrs){
    file_size += iter.second->length;
  }
#endif
  const uint64_t current_bytes = compact->builder->FileSize();
  compact->current_output()->file_size = current_bytes;
  assert(file_size == current_bytes);
  compact->total_bytes += current_bytes;
  delete compact->builder;
  compact->builder = nullptr;
  assert(*compact->current_output()->largest.user_key().data() == 0);

//  assert(*compact->current_output()->smallest.user_key().data() == 0);


  // Finish and check for file errors
//  if (s.ok()) {
//    s = compact->outfile->Sync();
//  }
//  if (s.ok()) {
//    s = compact->outfile->Close();
//  }
//  delete compact->outfile;
//  compact->outfile = nullptr;

  if (s.ok() && current_entries > 0) {
    // Verify that the table is usable
//    Iterator* iter =
//        table_cache_->NewIterator(ReadOptions(), output_number, current_bytes);
//    s = iter->status();
//    delete iter;
    if (s.ok()) {
      Log(options_.info_log, "Generated table #%llu@%d: %lld keys, %lld bytes",
          (unsigned long long)output_number, compact->compaction->level(),
          (unsigned long long)current_entries,
          (unsigned long long)current_bytes);
    }
  }
  return s;
}

Status DBImpl::InstallCompactionResults(CompactionState* compact,
                                        std::unique_lock<std::mutex>* lck_sv) {
  //  assert(false);
  Log(options_.info_log, "Compacted %d@%d + %d@%d files => %lld bytes",
      compact->compaction->num_input_files(0), compact->compaction->level(),
      compact->compaction->num_input_files(1), compact->compaction->level() + 1,
      static_cast<long long>(compact->total_bytes));

  // Add compaction outputs
  compact->compaction->AddInputDeletions(compact->compaction->edit());
  const int level = compact->compaction->level();
  if (compact->sub_compact_states.size() == 0){
    for (size_t i = 0; i < compact->outputs.size(); i++) {
      const CompactionOutput& out = compact->outputs[i];
      std::shared_ptr<RemoteMemTableMetaData> meta = std::make_shared<RemoteMemTableMetaData>(0,table_cache_,
                                                   shard_target_node_id);
      //TODO make all the metadata written into out
      meta->number = out.number;
      meta->level = level+1;
      meta->file_size = out.file_size;
      meta->smallest = out.smallest;
      meta->largest = out.largest;
      meta->jump_count = out.jump_count;
      meta->virtual_index_entries = out.index_entries;
      if (FlexCompStats::LoggingEnabled()) {
      std::fprintf(stderr, "[FlexCompAlignmentOutput] node_id=%u db=%p event=merge_output source_level=%d target_level=%d table=%llu jump_count=%llu logical_bytes=%llu\n",
          static_cast<unsigned>(RDMA_Manager::node_id), static_cast<void*>(this), level, level + 1,
          static_cast<unsigned long long>(meta->number),
          static_cast<unsigned long long>(meta->jump_count),
          static_cast<unsigned long long>(meta->file_size));
      }
      assert(*meta->largest.user_key().data() == 0);
      meta->physical_size = 0;
      std::vector<std::shared_ptr<RemoteMemTableMetaData>> input_files;
      for (int which = 0; which < 2; ++which)
        for (int i = 0; i < compact->compaction->num_input_files(which); ++i)
          input_files.push_back(compact->compaction->input(which, i));
      meta->RetainReferencedParents(input_files, out.referenced_source_files);
      meta->referenced_source_bytes = out.referenced_source_bytes;
      meta->is_virtual = true;
      // meta->remote_data_mrs = out.remote_data_mrs;
      // meta->remote_dataindex_mrs = out.remote_dataindex_mrs;
      // meta->remote_filter_mrs = out.remote_filter_mrs;

      compact->compaction->edit()->AddFile(level + 1, meta);
      meta->table_type = compact->compaction->table_type;

      // 根据meta和out的其他内容构造VirturlTable
      auto table_rep = new Table::Rep(options_);
      table_rep->_is_virtual = true;
      table_rep->status = Status::OK(); 
      table_rep->remote_table = std::move(meta);
      table_rep->cache_id = (options_.block_cache ? options_.block_cache->NewId() : 0);
      table_rep->filter = out.filter;
      table_rep->index_block = out.index_block;
      Table* virtual_table = Table::CreateVirtualTable(table_rep);
      table_cache_->InsertVirtualTable(virtual_table);
      std::cout << "Insert virtual file: " << meta->number 
      << " to level" << level + 1 << std::endl;
      assert(!meta->UnderCompaction);
    }
  }else{
    for(auto subcompact : compact->sub_compact_states){
      for (size_t i = 0; i < subcompact.outputs.size(); i++) {
        const CompactionOutput& out = subcompact.outputs[i];
        std::shared_ptr<RemoteMemTableMetaData> meta =
            std::make_shared<RemoteMemTableMetaData>(0,table_cache_,shard_target_node_id);
        // TODO make all the metadata written into out
        meta->number = out.number;
        meta->file_size = out.file_size;
        meta->physical_size = 0;
        meta->level = level+1;
        meta->smallest = out.smallest;
        meta->largest = out.largest;
        meta->jump_count = out.jump_count;
        meta->virtual_index_entries = out.index_entries;
      if (FlexCompStats::LoggingEnabled()) {
      std::fprintf(stderr, "[FlexCompAlignmentOutput] node_id=%u db=%p event=merge_output source_level=%d target_level=%d table=%llu jump_count=%llu logical_bytes=%llu\n",
          static_cast<unsigned>(RDMA_Manager::node_id), static_cast<void*>(this), level, level + 1,
          static_cast<unsigned long long>(meta->number),
          static_cast<unsigned long long>(meta->jump_count),
          static_cast<unsigned long long>(meta->file_size));
      }

        std::vector<std::shared_ptr<RemoteMemTableMetaData>> input_files;
        for (int which = 0; which < 2; ++which)
          for (int i = 0; i < compact->compaction->num_input_files(which); ++i)
            input_files.push_back(compact->compaction->input(which, i));
        meta->RetainReferencedParents(input_files, out.referenced_source_files);
      meta->referenced_source_bytes = out.referenced_source_bytes;
        meta->is_virtual = true;
        // meta->remote_data_mrs = out.remote_data_mrs;
        // meta->remote_dataindex_mrs = out.remote_dataindex_mrs;
        // meta->remote_filter_mrs = out.remote_filter_mrs;

        meta->table_type = compact->compaction->table_type;

        compact->compaction->edit()->AddFile(level + 1, meta);
        assert(!meta->UnderCompaction);
        // 根据meta和out的其他内容构造VirturlTable
        auto table_rep = new Table::Rep(options_);
        table_rep->_is_virtual = true;
        table_rep->status = Status::OK(); 
        table_rep->remote_table = std::move(meta);
        table_rep->cache_id = (options_.block_cache ? options_.block_cache->NewId() : 0);
        table_rep->filter = out.filter;
        table_rep->index_block = out.index_block;
        Table* virtual_table = Table::CreateVirtualTable(table_rep);
        table_cache_->InsertVirtualTable(virtual_table);
      }
    }
  }
  assert(compact->compaction->edit()->GetNewFilesNum() > 0 );
  lck_sv->lock();

  //  std::unique_lock<std::mutex> lck_vs(versionset_mtx, std::defer_lock);

  Status s = versions_->LogAndApply(compact->compaction->edit());
  compact->compaction->ReleaseInputs();
  write_stall_cv.notify_all();
  return s;
}
Status DBImpl::TryInstallMemtableFlushResults(
    FlushJob* job, VersionSet* vset,
    std::shared_ptr<RemoteMemTableMetaData>& sstable, VersionEdit* edit) {
  autovector<MemTable*> mems = job->mem_vec;
  assert(mems.size() >0);

//  imm_mtx->lock();
#ifndef NDEBUG
  if (mems.size() == 1)
    DEBUG("check 1 memtable installation\n");
#endif
  // Flush was successful
  // Record the status on the memtable object. Either this call or a call by a
  // concurrent flush thread will read the status and write it to manifest.
  {
    std::unique_lock<std::mutex> lck1(FlushPickMTX);
    for (size_t i = 0; i < mems.size(); ++i) {
      assert(i==0);
      mems[i]->sstable = sstable;
      // First mark the flushing is finished in the immutables
      mems[i]->MarkFlushed();
      DEBUG_arg("Memtable %p marked as flushed\n", mems[i]);

    }
  }


  // if some other thread is already committing, then return
  Status s;

  // Retry until all completed flushes are committed. New flushes can finish
  // while the current thread is writing manifest where mutex is released.
//  while (s.ok()) {
  std::unique_lock<std::mutex> lck2(superversion_memlist_mtx);
  auto& memlist = imm_.current_.load()->memlist_;
  // The back is the oldest; if flush_completed_ is not set to it, it means
  // that we were assigned a more recent memtable. The memtables' flushes must
  // be recorded in manifest in order. A concurrent flush thread, who is
  // assigned to flush the oldest memtable, will later wake up and does all
  // the pending writes to manifest, in order.
  if (memlist.empty() || !memlist.back()->CheckFlushFinished()) {
    //Unlock the spinlock and do not write to the version
//      imm_mtx->unlock();
    return s;
  }
  // scan all memtables from the earliest, and commit those
  // (in that order) that have finished flushing. Memtables
  // are always committed in the order that they were created.
  uint64_t batch_file_number = 0;
  size_t batch_count = 0;
//    autovector<VersionEdit*> edit_list;
//    autovector<MemTable*> memtables_to_flush;
  // enumerate from the last (earliest) element to see how many batch finished
  for (auto it = memlist.rbegin(); it != memlist.rend(); ++it) {
    MemTable* m = *it;
    if (!m->CheckFlushFinished()) {
      break;
    }
    assert(m->sstable != nullptr);
    edit->AddFileIfNotExist(0,m->sstable);
    batch_count++;
  }
  if (batch_count == 0){
    return s;
  }
  //TODO: seperate the logic of find out what file to

  DEBUG_arg("Batch count is %zu\n", batch_count);
  // we will be changing the version in the next code path,
  // so we better create a new one, since versions are immutable

  imm_.InstallNewVersion();
  size_t batch_count_for_fetch_sub = batch_count;
  MemTableListVersion* current = imm_.current_.load();
  while (batch_count-- > 0) {
    MemTable* m = current->memlist_.back();

    assert(m->sstable != nullptr);
    autovector<MemTable*> dummy_to_delete = autovector<MemTable*>();
    current->Remove(m);
    imm_.UpdateCachedValuesFromMemTableListVersion();
    imm_.ResetTrimHistoryNeeded();
  }
  imm_.current_memtable_num_.fetch_sub(batch_count_for_fetch_sub);
  DEBUG_arg("Install flushing result, current immutable number is %lu\n", imm_.current_memtable_num_.load());


  // First apply locally then apply remotely.
  {
//    std::unique_lock<std::mutex> lck(versionset_mtx, std::defer_lock);


    s = vset->LogAndApply(edit);
    // Install Superversion will also modify the version reference counter.

#ifdef WITHPERSISTENCE
    Edit_sync_to_remote(edit, shard_target_node_id);
#endif
//#ifndef WITHPERSISTENCE
//    lck.unlock();
//#endif
    //In stallSuperVersion should be outside the version set lock, other wise there
    // will be a deadlock
    InstallSuperVersion();
  }

#ifndef NDEBUG
//  std::string temp_buf;
//  edit->EncodeTo(&temp_buf);
//  VersionEdit new_edit;
//  new_edit.DecodeFrom(temp_buf);
//  printf("check\n");
#endif

  lck2.unlock();
  job->write_stall_cv_->notify_all();

//  }

  return s;
}
//SuperVersion* DBImpl::GetReferencedSuperVersion(DBImpl* db) {
//  SuperVersion* sv = GetThreadLocalSuperVersion(db);
//  sv->Ref();
//  if (!ReturnThreadLocalSuperVersion(sv)) {
//    // This Unref() corresponds to the Ref() in GetThreadLocalSuperVersion()
//    // when the thread-local pointer was populated. So, the Ref() earlier in
//    // this function still prevents the returned SuperVersion* from being
//    // deleted out from under the caller.
//    sv->Unref();
//  }
//  return sv;
//}
void DBImpl::CleanupSuperVersion(SuperVersion* sv) {
  // Release SuperVersion
  if (sv->Unref()) {
    {
//      std::unique_lock<std::mutex> lck(imm_.imm_mtx);
      sv->Cleanup();
    }
  }
}
bool DBImpl::ReturnThreadLocalSuperVersion(SuperVersion* sv) {
  assert(sv != nullptr);
  // Put the SuperVersion back
  void* expected = SuperVersion::kSVInUse;
  if (local_sv_->CompareAndSwap(static_cast<void*>(sv), expected)) {
    // When we see kSVInUse in the ThreadLocal, we are sure ThreadLocal
    // storage has not been altered and no Scrape has happened. The
    // SuperVersion is still current.
    return true;
  } else {
    // ThreadLocal scrape happened in the process of this GetImpl call (after
    // thread local Swap() at the beginning and before CompareAndSwap()).
    // This means the SuperVersion it holds is obsolete.
    assert(expected == SuperVersion::kSVObsolete);
  }
  return false;
}

void DBImpl::ReturnAndCleanupSuperVersion(SuperVersion* sv) {
  if (!ReturnThreadLocalSuperVersion(sv)) {
    CleanupSuperVersion(sv);
  }
}
SuperVersion* DBImpl::GetThreadLocalSuperVersion() {
  // The SuperVersion is cached in thread local storage to avoid acquiring
  // mutex when SuperVersion does not change since the last use. When a new
  // SuperVersion is installed, the compaction or flush thread cleans up
  // cached SuperVersion in all existing thread local storage. To avoid
  // acquiring mutex for this operation, we use atomic Swap() on the thread
  // local pointer to guarantee exclusive access. If the thread local pointer
  // is being used while a new SuperVersion is installed, the cached
  // SuperVersion can become stale. In that case, the background thread would
  // have swapped in kSVObsolete. We re-check the value at when returning
  // SuperVersion back to thread local, with an atomic compare and swap.
  // The superversion will need to be released if detected to be stale.
  void* ptr = local_sv_->Swap(SuperVersion::kSVInUse);
  // Invariant:
  // (1) Scrape (always) installs kSVObsolete in ThreadLocal storage
  // (2) the Swap above (always) installs kSVInUse, ThreadLocal storage
  // should only keep kSVInUse before ReturnThreadLocalSuperVersion call
  // (if no Scrape happens).
  assert(ptr != SuperVersion::kSVInUse);
  SuperVersion* sv = static_cast<SuperVersion*>(ptr);
  if (sv == SuperVersion::kSVObsolete ||
      sv->version_number != super_version_number_.load()) {
    SuperVersion* sv_to_delete = nullptr;
    // if there is an old superversion unrefer old one and replace it as a new one

    if (sv && sv->Unref()) {

      // NOTE: underlying resources held by superversion (sst files) might
      // not be released until the next background job.
      sv->Cleanup();
      std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
      sv = super_version->Ref();

    } else {
      std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
      sv = super_version->Ref();
    }

//    lck.unlock();
  }
  assert(sv != nullptr);
  return sv;
}




void DBImpl::InstallSuperVersion() {
  if (mem_ == nullptr) {
    return; 
  }
  SuperVersion* old_superversion = super_version;
  // need to be protected by a versionset mutex. or make the refs an atomic value.
  super_version = new SuperVersion(mem_, imm_.current(), versions_->current());
  super_version->Ref();
  ++super_version_number_;
  super_version->version_number = super_version_number_;
  if (old_superversion != nullptr) {
    // Reset SuperVersions cached in thread local storage.
    // This should be done before old_superversion->Unref(). That's to ensure
    // that local_sv_ never holds the last reference to SuperVersion, since
    // it has no means to safely do SuperVersion cleanup.
    ResetThreadLocalSuperVersions();

    if (old_superversion->Unref()) {
      old_superversion->Cleanup();
    }
  }
}

Status DBImpl::DataAlignment(Table* virtual_table, uint8_t shard_target_node_id) {

  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  Table::Rep* rep = virtual_table->rep;

  static std::atomic<int> alignment_task_id_counter{0};
  int current_task_id = alignment_task_id_counter++;
  
  auto remote_tbl_sp = rep->remote_table.lock();
  if (!remote_tbl_sp) {
    return Status::NotFound("Remote table metadata has been freed during compaction");
  }
  int target_level = remote_tbl_sp->level; 
  // 🌟 核心继承：拿到老虚表的家族钢印！
  uint64_t target_sub_level_id = remote_tbl_sp->sub_level_id; 

  ReadOptions ro;
  Iterator* iter = virtual_table->NewIndexIterator(ro);
  iter->SeekToFirst();

  if (!iter->Valid()) {
    delete iter;
    return Status::OK();
  }

  FlexCompStatsOperation alignment_stats(FlexCompStats::Operation::Consolidation,
      RDMA_Manager::node_id, remote_tbl_sp->number, target_level);

  uint64_t current_sstable_size = 0;
  uint64_t last_end_addr = 0;
  std::vector<CopyRegion> current_regions;
  
  uint64_t current_file_num = versions_->NewFileNumber();
  TableBuilder_BACS* current_builder = new TableBuilder_BACS(options_, Compact, shard_target_node_id);
  current_builder->SetBypassRDMA(); // 🌟 开启纯内存模式！
  
  InternalKey current_smallest;
  InternalKey current_largest;

  // 宣告旧虚拟表的死亡
  VersionEdit edit(0);
  edit.RemoveFile(target_level, remote_tbl_sp->number, remote_tbl_sp->creator_node_id);

  static std::mutex alignment_rpc_mtx; // 静态全局锁，保护流式发送的网络通道

  while (iter->Valid()) {
    // 🌟 修复 1：彻底斩杀 ToString() 幽灵指针！直接使用底层 Slice，极致零拷贝且绝对安全
    Slice key = iter->key();
    Slice val = iter->value(); 

    if (current_builder->NumEntries() == 0) {
      current_smallest.DecodeFrom(key);
    }
    current_largest.DecodeFrom(key);

    BlockHandle old_handle;
    Status s = old_handle.DecodeFrom(&val);
    assert(s.ok());

    ibv_mr remote_mr = {};
    Find_Remote_MR(&remote_tbl_sp->remote_data_mrs, old_handle, &remote_mr);

    uint64_t current_addr = reinterpret_cast<uint64_t>(remote_mr.addr);
    uint32_t current_size = static_cast<uint32_t>(old_handle.size());

    if (!current_regions.empty() && current_addr == last_end_addr) {
      current_regions.back().size += current_size;
    } else {
      current_regions.push_back({current_addr, current_size});
    }
    last_end_addr = current_addr + current_size;

    uint64_t combined_offset = (static_cast<uint64_t>(current_file_num) << 32) | current_sstable_size;
    BlockHandle new_handle;
    new_handle.set_offset(combined_offset); 
    new_handle.set_size(current_size);
    std::string new_val_encoded;
    new_handle.EncodeTo(&new_val_encoded);

    // 调用 AddIndex，底层已经补上了 r->filter_block->AddKey(ExtractUserKey(key));
    current_builder->AddIndex(key, new_val_encoded);
    current_sstable_size += current_size;

    iter->Next();

    // 🌟 加入了底层 Chunk 容量校验 (预防 MN 的 8MB 限制，这里假设安全水位为 7MB)
    uint64_t safe_max_size = std::min(options_.max_file_size, (uint64_t)(7 * 1024 * 1024));

    // 当攒够一个真表的大小（或遍历结束）时，立刻打包发送！
    if (current_sstable_size >= safe_max_size || !iter->Valid()) {
      
      Block* index_block = current_builder->IndexBlock();
      FullFilterBlockReader* filter_block = current_builder->FilterBlock();
      // The result blocks own copies; current_builder still owns its originals.
      // printf("🔍[DataAlignment] Table %lu: size = %lu\n", 
        // current_file_num, index_block->size());
      // 这里的 size 都是绝对纯洁的（不包含 5 字节 Trailer）
      size_t index_size = index_block ? index_block->size() : 0;
      const char* index_ptr = index_block ? index_block->data() : nullptr;
      size_t filter_size = filter_block ? filter_block->filter_content.size() : 0;
      const char* filter_ptr = filter_block ? filter_block->filter_content.data() : nullptr;

      // 🌟 定义 Lambda 函数：原地计算并追加真实的 5 字节 CRC Trailer
      auto write_real_trailer = [](char* dest, const char* data, size_t size) {
          dest[0] = kNoCompression; // 第 1 字节：压缩类型 (0)
          uint32_t crc = crc32c::Value(data, size);
          crc = crc32c::Extend(crc, dest, 1); 
          EncodeFixed32(dest + 1, crc32c::Mask(crc)); // 写入后 4 字节的 CRC 校验码
      };

      // 🌟 发往网络的物理大小：有数据就加 5 字节 (kBlockTrailerSize)
      uint32_t net_index_size = static_cast<uint32_t>(index_size > 0 ? index_size + 5 : 0);
      uint32_t net_filter_size = static_cast<uint32_t>(filter_size > 0 ? filter_size + 5 : 0);

      SplitTaskHeader header;
      header.num_regions = current_regions.size();
      header.index_block_size = net_index_size;   // 包含 Trailer
      header.filter_block_size = net_filter_size; // 包含 Trailer
      header.new_file_num = current_file_num;
      const uint64_t stats_kv_entries = current_builder->NumEntries();
      FlexCompStats::Get().SglPrepared(RDMA_Manager::node_id, shard_target_node_id,
          alignment_stats.id(), remote_tbl_sp->number, current_file_num,
          stats_kv_entries, current_regions.size(), current_sstable_size);

      // 计算总 Payload 大小
      size_t payload_size = sizeof(SplitTaskHeader) + 
                            (current_regions.size() * sizeof(CopyRegion)) + 
                            net_index_size + net_filter_size + 1; // +1 是给魔法探针字节留的
      
      // ---------------------------------------------------------
      // 🚀 进入网络交互区：加锁，申请原生内存，零拷贝发送！
      // ---------------------------------------------------------
      {
          std::lock_guard<std::mutex> rpc_guard(alignment_rpc_mtx);
          
          ibv_mr send_mr = {};
          ibv_mr mr_c = {};          
          ibv_mr receive_mr = {};
          
          rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
          rdma_mg->Allocate_Local_RDMA_Slot(mr_c, FlushBuffer); // 借用 8MB 大槽位
          rdma_mg->Allocate_Local_RDMA_Slot(receive_mr, Message);

          if (payload_size > mr_c.length) {
              std::cerr << "FATAL: payload (" << payload_size << ") larger than FlushBuffer (" << mr_c.length << ")" << std::endl;
              std::abort();
          }
          
          // 🌟 究极零拷贝：直接在 RDMA 槽位上组装，顺手算上 CRC 外衣！
          char* dest_ptr = (char*)mr_c.addr;
          
          memcpy(dest_ptr, &header, sizeof(SplitTaskHeader));
          dest_ptr += sizeof(SplitTaskHeader);
          
          memcpy(dest_ptr, current_regions.data(), current_regions.size() * sizeof(CopyRegion));
          dest_ptr += current_regions.size() * sizeof(CopyRegion);
          
          if (index_size > 0 && index_ptr != nullptr) {
              memcpy(dest_ptr, index_ptr, index_size); // 1. 拷纯数据
              write_real_trailer(dest_ptr + index_size, index_ptr, index_size); // 2. 算 CRC 加尾巴
              dest_ptr += net_index_size; // 3. 跨过整体物理大小
          }
          
          if (filter_size > 0 && filter_ptr != nullptr) {
              memcpy(dest_ptr, filter_ptr, filter_size);
              write_real_trailer(dest_ptr + filter_size, filter_ptr, filter_size);
              dest_ptr += net_filter_size;
          }
          
          *dest_ptr = (char)0xFF; // 写入魔法探针字节

          // 发送指令配置
          RDMA_Request* send_pointer = (RDMA_Request*)send_mr.addr;
          send_pointer->command = data_alignment; 
          send_pointer->content.sstCompact.buffer_size = payload_size;
          send_pointer->buffer = receive_mr.addr;
          send_pointer->rkey = receive_mr.rkey;
          send_pointer->buffer_large = mr_c.addr;
          send_pointer->rkey_large = mr_c.rkey;

          uint32_t imm_num = imm_gen->fetch_add(1);
          if (imm_num == 0) imm_num = imm_gen->fetch_add(1); 
          send_pointer->imm_num = imm_num;

          ibv_wc wc[1] = {};
          if (rdma_mg->post_send_and_poll<RDMA_Request>(
                  &send_mr, shard_target_node_id, std::string(), wc, 1)) {
              rdma_mg->Deallocate_Local_RDMA_Slot(send_mr.addr, Message);
              rdma_mg->Deallocate_Local_RDMA_Slot(mr_c.addr, FlushBuffer);
              rdma_mg->Deallocate_Local_RDMA_Slot(receive_mr.addr, Message);
              return Status::IOError("failed to poll send for data alignment"); 
          }
          
          // 挂起等待 MN 返回隔离凭证
          std::unique_lock<std::mutex> lck(*mtx_imme);
          while (imm_num != *imme_data){
              cv_imme->wait(lck);
          }
          
          // ---------------------------------------------------------
          // 🏁 接收并解析 MN 传回的“流式扁平化协议”凭证
          // ---------------------------------------------------------
          char* ret_ptr = (char*)receive_mr.addr;
          
          AlignedTableReturnHeader* ret_header = (AlignedTableReturnHeader*)ret_ptr;
          assert(current_file_num == ret_header->file_num);
          
          // 🚨 删除了这行：uint32_t global_rkey = ret_header->rkey; (不再有全局越权钥匙)

          ret_ptr += sizeof(AlignedTableReturnHeader);

          *byte_len = 0;
          *imme_data = 0;
          lck.unlock();

          // ---------------------------------------------------------
          // 构建新 Meta 并装填解析出的 MR
          // ---------------------------------------------------------
          std::shared_ptr<RemoteMemTableMetaData> new_meta = 
              std::make_shared<RemoteMemTableMetaData>(0, table_cache_, shard_target_node_id);
          
          // 强行把这本户口簿的户主改成 MN 的 ID！
          new_meta->creator_node_id = shard_target_node_id;
          if (ret_header->allocation_id == 0) std::abort();
          new_meta->mn_allocation_id = ret_header->allocation_id;
          new_meta->number = current_file_num;
          new_meta->is_virtual = false; 
          new_meta->smallest = current_smallest;
          new_meta->largest = current_largest;
          new_meta->level = target_level;
          // 🌟 核心继承：给拆分出的真表上同一本户口！
          new_meta->sub_level_id = target_sub_level_id; 
          new_meta->table_type = byte_addressable;

          uint64_t total_file_size = ret_header->index_mr.size + ret_header->filter_mr.size;

          // 🌟 1. 循环解析 Data 块 (计算真正的 EndOffset)
          uint64_t current_data_offset = 0;
          for (uint32_t i = 0; i < ret_header->num_data_mrs; ++i) {
              ChunkMRInfo* data_chunk = (ChunkMRInfo*)ret_ptr;
              
              ibv_mr* remote_data_mr = new ibv_mr();
              remote_data_mr->addr = reinterpret_cast<void*>(data_chunk->addr);
              // 🌟 核心修改 1：提取 Data 块自己的专属钥匙
              remote_data_mr->rkey = data_chunk->rkey; 
              remote_data_mr->length = data_chunk->size;

              current_data_offset += data_chunk->size;
              
              // 使用 EndOffset 构建 Map 的 Key，满足 upper_bound 的搜索要求
              uint64_t data_chunk_key = (static_cast<uint64_t>(current_file_num) << 32) | current_data_offset;
              new_meta->remote_data_mrs.insert({data_chunk_key, remote_data_mr});
              
              total_file_size += data_chunk->size;
              ret_ptr += sizeof(ChunkMRInfo);
          }
          
          new_meta->file_size = total_file_size; // 总物理大小
          new_meta->physical_size = total_file_size;

          // 🌟 2. 解析 Index 块
          if (ret_header->index_mr.size > 0) {
              ibv_mr* remote_index_mr = new ibv_mr();
              remote_index_mr->addr = reinterpret_cast<void*>(ret_header->index_mr.addr);
              // 🌟 核心修改 2：提取 Index 块自己的专属钥匙
              remote_index_mr->rkey = ret_header->index_mr.rkey; 
              remote_index_mr->length = ret_header->index_mr.size; 
              
              uint64_t index_chunk_key = (static_cast<uint64_t>(current_file_num) << 32) | ret_header->index_mr.size;
              new_meta->remote_dataindex_mrs.insert({index_chunk_key, remote_index_mr});
          }

          // 🌟 3. 解析 Filter 块
          if (ret_header->filter_mr.size > 0) {
              ibv_mr* remote_filter_mr = new ibv_mr();
              remote_filter_mr->addr = reinterpret_cast<void*>(ret_header->filter_mr.addr);
              // 🌟 核心修改 3：提取 Filter 块自己的专属钥匙
              remote_filter_mr->rkey = ret_header->filter_mr.rkey; 
              remote_filter_mr->length = ret_header->filter_mr.size;
              
              uint64_t filter_chunk_key = (static_cast<uint64_t>(current_file_num) << 32) | ret_header->filter_mr.size;
              new_meta->remote_filter_mrs.insert({filter_chunk_key, remote_filter_mr});
          }

          rdma_mg->alignment_live_slot_bytes_.fetch_add(new_meta->AllocatedSlotBytes());
          edit.AddFile(target_level, new_meta);
          // ---------------------------------------------------------
          // 🚀 修复 2：终极零拷贝缓存预热 (Zero-Copy Cache Insertion)
          // 完全删除了中间的 memcpy 动作，彻底解放 CPU！
          // ---------------------------------------------------------
          auto table_rep = new Table::Rep(options_);
          table_rep->_is_virtual = false; 
          table_rep->status = Status::OK(); 
          table_rep->remote_table = new_meta;
          table_rep->cache_id = (options_.block_cache ? options_.block_cache->NewId() : 0);
          
          // 🌟 直接将 Builder 生成的成品对象“过继”给 Cache！
          table_rep->index_block = index_block; 
          table_rep->filter = filter_block;

          Table* real_table = Table::CreateVirtualTable(table_rep); 
          table_cache_->InsertVirtualTable(real_table); 

          // ---------------------------------------------------------
          // 🧹 打扫战场！将借用的 RDMA 槽位全部还给池子
          // ---------------------------------------------------------
          rdma_mg->Deallocate_Local_RDMA_Slot(send_mr.addr, Message);
          rdma_mg->Deallocate_Local_RDMA_Slot(mr_c.addr, FlushBuffer); 
          rdma_mg->Deallocate_Local_RDMA_Slot(receive_mr.addr, Message);

      } // 离开 lock_guard 作用域，释放 RPC 发送锁！

      // ---------------------------------------------------------
      // 🚨 修复 3：极其重要，绝对不能 delete index_block 和 filter_block
      // 因为它们的所有权已经移交给了 table_rep，析构会由 Table 自动接管！
      // ---------------------------------------------------------
      FlexCompStats::Get().SglAcknowledged(RDMA_Manager::node_id,
          alignment_stats.id(), current_file_num, stats_kv_entries,
          current_regions.size(), current_sstable_size);
      delete current_builder;
      current_regions.clear();
      current_sstable_size = 0;
      last_end_addr = 0;
      
      // 开启下一个新表的循环构建
      if (iter->Valid()) {
        current_file_num = versions_->NewFileNumber();
        current_builder = new TableBuilder_BACS(options_, Compact, shard_target_node_id);
        current_builder->SetBypassRDMA(); 
      }
    }
  }
  delete iter;

  // ---------------------------------------------------------
  // 🏁 循环结束，一次性提交状态机
  // ---------------------------------------------------------
  std::unique_lock<std::mutex> lck_vs(superversion_memlist_mtx); 
  Status s = versions_->LogAndApply(&edit);
  if (s.ok()) {
      InstallSuperVersion();
      // 🌟 核心修复：状态机更新后，立刻精准超度这个旧的虚拟表！
      // 通过读取 edit 里的死亡名单，绝对不会误伤其他正在运行的表。
      for(const auto& iter : *edit.GetDeletedFiles()){
        table_cache_->RetireObsoleteFile(std::get<1>(iter));
      }

  }
  alignment_stats.SetResult(s.ok());
  return s;
}

void DBImpl::NearDataCompaction(Compaction* c) {
  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  // register the memory block from the remote memory
  RDMA_Request* send_pointer;
  ibv_mr send_mr = {};
  ibv_mr mr_c = {};
//  ibv_mr recv_mr_c = {};
  ibv_mr receive_mr = {};
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
  rdma_mg->Allocate_Local_RDMA_Slot(mr_c, Version_edit);
//  rdma_mg->Allocate_Local_RDMA_Slot(recv_mr_c, Version_edit);
  rdma_mg->Allocate_Local_RDMA_Slot(receive_mr, Message);
  std::string serilized_c;
  DEBUG_arg("Compaction decoded, the first input file number is %lu \n", c->inputs_[0][0]->number);
  DEBUG_arg("Compaction decoded, input file level is %d \n", c->level());
  c->EncodeTo(&serilized_c);
  //TODO: remove the code in the bracket.
//  {Compaction cn(&options_);
//  cn.DecodeFrom(Slice(serilized_c), 0);
//  assert(cn.num_input_files(1)<100);}
  assert(serilized_c.size() <= mr_c.length);
  memcpy(mr_c.addr, serilized_c.c_str(), serilized_c.size());
  memset((char*)mr_c.addr + serilized_c.size(), 1, 1);
//  *(void**)((char*)send_mr_c.addr + serilized_c.size()) = recv_mr_c.addr;
//  *(uint32_t*)((char*)send_mr_c.addr + serilized_c.size() + sizeof(receive_mr.addr))\
//      = recv_mr_c.rkey;
//  memset((char*)send_mr_c.addr + serilized_c.size() + \
//             sizeof(receive_mr.addr) + sizeof(receive_mr.rkey), 1, 1);
  send_pointer = (RDMA_Request*)send_mr.addr;
  send_pointer->command = near_data_compaction;
  send_pointer->content.sstCompact.buffer_size = serilized_c.size() + 1;
  send_pointer->buffer = receive_mr.addr;
  send_pointer->rkey = receive_mr.rkey;
  send_pointer->buffer_large = mr_c.addr;
  send_pointer->rkey_large = mr_c.rkey;
  //Todo: modify this.


  uint32_t imm_num = imm_gen->fetch_add(1);
  // avoid imm_num == 0
  if (imm_num == 0){
    imm_num = imm_gen->fetch_add(1);
  }
  send_pointer->imm_num = imm_num;
  // Without persistency we don' need to reply to the remote memory after the compute node
  // got the version edit.
#ifdef WITHPERSISTENCE
  RDMA_Reply* receive_pointer;
  receive_pointer = (RDMA_Reply*)receive_mr.addr;
  //Clear the reply buffer for the polling.
  *receive_pointer = {};
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
#endif
  ibv_wc wc[2] = {};
  if (rdma_mg->post_send_and_poll<RDMA_Request>(
          &send_mr, shard_target_node_id, std::string("main"), wc, 1)) {
    fprintf(stderr, "failed to poll send for remote memory register\n");
    return;
  }
#ifdef WITHPERSISTENCE

  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  if(!rdma_mg->poll_reply_buffer(receive_pointer)) // poll the receive for 2 entires
  {
    printf("Reply buffer is %p", receive_pointer->buffer);
    printf("Received is %d", receive_pointer->received);
    printf("receive structure size is %lu", sizeof(RDMA_Reply));
    exit(0);
  }
#ifndef NDEBUG
  else{
    printf("Reply buffer is %p", receive_pointer->buffer);
    printf("Received is %d", receive_pointer->received);
    printf("receive structure size is %lu", sizeof(RDMA_Reply));
  }
#endif
  void* remote_prt = receive_pointer->buffer;
  void* remote_large_prt = receive_pointer->buffer_large;
  uint32_t remote_rkey = receive_pointer->rkey;
  uint32_t remote_large_rkey = receive_pointer->rkey_large;
#endif



//  volatile uint64_t * polling_size_1 = (uint64_t*)receive_mr.addr;
//  *polling_size_1 = 0;
//  asm volatile ("sfence\n" : : );
//  asm volatile ("lfence\n" : : );
//  asm volatile ("mfence\n" : : );

  // TODO: Clear the large receive buffer before it receive the buffer size, this can be optimized
  //  to only clear the corresponding byte. Besides, if the compaction finished extremely fast,
  // THe polling byte is determined after we receive the buffer size, so we
  // set all the buffer bytes as '\0'
  //TODO: delete the line below. no need to reset the buffer.
//  memset((char*)send_mr_c.addr, 0, send_mr_c.length);


  //RDMA write back was depracated. use an RDMA read from the remote memory could be
  // a better choice.
//  asm volatile ("sfence\n" : : );
//  asm volatile ("lfence\n" : : );
//  asm volatile ("mfence\n" : : );
//  //Note: here multiple threads will RDMA_Write the "main" qp at the same time,
//  // which means the polling result may not belongs to this thread, but it does not
//  // matter in our case because we do not care when will the message arrive at the other side
//  rdma_mg->RDMA_Write(remote_large_prt, remote_large_rkey,
//                      &send_mr_c, serilized_c.size() + 1,
//                      "main", IBV_SEND_SIGNALED,1);


//  size_t counter = 0;
//
//  while (*(uint64_t*)polling_size_1 == 0){
//
//    //TODO: implement compaction pool waiting here, wait up it from the RPC handling thread
//    // if an RDMA with correponding immediate is received.
//    _mm_clflush(polling_size_1);
//    asm volatile ("sfence\n" : : );
//    asm volatile ("lfence\n" : : );
//    asm volatile ("mfence\n" : : );
////    if (counter == 1000){
////      std::fprintf(stderr, "Polling version edit size handler\r");
////      std::fflush(stderr);
////      counter = 0;
////    }
////
////    counter++;
//  }
//
//  size_t buffer_size = *(size_t*)polling_size_1;

  // THe polling byte is determined after we receive the buffer size, so we
  // set all the buffer bytes as '\0'
//  volatile unsigned char* polling_size_2 = (unsigned char*)recv_mr_c.addr + buffer_size - 1;
//  *polling_size_2 = 0;
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  // polling the finishing bit for the file number transmission.
  size_t counter = 0;
  std::unique_lock<std::mutex> lck(*mtx_imme);
  while (imm_num != *imme_data){
    cv_imme->wait(lck);
  }
  size_t buffer_size = *byte_len;
  *byte_len = 0;
  *imme_data = 0;
  assert(*((unsigned char*)mr_c.addr + buffer_size - 1) == 1);
  assert(*imme_data == 0);
  lck.unlock();

//  _mm_clflush(polling_size_2);
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
//  assert(*(unsigned char*)recv_mr_c.addr == 6);
  VersionEdit edit(0);
  edit.DecodeFrom(Slice((char*)mr_c.addr, buffer_size), 0, table_cache_);
#ifndef NDEBUG
  for(auto iter : *edit.GetNewFiles()){
    assert(iter.second->shard_target_node_id == shard_target_node_id);
  }
#endif

//  auto edit_files_vec = edit.GetNewFiles();
//  for (auto iter : *edit_files_vec) {
//    //load the table metadta into table table_cache
//    Iterator* it = table_cache_->NewIterator(ReadOptions(), iter.second);
////    s = it->status();
//    delete it;
//    assert(iter.second->creator_node_id == 1);
//  }
  size_t new_file_size = edit.GetNewFilesNum();
  assert(new_file_size > 0);
  uint64_t file_number_start = versions_->NewFileNumberBatch(new_file_size);
  DEBUG_arg("new file number for end is %lu \n", file_number_start);
  DEBUG_arg("Edit new file number is %lu\n", new_file_size);
  edit.SetFileNumbers(file_number_start);
  {
    std::unique_lock<std::mutex> sv_lck(superversion_memlist_mtx);
    // TODO: remove the version id argument because we no longer need it.
//    std::unique_lock<std::mutex> lck_vs(versionset_mtx, std::defer_lock);

    versions_->LogAndApply(&edit);
    c->ReleaseInputs();
//    lck_vs.unlock();

    InstallSuperVersion();
    write_stall_cv.notify_all();
  }

#ifdef WITHPERSISTENCE
  // Write back file number for the sst persistency.
  uint64_t* file_number_start_send_ptr = static_cast<uint64_t*>(send_mr.addr);
  *file_number_start_send_ptr = file_number_start;
  memset((char*)send_mr.addr + sizeof(uint64_t), 1, 1);
  rdma_mg->RDMA_Write(remote_prt, remote_rkey,
                           &send_mr, sizeof(uint64_t) + 1, "main",
                           IBV_SEND_SIGNALED, 1, shard_target_node_id);

#endif
    for(const auto& iter : *edit.GetDeletedFiles()){
      table_cache_->Evict(std::get<1>(iter), std::get<2>(iter));
    }
    for(const auto& iter : *edit.GetNewFiles()){
//      printf("open compaciton tables2\n");

      Iterator* it = versions_->table_cache_->NewIterator(ReadOptions(), iter.second);
//      assert(it->status());
      delete it;
    }
    // Verify that the table is usable
    //#ifndef NDEBUG
    //      it->SeekToFirst();
    //      size_t counter = 0;
    //      while(it->Valid()){
    //        counter++;
    //        it->Next();
    //      }
    //      assert(counter = Not_drop_counter);
    //#endif

  rdma_mg->Deallocate_Local_RDMA_Slot(send_mr.addr,Message);
  rdma_mg->Deallocate_Local_RDMA_Slot(mr_c.addr,Version_edit);
//  rdma_mg->Deallocate_Local_RDMA_Slot(recv_mr_c.addr,Version_edit);
  rdma_mg->Deallocate_Local_RDMA_Slot(receive_mr.addr,Message);

}
//void DBImpl::Communication_To_Home_Node() {
//  ibv_wc wc[3] = {};
//  env_->rdma_mg->poll_completion(wc, 1, "main", false);
//}
void DBImpl::sync_option_to_remote(uint8_t target_node_id) {
  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  // register the memory block from the remote memory
  RDMA_Request* send_pointer;
  ibv_mr send_mr = {};
  ibv_mr send_mr_ve = {};
  ibv_mr receive_mr = {};
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr_ve, Version_edit);
  rdma_mg->Allocate_Local_RDMA_Slot(receive_mr, Message);
  *(Options*)send_mr_ve.addr = options_;
  memset((char*)send_mr_ve.addr + sizeof(options_), 1, 1);
  send_pointer = (RDMA_Request*)send_mr.addr;
  send_pointer->command = sync_option;
  send_pointer->content.ive.buffer_size = sizeof(options_) + 1;
  send_pointer->buffer = receive_mr.addr;
  send_pointer->rkey = receive_mr.rkey;

  RDMA_Reply* receive_pointer;
  receive_pointer = (RDMA_Reply*)receive_mr.addr;
  //Clear the reply buffer for the sending the request.
  *receive_pointer = {};
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
//  sleep(1);
  ibv_wc wc[2] = {};
  if (rdma_mg->post_send_and_poll<RDMA_Request>(
          &send_mr, target_node_id, std::string("main"), wc, 1)) {
    fprintf(stderr, "failed to poll send for remote memory register\n");
    return;
  }
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  if(!rdma_mg->poll_reply_buffer(receive_pointer)) // poll the receive for 2 entires
  {
    printf("Reply buffer is %p", receive_pointer->buffer);
    printf("Received is %d", receive_pointer->received);
    printf("receive structure size is %lu", sizeof(RDMA_Reply));
    exit(0);
  }
  //Note: here multiple threads will RDMA_Write the "main" qp at the same time,
  // which means the polling result may not belongs to this thread, but it does not
  // matter in our case because we do not care when will the message arrive at the other side.
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  rdma_mg->RDMA_Write(receive_pointer->buffer, receive_pointer->rkey,
                      &send_mr_ve, sizeof(options_) + 1, "main",
                      IBV_SEND_SIGNALED, 1, target_node_id);
  rdma_mg->Deallocate_Local_RDMA_Slot(send_mr.addr,Message);
  rdma_mg->Deallocate_Local_RDMA_Slot(send_mr_ve.addr,Version_edit);
  rdma_mg->Deallocate_Local_RDMA_Slot(receive_mr.addr,Message);
}
void DBImpl::remote_qp_reset(std::string& qp_type, uint8_t target_node_id) {
  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  RDMA_Request* send_pointer;
  char temp_receive[2];
  char temp_send[] = "Q";
  ibv_mr send_mr = {};
//  ibv_mr receive_mr = {};
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
//  rdma_mg->Allocate_Local_RDMA_Slot(receive_mr, Message);
  send_pointer = (RDMA_Request*)send_mr.addr;
  send_pointer->command = qp_reset_;
//  send_pointer->reply_buffer = receive_mr.addr;
//  send_pointer->rkey = receive_mr.rkey;
//  RDMA_Reply* receive_pointer;
//  receive_pointer = (RDMA_Reply*)receive_mr.addr;
  //Clear the reply buffer for the polling.
//  *receive_pointer = {};
  rdma_mg->post_send<RDMA_Request>(&send_mr, 0, qp_type);

  ibv_wc wc[2] = {};
  if (rdma_mg->poll_completion(wc, 1, qp_type, true, 0)){
    fprintf(stderr, "failed to poll send for remote memory register\n");
    return;
  }
  // Use out of bind socket to sync two sides
  rdma_mg->sock_sync_data(rdma_mg->res->sock_map[target_node_id], 1, temp_send,temp_receive);
//  rdma_mg->poll_reply_buffer(receive_pointer);
//  printf("polled reply buffer\n");
  rdma_mg->Deallocate_Local_RDMA_Slot(send_mr.addr,Message);
}
void DBImpl::client_message_polling_and_handling_thread(std::string q_id) {

    ibv_qp* qp;
    int rc = 0;
    //NOte: Re-initialize below is very important because DBImple may be
    // initialize serveral times, every time we need to clear the qp.
    std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;

//    assert(!shutting_down_.load());
    // try to reconnect the qp according to the table_cache in RDMA manager.
    if (q_id == "read_local"){
      assert(false);// Never comes to here
      qp = static_cast<ibv_qp*>(rdma_mg->qp_local_read.at(shard_target_node_id)->Get());
      if (qp == NULL) {
        //if qp not exist create a new qp
        rdma_mg->Remote_Query_Pair_Connection(q_id, shard_target_node_id);
        qp = static_cast<ibv_qp*>(rdma_mg->qp_local_read.at(shard_target_node_id)->Get());
      }else{
        // if the qp has already been existed re initialize the qp to clear the old WRQs.
        assert(rdma_mg->local_read_qp_info.at(shard_target_node_id)->Get() != nullptr);
        //        rdma_mg->modify_qp_to_reset(qp);
        //        rdma_mg->connect_qp(qp, q_id);
      }
    }else if (q_id == "write_local_flush"){
      qp = static_cast<ibv_qp*>(rdma_mg->qp_local_write_flush.at(shard_target_node_id)->Get());
      if (qp == NULL) {
        rdma_mg->Remote_Query_Pair_Connection(q_id, shard_target_node_id);
        qp = static_cast<ibv_qp*>(rdma_mg->qp_local_write_flush.at(shard_target_node_id)->Get());
      }else{
        assert(rdma_mg->local_write_flush_qp_info.at(shard_target_node_id)->Get() != nullptr);
        //        rdma_mg->modify_qp_to_reset(qp);
        //        rdma_mg->connect_qp(qp, q_id);
      }
    }else if (q_id == "write_local_compact"){
      qp = static_cast<ibv_qp*>(rdma_mg->qp_local_write_compact.at(shard_target_node_id)->Get());
      if (qp == NULL) {
        rdma_mg->Remote_Query_Pair_Connection(q_id, shard_target_node_id);
        qp = static_cast<ibv_qp*>(rdma_mg->qp_local_write_compact.at(shard_target_node_id)->Get());
      }else{
        assert(rdma_mg->local_write_compact_qp_info.at(shard_target_node_id)->Get() != nullptr);
        //        rdma_mg->modify_qp_to_reset(qp);
        //        rdma_mg->connect_qp(qp, q_id);
      }
    } else {
      std::shared_lock<std::shared_mutex> l(rdma_mg->qp_cq_map_mutex);

      if (rdma_mg->res->qp_map.find(shard_target_node_id) != rdma_mg->res->qp_map.end()){
//        qp = rdma_mg->res->qp_map.at(q_id);
//        printf("qp number before reset is %d\n", qp->qp_num);
//        assert(rdma_mg->res->qp_main_connection_info.find(q_id)!= rdma_mg->res->qp_main_connection_info.end());
//        l.unlock();
          qp = rdma_mg->res->qp_map.at(shard_target_node_id);
//        rdma_mg->modify_qp_to_reset(qp);
//        rdma_mg->connect_qp(qp, q_id);
//        printf("qp number after reset is %d\n", qp->qp_num);
      }else{
        l.unlock();
        rdma_mg->Remote_Query_Pair_Connection(q_id, shard_target_node_id);
        l.lock();
        qp = rdma_mg->res->qp_map.at(shard_target_node_id);
        l.unlock();
      }

    }

    ibv_mr* recv_mr;
    int buffer_counter;
    //TODO: keep the recv mr in rdma manager so that next time we restart
    // the database we can retrieve from the rdma_mg.
    if (rdma_mg->comm_thread_recv_mrs.find(shard_target_node_id) != rdma_mg->comm_thread_recv_mrs.end()){
      recv_mr = rdma_mg->comm_thread_recv_mrs.at(shard_target_node_id);
      buffer_counter = rdma_mg->comm_thread_buffer.at(shard_target_node_id);
    }else{
      // Some where we need to delete the recv_mr in case of memory leak.
      ibv_mr* recv_mr = new ibv_mr[R_SIZE]();
      for(int i = 0; i<R_SIZE; i++){
        rdma_mg->Allocate_Local_RDMA_Slot(recv_mr[i], Message);
      }

      for(int i = 0; i<R_SIZE; i++) {
        rdma_mg->post_receive<RDMA_Request>(&recv_mr[i], shard_target_node_id, q_id);
      }
      buffer_counter = 0;
      rdma_mg->comm_thread_recv_mrs.insert({shard_target_node_id, recv_mr});
    }
    printf("Start to sync options\n");
    //TODO: Sync option to all the memory servers.
    sync_option_to_remote(shard_target_node_id);
    ibv_wc wc[3] = {};
//    RDMA_Request receive_msg_buf;
    {
      std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
      ++main_comm_thread_ready_num;
      write_stall_cv.notify_one();
    }
    printf("client handling thread\n");
    while (!shutting_down_.load()) {
      // we can only use try_poll... rather than poll_com.. because we need to
      // make sure the shutting down signal can work.
      if(rdma_mg->try_poll_completions(wc, 1, q_id, false,
                                        shard_target_node_id) >0){
        if(wc[0].wc_flags & IBV_WC_WITH_IMM){
          wc[0].imm_data;// use this to find the correct condition variable.
          std::unique_lock<std::mutex> lck(*mtx_imme);
          assert(*imme_data == 0);
          assert(*byte_len == 0);
          *imme_data = wc[0].imm_data;
          *byte_len = wc[0].byte_len;
          cv_imme->notify_all();
          lck.unlock();
          while (*imme_data != 0 || *byte_len != 0 ){
            cv_imme->notify_one();
          }
          rdma_mg->post_receive<RDMA_Request>(&recv_mr[buffer_counter],
                                              shard_target_node_id,
                                              "main");
          // increase the buffer index
          if (buffer_counter== R_SIZE-1 ){
            buffer_counter = 0;
          } else{
            buffer_counter++;
          }
          continue;
        }
        RDMA_Request* receive_msg_buf = new RDMA_Request();
        memcpy(receive_msg_buf, recv_mr[buffer_counter].addr, sizeof(RDMA_Request));
        //        printf("Buffer counter %d has been used!\n", buffer_counter);

        // copy the pointer of receive buf to a new place because
        // it is the same with send buff pointer.
        if (receive_msg_buf->command == install_version_edit) {
          ((RDMA_Request*) recv_mr[buffer_counter].addr)->command = invalid_command_;
          assert(false);
          rdma_mg->post_receive<RDMA_Request>(&recv_mr[buffer_counter],
                                              shard_target_node_id,
                                              "main");
          install_version_edit_handler(receive_msg_buf, q_id);
#ifdef WITHPERSISTENCE
        } else if(receive_msg_buf->command == persist_unpin_) {
          //TODO: implement the persistent unpin dispatch machenism
          rdma_mg->post_receive<RDMA_Request>(&recv_mr[buffer_counter],
                                              shard_target_node_id,
                                              "main");
          auto start = std::chrono::high_resolution_clock::now();
          Arg_for_handler* argforhandler = new Arg_for_handler{.request=receive_msg_buf,.client_ip = "main",.target_node_id=shard_target_node_id};
          BGThreadMetadata* thread_pool_args = new BGThreadMetadata{.db = this, .func_args = argforhandler};
          Unpin_bg_pool_.Schedule(&DBImpl::SSTable_Unpin_Dispatch, thread_pool_args);
          auto stop = std::chrono::high_resolution_clock::now();
          auto duration = std::chrono::duration_cast<std::chrono::microseconds>(stop - start);
          printf("unpin for %lu files time elapse is %ld",
                 (receive_msg_buf->content.psu.buffer_size-1)/sizeof(uint64_t),
                 duration.count());
#endif
        } else {
          printf("corrupt message from client.");
          break;
        }
        // increase the buffer index
        if (buffer_counter== R_SIZE-1 ){
          buffer_counter = 0;
        } else{
          buffer_counter++;
        }
      }
//        rdma_mg->poll_completion(wc, 1, q_id, false);


    }

//    remote_qp_reset(q_id);
    rdma_mg->comm_thread_buffer.insert({shard_target_node_id, buffer_counter});
//    sleep(1);
//    for (int i = 0; i < R_SIZE; ++i) {
//      rdma_mg->Deallocate_Local_RDMA_Slot(recv_mr[i].addr, Message);
//    }
}
void DBImpl::WaitForComputeMessageHandlingThread(uint8_t target_memory_id,
                                                    uint8_t shard_id_) {
  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  assert(target_memory_id == 2*(shard_id_%rdma_mg->memory_nodes.size()));
  shard_target_node_id = target_memory_id;
  shard_id = shard_id_;

  mtx_imme = rdma_mg->mtx_imme_map.at(shard_target_node_id);
  imm_gen = rdma_mg->imm_gen_map.at(shard_target_node_id);
  imme_data = rdma_mg->imme_data_map.at(shard_target_node_id);
  byte_len = rdma_mg->byte_len_map.at(shard_target_node_id);
  cv_imme = rdma_mg->cv_imme_map.at(shard_target_node_id);

  while(rdma_mg->RPC_handler_thread_ready_num.load() != rdma_mg->memory_nodes.size());

  if (RDMA_Manager::node_id == 1 && shard_id == 0){
    // every memory ndoe only get synced option one time from compute node 1
    for (int i = 0; i <  rdma_mg->memory_nodes.size(); ++i) {
      sync_option_to_remote(2*i);
    }

  }
//  main_comm_threads.emplace_back(
//      &DBImpl::client_message_polling_and_handling_thread, this, "main");
  Unpin_bg_pool_.SetBackgroundThreads(1);
}
//void DBImpl::Wait_for_client_message_hanlding_setup() {
//  {
//    std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
//    while (RPC_handler_thread_ready_num == 0) {
//      printf("Start to sleep\n");
//      write_stall_cv.wait(lck);
//      printf("Waked up\n");
//    }
//  }
//  Unpin_bg_pool_.SetBackgroundThreads(1);
//
//}
void DBImpl::Edit_sync_to_remote(VersionEdit* edit, uint8_t target_node_id) {
  //  std::unique_lock<std::shared_mutex> l(main_qp_mutex);
//  auto start = std::chrono::high_resolution_clock::now();
  std::shared_ptr<RDMA_Manager> rdma_mg = env_->rdma_mg;
  // register the memory block from the remote memory
  RDMA_Request* send_pointer;
  ibv_mr send_mr = {};
  ibv_mr send_mr_ve = {};

  ibv_mr receive_mr = {};
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr_ve, Version_edit);

  rdma_mg->Allocate_Local_RDMA_Slot(receive_mr, Message);
//  auto end = std::chrono::high_resolution_clock::now();
//  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
//  printf("Sync version edit time elapse part 1 allocation: %ld us \n", duration.count());
//  start = std::chrono::high_resolution_clock::now();
  std::string serilized_ve;
  // Check this buffer reservation.
//  serilized_ve.reserve(10000);
  edit->EncodeTo(&serilized_ve);
  assert(serilized_ve.size() <= send_mr_ve.length);
//  end = std::chrono::high_resolution_clock::now();
//  duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
//  printf("Sync version edit time elapse: %ld us part 2 serialization\n", duration.count());
//  start = std::chrono::high_resolution_clock::now();
  memcpy(send_mr_ve.addr, serilized_ve.c_str(), serilized_ve.size());

  memset((char*)send_mr_ve.addr + serilized_ve.size(), 1, 1);

  send_pointer = (RDMA_Request*)send_mr.addr;
  send_pointer->command = install_version_edit;
  send_pointer->content.ive.buffer_size = serilized_ve.size() + 1;
  send_pointer->buffer = receive_mr.addr;
  send_pointer->rkey = receive_mr.rkey;
  send_pointer->imm_num = 0;
  RDMA_Reply* receive_pointer;
  receive_pointer = (RDMA_Reply*)receive_mr.addr;
  //Clear the reply buffer for the polling.
  *receive_pointer = {};
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
//  end = std::chrono::high_resolution_clock::now();
//  duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
//  printf("Sync version edit time elapse: %ld us part 3 memcopy and WR post\n", duration.count());
//  start = std::chrono::high_resolution_clock::now();

  //TODO: we need to lock the whole version edit process. The memory server need to have
  // a reply to let the compute node release the lock to make sure that the compute and
  // memory node has the same sequence of version edit.
  // The difference sequence of version edit may trigger big problem (system crash), if
  // the new version edit delete a file which has not been installed by the old edit yet,
  // because the old version edit is lagged because of RDMA or cpu schedule.
  // For now it is ok.
//  version_mtx->unlock();

  ibv_wc wc[2] = {};
  if (rdma_mg->post_send_and_poll<RDMA_Request>(
          &send_mr, target_node_id, std::string("main"), wc, 1)) {
    fprintf(stderr, "failed to poll send for edit version edit sync\n");
    return;
  }
//  end = std::chrono::high_resolution_clock::now();
//  duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
//  printf("Sync version edit time elapse: %ld us part 4 mutex unlock\n", duration.count());
//  start = std::chrono::high_resolution_clock::now();
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  if(!rdma_mg->poll_reply_buffer(receive_pointer)) // poll the receive for 2 entires
  {
    printf("Reply buffer is %p", receive_pointer->buffer);
    printf("Received is %d", receive_pointer->received);
    printf("receive structure size is %lu", sizeof(RDMA_Reply));
    exit(0);
  }
//  end = std::chrono::high_resolution_clock::now();
//  duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
//  printf("Sync version edit time elapse: %ld us part 5 receive the reply\n", duration.count());

  //Note: here multiple threads will RDMA_Write the "main" qp at the same time,
  // which means the polling result may not belongs to this thread, but it does not
  // matter in our case because we do not care when will the message arrive at the other side.
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  rdma_mg->RDMA_Write(receive_pointer->buffer, receive_pointer->rkey,
                      &send_mr_ve, serilized_ve.size() + 1, "main",
                      IBV_SEND_SIGNALED, 1, shard_target_node_id);
  //TODO: implement a wait function for the received bit. THe problem is when to
  // reset the buffer to zero (we may need different buffer for the compaction reply)
  // and how to make sure that the reply will wake up this waiting thread. The
  // signal may comes befoer the thread go to sleep.
  //
//  start = std::chrono::high_resolution_clock::now();
  rdma_mg->Deallocate_Local_RDMA_Slot(send_mr.addr,Message);
  rdma_mg->Deallocate_Local_RDMA_Slot(send_mr_ve.addr,Version_edit);
  rdma_mg->Deallocate_Local_RDMA_Slot(receive_mr.addr,Message);
//  end = std::chrono::high_resolution_clock::now();
//  duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
//  printf("Sync version edit time elapse: %ld us part 6 Deallocation \n", duration.count());

}
void DBImpl::install_version_edit_handler(RDMA_Request* request,
                                          std::string client_ip) {

  auto rdma_mg = env_->rdma_mg;
  if (request->content.ive.trival){
//    std::unique_lock<std::mutex> lck(versionset_mtx);
    DEBUG("install trival version\n");
    auto f = versions_->current()->FindFileByNumber(request->content.ive.level, request->content.ive.file_number,
                                   request->content.ive.node_id);
//    lck.unlock();
    VersionEdit edit(0);
    edit.RemoveFile(request->content.ive.level, f->number, f->creator_node_id);
    edit.AddFile(request->content.ive.level + 1, f);
    f->level = f->level +1;
    {
      //first superversion then version set.
      std::unique_lock<std::mutex> l(superversion_memlist_mtx);
      {
//        std::unique_lock<std::mutex> l1(versionset_mtx, std::defer_lock);
        versions_->LogAndApply(&edit);
      }


#ifndef NDEBUG
      printf("version edit decoded level is %d file number is %zu\n", edit.compactlevel(), edit.GetNewFilesNum() );
#endif

      InstallSuperVersion();
    }


  }else{
    uint8_t check_byte = request->content.ive.check_byte;
    ibv_mr send_mr;
    rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
    RDMA_Reply* send_pointer = (RDMA_Reply*)send_mr.addr;
    send_pointer->content.ive = {};
    ibv_mr edit_recv_mr;
    rdma_mg->Allocate_Local_RDMA_Slot(edit_recv_mr, Version_edit);
    send_pointer->buffer = edit_recv_mr.addr;
    send_pointer->rkey = edit_recv_mr.rkey;
    send_pointer->received = true;
    //TODO: how to check whether the version edit message is ready, we need to know the size of the
    // version edit in the first REQUEST from compute node.
    volatile char* polling_byte = (char*)edit_recv_mr.addr + request->content.ive.buffer_size - 1;
    memset((void*)polling_byte, 0, 1);
    for (int i = 0; i < 100; ++i) {
      if(*polling_byte != 0){
        printf("polling byte error");
        assert(false);
      }
    }
    asm volatile ("sfence\n" : : );
    asm volatile ("lfence\n" : : );
    asm volatile ("mfence\n" : : );
    rdma_mg->RDMA_Write(request->buffer, request->rkey, &send_mr,
                        sizeof(RDMA_Reply), std::move(client_ip),
                        IBV_SEND_SIGNALED, 1, shard_target_node_id);
    DEBUG_arg("install non-trival version, version id is %lu\n", request->content.ive.version_id);
    size_t counter = 0;
    while (*(unsigned char*)polling_byte != check_byte){
      _mm_clflush(polling_byte);
      asm volatile ("sfence\n" : : );
      asm volatile ("lfence\n" : : );
      asm volatile ("mfence\n" : : );
      std::fprintf(stderr, "Polling install version handler\r");
      std::fflush(stderr);
      counter++;
    }
    asm volatile ("sfence\n" : : );
    asm volatile ("lfence\n" : : );
    asm volatile ("mfence\n" : : );
//    assert()
#ifndef NDEBUG
    printf("Get the printed result after %zu iteration, received %d, checkbyte is %d\n", counter, send_pointer->received, check_byte);
#endif
    VersionEdit version_edit(0);
    version_edit.DecodeFrom(
        Slice((char*)edit_recv_mr.addr, request->content.ive.buffer_size), 0,
        table_cache_);
//    printf("Marker 1\n");
    std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
//    printf("Marker 2\n");
//    std::unique_lock<std::mutex> lck1(versionset_mtx, std::defer_lock);
    versions_->LogAndApply(&version_edit);
//    lck1.unlock();
#ifndef NDEBUG
    printf("version edit decoded level is %d file number is %zu\n", version_edit.compactlevel(), version_edit.GetNewFilesNum());
#endif

    InstallSuperVersion();
    lck.unlock();
    write_stall_cv.notify_all();
    rdma_mg->Deallocate_Local_RDMA_Slot(send_mr.addr, Message);
    rdma_mg->Deallocate_Local_RDMA_Slot(edit_recv_mr.addr, Version_edit);
  }
  delete request;
}
#ifdef WITHPERSISTENCE
void DBImpl::SSTable_Unpin_Dispatch(void* thread_args) {
  BGThreadMetadata* p = static_cast<BGThreadMetadata*>(thread_args);
  ((DBImpl*)p->db)->persistence_unpin_handler(p->func_args);
  delete static_cast<BGThreadMetadata*>(thread_args);
}
void DBImpl::persistence_unpin_handler(void* arg) {
  RDMA_Request* request = ((Arg_for_handler*)arg)->request;
  std::string client_ip = ((Arg_for_handler*)arg)->client_ip;
  uint8_t target_node_id = ((Arg_for_handler*)arg)->target_node_id;
  auto rdma_mg = env_->rdma_mg;
  ibv_mr send_mr;
  rdma_mg->Allocate_Local_RDMA_Slot(send_mr, Message);
  RDMA_Reply* send_pointer = (RDMA_Reply*)send_mr.addr;
//  send_pointer->content.ive = {};
  ibv_mr file_number_recv_mr;
  rdma_mg->Allocate_Local_RDMA_Slot(file_number_recv_mr, Version_edit);
  send_pointer->buffer_large = file_number_recv_mr.addr;
  send_pointer->rkey_large = file_number_recv_mr.rkey;
  send_pointer->received = true;
  //TODO: how to check whether the version edit message is ready, we need to know the size of the
  // version edit in the first REQUEST from compute node.
  volatile char* polling_byte = (char*)file_number_recv_mr.addr + request->content.psu.buffer_size - 1;
  memset((void*)polling_byte, 0, 1);
  for (int i = 0; i < 100; ++i) {
    if(*polling_byte != 0){
      printf("polling byte error");
      assert(false);
    }
  }
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  rdma_mg->RDMA_Write(request->buffer, request->rkey,
                      &send_mr, sizeof(RDMA_Reply),std::move(client_ip), IBV_SEND_SIGNALED,1, target_node_id);
  size_t counter = 0;
  while (*(unsigned char*)polling_byte != 1){
    _mm_clflush(polling_byte);
    asm volatile ("sfence\n" : : );
    asm volatile ("lfence\n" : : );
    asm volatile ("mfence\n" : : );
    std::fprintf(stderr, "Polling install version handler\r");
    std::fflush(stderr);
    counter++;
  }
  asm volatile ("sfence\n" : : );
  asm volatile ("lfence\n" : : );
  asm volatile ("mfence\n" : : );
  uint64_t* arr_ptr = (uint64_t*)file_number_recv_mr.addr;
  uint32_t size = (request->content.psu.buffer_size - 1)/sizeof(uint64_t);
  assert((request->content.psu.buffer_size - 1)%sizeof(uint64_t) == 0);
  DEBUG_arg("Persistent unpin id is %d", request->content.psu.id);
  versions_->Persistency_unpin(arr_ptr, size);
  delete request;
}
#endif
void DBImpl::ResetThreadLocalSuperVersions() {
  autovector<void*> sv_ptrs;
  // If there the default pointer for local_sv_ s are nullptr
  local_sv_->Scrape(&sv_ptrs, SuperVersion::kSVObsolete);
  for (auto ptr : sv_ptrs) {
    assert(ptr);
    if (ptr == SuperVersion::kSVInUse || ptr == nullptr) {
      continue;
    }
    auto sv = static_cast<SuperVersion*>(ptr);
    bool was_last_ref __attribute__((__unused__));
    was_last_ref = sv->Unref();
    // sv couldn't have been the last reference because
    // ResetThreadLocalSuperVersions() is called before
    // unref'ing super_version_.
    assert(!was_last_ref);
  }
}

//void DBImpl::InstallSuperVersion() {
//    SuperVersion* old = super_version;
//  super_version.store(new SuperVersion(mem_,imm_.current(), versions_->current()));
//  super_version.load()->Ref();
//#ifndef NDEBUG
//  if (super_version.load()->mem == nullptr){
//    MemTable* mem = mem_.load();
//  }
//#endif
//  if (old != nullptr){
//    old->Unref();//First replace the superverison then Unref().
//  }else{
//    DEBUG("Check not Unref\n");
//  }
//}

Status DBImpl::DoIndexMergeWithSubcompaction(CompactionState* compact) {
  FlexCompStatsOperation metadata_stats(FlexCompStats::Operation::MetadataMerge,
      RDMA_Manager::node_id, 0, compact->compaction->level());

  Compaction* c = compact->compaction;

  // 1. 选取第一个 sub_level（而不是第一个文件）作为切分基准
  std::shared_ptr<RemoteMemTableMetaData> first_file = nullptr;
  std::vector<std::shared_ptr<RemoteMemTableMetaData>> partition_files;
  uint64_t partition_total_size = 0;
  if (c->num_input_files(0) > 0) {
    first_file = c->input(0, 0);
  } else if (c->num_input_files(1) > 0) {
    first_file = c->input(1, 0);
  }

  if (first_file != nullptr) {
    const int source_level = c->num_input_files(0) > 0 ? c->level() : (c->level() + 1);
    const uint64_t target_sub_level_id = first_file->sub_level_id;

    if (target_sub_level_id != 0) {
      Version* current = versions_->current();
      if (current != nullptr) {
        current->Ref(0);

        if (source_level >= 0 && source_level < config::kNumLevels) {
          const auto& run_groups = current->tiering_runs_[source_level];
          for (const auto& run : run_groups) {
            if (run.is_indep || run.files.empty()) {
              continue;
            }
            if (run.files[0]->sub_level_id != target_sub_level_id) {
              continue;
            }
            partition_files = run.files;
            break;
          }
        }

        current->Unref(0);
      }

      // 兜底：如果当前 Version 里没找到，就直接在 compaction inputs 中按 sub_level_id 收集
      if (partition_files.empty()) {
        for (int which = 0; which < 2; ++which) {
          const int current_level = c->level() + which;
          if (current_level != source_level) {
            continue;
          }
          for (int i = 0; i < c->num_input_files(which); ++i) {
            const auto& f = c->input(which, i);
            if (f != nullptr && f->sub_level_id == target_sub_level_id) {
              partition_files.push_back(f);
            }
          }
        }

        std::sort(partition_files.begin(), partition_files.end(),
                  [this](const std::shared_ptr<RemoteMemTableMetaData>& a,
                         const std::shared_ptr<RemoteMemTableMetaData>& b) {
                    return internal_comparator_.Compare(a->smallest, b->smallest) < 0;
                  });
      }
    }

    // sub_level_id == 0 代表独立文件，不属于一个可串联扫描的 run，退回单文件切分
    if (partition_files.empty()) {
      partition_files.push_back(first_file);
    }

    for (const auto& f : partition_files) {
      if (f != nullptr) {
        partition_total_size += f->file_size;
      }
    }
  }

  std::vector<std::string> exact_boundaries_str;
  size_t target_threads = options_.MaxSubcompaction;
  target_threads = std::max((size_t)1, target_threads);

  // 2. 以整个 sub_level/run 的索引分布来切分边界
  if (!partition_files.empty() && target_threads > 1) {
    size_t total_index_entries = 0;
    for (const auto& f : partition_files) {
      if (f == nullptr) {
        continue;
      }
      Iterator* index_iter = table_cache_->NewIndexIterator(ReadOptions(), f, nullptr);
      if (index_iter && index_iter->status().ok()) {
        for (index_iter->SeekToFirst(); index_iter->Valid(); index_iter->Next()) {
          total_index_entries++;
        }
      }
      if (index_iter) {
        delete index_iter;
      }
    }

    size_t step_size = total_index_entries / target_threads;
    if (step_size == 0) {
      step_size = 1;
    }

    size_t next_boundary_index = step_size;
    size_t seen_entries = 0;
    for (const auto& f : partition_files) {
      if (f == nullptr || exact_boundaries_str.size() >= target_threads - 1) {
        continue;
      }
      Iterator* index_iter = table_cache_->NewIndexIterator(ReadOptions(), f, nullptr);
      if (index_iter && index_iter->status().ok()) {
        for (index_iter->SeekToFirst();
             index_iter->Valid() && exact_boundaries_str.size() < target_threads - 1;
             index_iter->Next()) {
          ++seen_entries;
          if (seen_entries >= next_boundary_index) {
            exact_boundaries_str.push_back(index_iter->key().ToString());
            next_boundary_index += step_size;
          }
        }
      }
      if (index_iter) {
        delete index_iter;
      }
    }
  }

  // 3. 组装最终任务分片 (安全转换 String 为 Slice)
  compact->sub_compact_states.clear();
  std::vector<Slice> slice_boundaries;
  slice_boundaries.reserve(exact_boundaries_str.size());
  for (const auto& str : exact_boundaries_str) {
    slice_boundaries.emplace_back(str);
  }

  for (size_t i = 0; i <= slice_boundaries.size(); i++) {
    Slice* start = i == 0 ? nullptr : &slice_boundaries[i - 1];
    Slice* end = i == slice_boundaries.size() ? nullptr : &slice_boundaries[i];

    uint64_t estimated_size = partition_total_size > 0 ? partition_total_size / target_threads : 0;
    compact->sub_compact_states.emplace_back(c, start, end, estimated_size);
  }

  const size_t num_threads = compact->sub_compact_states.size();
  // printf("🎯 [Precision Split] Sampled %zu exact boundaries from File #%lu. Executing %zu Threads.\n", 
  //         exact_boundaries_str.size(), first_file ? first_file->number : 0, num_threads);
  // 4. 后续并行逻辑保持不变...
  const uint64_t start_micros = env_->NowMicros();
  std::vector<port::Thread> thread_pool;
  thread_pool.reserve(num_threads - 1);
  for (size_t i = 1; i < num_threads; i++) {
    thread_pool.emplace_back(&DBImpl::ProcessIndexCompaction, this,
                             &compact->sub_compact_states[i]);
  }

  ProcessIndexCompaction(&compact->sub_compact_states[0]);

  // 探针 2.1：检查是不是等子线程回家卡死了
  // printf("⏳ [Master BG] Master thread waiting for %zu sub-threads to join...\n", thread_pool.size());
  for (auto& thread : thread_pool) {
    thread.join();
  }
  // printf("✅ [Master BG] All sub-threads joined successfully!\n");
  // 5. 统计与应用结果
  CompactionStats stats;
  stats.micros = env_->NowMicros() - start_micros;
  for (int which = 0; which < 2; which++) {
    for (int i = 0; i < compact->compaction->num_input_files(which); i++) {
      stats.bytes_read += compact->compaction->input(which, i)->file_size;
    }
  }
  // 注意：这里计算 bytes_written 时也要小心结构体成员名
  for (const auto& state : compact->sub_compact_states) {
    for (const auto& out : state.outputs) {
      stats.bytes_written += out.file_size;
    }
  }

  // 探针 2.2：检查是不是在抢全局大锁时被前台/其他后台彻底卡死
  // printf("🔒 [Master BG] Trying to lock superversion_memlist_mtx to install results...\n");
  Status status;
  {
    std::unique_lock<std::mutex> l(superversion_memlist_mtx, std::defer_lock);
    // printf("🔓 [Master BG] Lock acquired! Installing Compaction Results...\n");
    
    status = InstallCompactionResults(compact, &l);
    InstallSuperVersion();
    // printf("🌟 [Master BG] Version Installed successfully!\n");
  }

  // 6. 清理 Cache 并为新生成的表打上 Run ID (家族钢印)
  if (status.ok()) {
    // 驱逐被删除的旧表 Cache
    for(const auto& iter : *compact->compaction->edit()->GetDeletedFiles()){
      table_cache_->RetireObsoleteFile(std::get<1>(iter));
    }
    
    // 给新生成的表统一分配 sub_level_id，标记它们属于同一个 Tiering Run
    if (compact->compaction->edit()->GetNewFiles() != nullptr) {
      uint64_t current_run_id = versions_->NewFileNumber(); 
      for (const auto& iter : *compact->compaction->edit()->GetNewFiles()) {
        auto meta = iter.second;
        meta->sub_level_id = current_run_id; 
      }
      
      // 🚨 极其关键：删除了在这里收集 group_task_files 并触发 BGBatchAlignmentWrapper 的代码！
      // 一切对齐调度，全部交还给 MaybeScheduleFlushOrCompaction 统一决策！
    }
  }

  if (!status.ok()) RecordBackgroundError(status);
  write_stall_cv.notify_all();
  metadata_stats.SetResult(status.ok());
  return status;
}


void DBImpl::BGBatchAlignmentWrapper(void* arg) {
    AlignmentGroupTaskArgs* task = reinterpret_cast<AlignmentGroupTaskArgs*>(arg);
    
    // 🌟 核心防御机制：在真正的后台逻辑执行前，抢先霸占这组表！
    // 这样在前台或别的 Compaction 试图抓取它们时，就会因为 UnderCompaction == true 而跳过
    for (auto& meta : task->group_metas) {
        meta->UnderCompaction = true; 
    }

    // 移交给真正的后台执行者
    task->db->DoBatchBackgroundAlignment(task->level, task->group_metas);
    
    
    // 清理任务参数对象，防止内存泄漏
    delete task;
}

void DBImpl::DoBatchBackgroundAlignment(int level, const std::vector<std::shared_ptr<RemoteMemTableMetaData>>& group_metas) {
    // std::cout << "\n📦 [CN] Env BG-Thread starting Batch DataAlignment for " 
    //           << group_metas.size() << " tables..." << std::endl;

    for (const auto& meta : group_metas) {
        Cache::Handle* handle = nullptr;
        
        // 🌟 在后台线程中安全获取 Table 句柄
        Table* virtual_table = table_cache_->GetTableAndHandle(meta, &handle);

        if (virtual_table != nullptr) {
            // 注意：确认这里你们用的是 shard_target_node_id 还是 creator_node_id
            uint8_t target_node_id = meta->shard_target_node_id; 
            
            // 直接复用单表对齐函数
            Status align_status = DataAlignment(virtual_table, target_node_id);
            
            if (!align_status.ok()) {
                std::cout << "❌ [CN] Async DataAlignment Error for Table " << meta->number 
                          << ": " << align_status.ToString() << std::endl;
            }

            // 释放缓存句柄
            table_cache_->ReleaseHandle(handle);
        } else {
            // std::cout << "⚠️ [CN] Async DataAlignment Skipped: Could not get handle for Table " 
            //           << meta->number << std::endl;
        }
    }

    // ---------------------------------------------------------
    // 🏁 2. 批处理结束，统一打扫战场！
    // ---------------------------------------------------------
    {
        // 加锁保护对 meta 状态的修改
        // std::lock_guard<std::mutex> lock(superversion_memlist_mtx);
        
        // 🔓 A. 释放文件锁 (哪怕文件已经被废弃了，置为 false 也没有副作用)
        for (auto& meta : group_metas) {
            meta->UnderCompaction = false;
        }
        
        // 🚨 删除了 current->in_progress[level].clear(); 
        // 因为统一调度器下，DataAlignment 不再向 in_progress 里占坑了！
    }

    // 🔓 B. 释放全局层级锁！（核心替换）
    // 放在锁外即可（因为是 atomic）。释放后，这层再次对 IndexMerge 和 Alignment 开放！
    versions_->level_is_locked_[level].store(false, std::memory_order_release);

    RemoveObsoleteFiles();
    // 3. 唤醒可能正在苦苦等待的调度器
    MaybeScheduleFlushOrCompaction();
    // std::cout << "🎉 [CN] Env BG-Thread Batch DataAlignment finished!" << std::endl;
}

Status DBImpl::DoCompactionWorkWithSubcompaction(CompactionState* compact) {
  std::cout << "wrong DBImpl::DoCompactionWorkWithSubcompaction!!!" << std::endl;
  Compaction* c = compact->compaction;
  c->GenSubcompactionBoundaries();
  auto boundaries = c->GetBoundaries();
  auto sizes = c->GetSizes();
  assert(boundaries->size() == sizes->size() - 1);
//  int subcompaction_num = std::min((int)c->GetBoundariesNum(), config::MaxSubcompaction);
  if (boundaries->size()<=options_.MaxSubcompaction){
    for (size_t i = 0; i <= boundaries->size(); i++) {
      Slice* start = i == 0 ? nullptr : &(*boundaries)[i - 1];
      Slice* end = i == boundaries->size() ? nullptr : &(*boundaries)[i];
      compact->sub_compact_states.emplace_back(c, start, end, (*sizes)[i]);
    }
  }else{
    //Get output level total file size.
    uint64_t sum = c->GetFileSizesForLevel(1);
    std::list<int> small_files{};
    for (int i=0; i< sizes->size(); i++) {
      if ((*sizes)[i] <= options_.max_file_size/4)
        small_files.push_back(i);
    }
    int big_files_num = boundaries->size() - small_files.size();
    int files_per_subcompaction = big_files_num/options_.MaxSubcompaction + 1;//Due to interger round down, we need add 1.
    double mean = sum * 1.0 / options_.MaxSubcompaction;
    for (size_t i = 0; i <= boundaries->size(); i++) {
      size_t range_size = (*sizes)[i];
      Slice* start = i == 0 ? nullptr : &(*boundaries)[i - 1];
      int files_counter = range_size <= options_.max_file_size/4 ? 0 : 1;// count this file.
      // TODO(Ruihong) make a better strategy to group the boundaries.
      //Version 1
//      while (i!=boundaries->size() && range_size < mean &&
//             range_size + (*sizes)[i+1] <= mean + 3*options_.max_file_size/4){
//        i++;
//        range_size += (*sizes)[i];
//      }
      //Version 2
      while (i!=boundaries->size() &&
             (files_counter<files_per_subcompaction ||(*sizes)[i+1] <= options_.max_file_size/4)){
        i++;
        size_t this_file_size = (*sizes)[i];
        range_size += this_file_size;
        // Only increase the file counter when add big file.
        if (this_file_size >= options_.max_file_size/4)
          files_counter++;
      }
      Slice* end = i == boundaries->size() ? nullptr : &(*boundaries)[i];
      compact->sub_compact_states.emplace_back(c, start, end, range_size);
    }

  }
  printf("Subcompaction number is %zu", compact->sub_compact_states.size());
  const size_t num_threads = compact->sub_compact_states.size();
  assert(num_threads > 0);
  const uint64_t start_micros = env_->NowMicros();

  // Launch a thread for each of subcompactions 1...num_threads-1
  std::vector<port::Thread> thread_pool;
  thread_pool.reserve(num_threads - 1);
  for (size_t i = 1; i < compact->sub_compact_states.size(); i++) {
    thread_pool.emplace_back(&DBImpl::ProcessKeyValueCompaction, this,
                             &compact->sub_compact_states[i]);
  }

  // Always schedule the first subcompaction (whether or not there are also
  // others) in the current thread to be efficient with resources
  ProcessKeyValueCompaction(&compact->sub_compact_states[0]);
  for (auto& thread : thread_pool) {
    thread.join();
  }
  CompactionStats stats;
  stats.micros = env_->NowMicros() - start_micros;
  for (int which = 0; which < 2; which++) {
    for (int i = 0; i < compact->compaction->num_input_files(which); i++) {
      stats.bytes_read += compact->compaction->input(which, i)->file_size;
    }
  }
  for (auto iter : compact->sub_compact_states) {
    for (size_t i = 0; i < iter.outputs.size(); i++) {
      stats.bytes_written += iter.outputs[i].file_size;
    }
  }

// TODO: we can remove this lock.


  Status status;
  {
    std::unique_lock<std::mutex> l(superversion_memlist_mtx, std::defer_lock);
    status = InstallCompactionResults(compact, &l);
    InstallSuperVersion();
  }

  if (status.ok()) {
    for(const auto& iter : *compact->compaction->edit()->GetDeletedFiles()){
      table_cache_->Evict(std::get<1>(iter), std::get<2>(iter));
    }
    for(const auto& iter : *compact->compaction->edit()->GetNewFiles()){
      Iterator* it = versions_->table_cache_->NewIterator(ReadOptions(), iter.second);
      status = it->status();
      delete it;
    }
    // Verify that the table is usable
    //#ifndef NDEBUG
    //      it->SeekToFirst();
    //      size_t counter = 0;
    //      while(it->Valid()){
    //        counter++;
    //        it->Next();
    //      }
    //      assert(counter = Not_drop_counter);
    //#endif
  }

  if (!status.ok()) {
    RecordBackgroundError(status);
  }
  VersionSet::LevelSummaryStorage tmp;
  Log(options_.info_log, "compacted to: %s", versions_->LevelSummary(&tmp));
  // NOtifying all the waiting threads.
  write_stall_cv.notify_all();
  return status;
}

void DBImpl::ProcessIndexCompaction(SubcompactionState* sub_compact){
  assert(sub_compact->builder == nullptr);
  //Start and End are userkeys.
  Slice* start = sub_compact->start;
  Slice* end = sub_compact->end;
  if (snapshots_.empty()) {
    sub_compact->smallest_snapshot = versions_->LastSequence();
  } else {
    sub_compact->smallest_snapshot = snapshots_.oldest()->sequence_number();
  }

  Iterator* input = versions_->MakeIndexIterator(sub_compact->compaction);

  // Release mutex while we're actually doing the compaction work
  //  undefine_mutex.Unlock();
  if (start != nullptr) {
    InternalKey start_internal(*start, kMaxSequenceNumber, kValueTypeForSeek);
    //tofix(ruihong): too much data copy for the seek here!
    input->Seek(start_internal.Encode());
    // The sstable range is (start, end]
    input->Next();
  } else {
    input->SeekToFirst();
  }
#ifndef NDEBUG
  int Not_drop_counter = 0;
  int number_of_key = 0;
#endif
  Status status;
  // TODO: try to create two ikey for parsed key, they can in turn represent the current user key
  //  and former one, which can save the data copy overhead.
  ParsedInternalKey ikey;
  std::string current_user_key;
  bool has_current_user_key = false;
  SequenceNumber last_sequence_for_key = kMaxSequenceNumber;
  Slice key;
  assert(input->Valid());

  // 🌟 物理跳转(Scan 退化)统计指标
  uint64_t current_jump_count = 0;
  uint64_t last_file_num = 0; 

  while (input->Valid() && !shutting_down_.load(std::memory_order_acquire)) {
    key = input->key();

    bool drop = false;
    if (!ParseInternalKey(key, &ikey)) {
      // Do not hide error keys
      current_user_key.clear();
      has_current_user_key = false;
      last_sequence_for_key = kMaxSequenceNumber;
    } else {
      if (!has_current_user_key ||
          user_comparator()->Compare(ikey.user_key, Slice(current_user_key)) !=
          0) {
        // First occurrence of this user key
        current_user_key.assign(ikey.user_key.data(), ikey.user_key.size());
        has_current_user_key = true;
        last_sequence_for_key = kMaxSequenceNumber;
      }

      if (last_sequence_for_key <= sub_compact->smallest_snapshot) {
        // Hidden by an newer entry for same user key
        drop = true;  // (A)
      }

      last_sequence_for_key = ikey.sequence;
    }
#ifndef NDEBUG
    number_of_key++;
#endif
    if (!drop) {
      // Open output file if necessary
      if (sub_compact->builder == nullptr) {
        status = OpenCompactionOutputFile(sub_compact);
        if (!status.ok()) {
          break;
        }
      }
      if (sub_compact->builder->NumEntries() == 0) {
        sub_compact->current_output()->smallest.DecodeFrom(key);
      }
#ifndef NDEBUG
      Not_drop_counter++;
#endif

      // -----------------------------------------------------------------
      // 🌟 解析 combined_offset，提取底层的 file_num，统计物理跳转
      // -----------------------------------------------------------------
      BlockHandle handle;
      Slice handle_input = input->value();
      Status s = handle.DecodeFrom(&handle_input);
      
      if (s.ok()) {
        uint64_t combined_offset = handle.offset();
        uint64_t current_file_num = combined_offset >> 32;

        if (last_file_num != 0 && current_file_num != last_file_num) {
          current_jump_count++;
        }
        last_file_num = current_file_num;
      }

      sub_compact->builder->AddIndex(key, input->value());
    }

    if (end != nullptr &&
        user_comparator()->Compare(ExtractUserKey(key), *end) >= 0) {
      break;
    }
    input->Next();
  }

#ifndef NDEBUG
  printf("For compaction, Total number of key touched is %d, KV left is %d\n", number_of_key,
         Not_drop_counter);
#endif

  if (status.ok() && shutting_down_.load(std::memory_order_acquire)) {
    status = Status::IOError("Deleting DB during compaction");
  }
  if (status.ok() && sub_compact->builder != nullptr) {
    sub_compact->current_output()->largest.DecodeFrom(key);// The SSTable for subcompaction range will be (start, end]
    
    // 🌟 将该线程负责的 Subcompaction 的跳跃次数记录下来
    sub_compact->current_output()->jump_count = current_jump_count; 

    status = FinishIndexMergeFile(sub_compact, input);
  }
  if (status.ok()) {
    status = input->status();
  }
  delete input;
}

void DBImpl::ProcessKeyValueCompaction(SubcompactionState* sub_compact){
  assert(sub_compact->builder == nullptr);
  //Start and End are userkeys.
  Slice* start = sub_compact->start;
  Slice* end = sub_compact->end;
  if (snapshots_.empty()) {
    sub_compact->smallest_snapshot = versions_->LastSequence();
  } else {
    sub_compact->smallest_snapshot = snapshots_.oldest()->sequence_number();
  }

  Iterator* input = versions_->MakeInputIterator(sub_compact->compaction);

  // Release mutex while we're actually doing the compaction work
//  undefine_mutex.Unlock();
  if (start != nullptr) {
    InternalKey start_internal(*start, kMaxSequenceNumber, kValueTypeForSeek);
    //tofix(ruihong): too much data copy for the seek here!
    input->Seek(start_internal.Encode());
    // The sstable range is (start, end]
    input->Next();
  } else {
    input->SeekToFirst();
  }
#ifndef NDEBUG
  int Not_drop_counter = 0;
  int number_of_key = 0;
#endif
  Status status;
  // TODO: try to create two ikey for parsed key, they can in turn represent the current user key
  //  and former one, which can save the data copy overhead.
  ParsedInternalKey ikey;
  std::string current_user_key;
  bool has_current_user_key = false;
  SequenceNumber last_sequence_for_key = kMaxSequenceNumber;
  Slice key;
  assert(input->Valid());
  while (input->Valid() && !shutting_down_.load(std::memory_order_acquire)) {
    key = input->key();

//    assert(key.data()[0] == '0');
    //We do not need to check whether the output file have too much overlap with level n + 2.
    // If there is a lot of overlap subcompaction can be triggered.
    //sub_compact->compaction->ShouldStopBefore(key) &&
//    if (
//        sub_compact->builder != nullptr) {
//
//      sub_compact->current_output()->largest.SetFrom(ikey);
//      status = FinishCompactionOutputFile(sub_compact, input);
//      if (!status.ok()) {
//        break;
//      }
//    }

    //TODO: record the largest key as the last ikey, find a more efficient way to record
    // the last key of SSTable.

    // key merged below!!!
    // Handle key/value, add to state, etc.
    bool drop = false;
    if (!ParseInternalKey(key, &ikey)) {
      // Do not hide error keys
      current_user_key.clear();
      has_current_user_key = false;
      last_sequence_for_key = kMaxSequenceNumber;
    } else {
      if (!has_current_user_key ||
          user_comparator()->Compare(ikey.user_key, Slice(current_user_key)) !=
          0) {
        // First occurrence of this user key
        current_user_key.assign(ikey.user_key.data(), ikey.user_key.size());
        has_current_user_key = true;
        last_sequence_for_key = kMaxSequenceNumber;
        // this will result in the key not drop, next if will always be false because of
        // the last_sequence_for_key.
      }

      if (last_sequence_for_key <= sub_compact->smallest_snapshot) {
        // Hidden by an newer entry for same user key

        drop = true;  // (A)
      }
//      else if (ikey.type == kTypeDeletion &&
//                 ikey.sequence <= sub_compact->smallest_snapshot &&
//                 sub_compact->compaction->IsBaseLevelForKey(ikey.user_key)) {
//        // TOTHINK(0ruihong) :what is this for?
//        //  Generally delete can only be deleted when there is definitely no file contain the
//        //  same key in the upper level.
//        // For this user key:
//        // (1) there is no data in higher levels
//        // (2) data in lower levels will have larger sequence numbers
//        // (3) data in layers that are being compacted here and have
//        //     smaller sequence numbers will be dropped in the next
//        //     few iterations of this loop (by rule (A) above).
//        // Therefore this deletion marker is obsolete and can be dropped.
//        drop = true;
//      }

      last_sequence_for_key = ikey.sequence;

    }
#ifndef NDEBUG
    number_of_key++;
#endif
    if (!drop) {
      // Open output file if necessary
      if (sub_compact->builder == nullptr) {
        status = OpenCompactionOutputFile(sub_compact);
        if (!status.ok()) {
          break;
        }
      }
      if (sub_compact->builder->NumEntries() == 0) {
        sub_compact->current_output()->smallest.DecodeFrom(key);
      }
#ifndef NDEBUG
      Not_drop_counter++;
#endif
      sub_compact->builder->Add(key, input->value());
//      assert(key.data()[0] == '0');
      // Close output file if it is big enough
      if (sub_compact->builder->FileSize() >=
          sub_compact->compaction->MaxOutputFileSize()) {
//        assert(key.data()[0] == '0');
        sub_compact->current_output()->largest.DecodeFrom(key);
        status = FinishCompactionOutputFile(sub_compact, input);
        if (!status.ok()) {
          break;
        }
      }
    }
    if (end != nullptr &&
        user_comparator()->Compare(ExtractUserKey(key), *end) >= 0) {
      break;
    }
//    assert(key.data()[0] == '0');
    input->Next();
    //NOTE(ruihong): When the level iterator is invalid it will be deleted and then the key will
    // be invalid also.
//    assert(key.data()[0] == '0');

  }
//  reinterpret_cast<TimberSaw::MergingIterator>
  // You can not call prev here because the iterator is not valid any more
//  input->Prev();
//  assert(input->Valid());
#ifndef NDEBUG
  printf("For compaction, Total number of key touched is %d, KV left is %d\n", number_of_key,
         Not_drop_counter);
#endif
//  assert(key.data()[0] == '0');
  if (status.ok() && shutting_down_.load(std::memory_order_acquire)) {
    status = Status::IOError("Deleting DB during compaction");
  }
  if (status.ok() && sub_compact->builder != nullptr) {
//    assert(key.data()[0] == '0');

    sub_compact->current_output()->largest.DecodeFrom(key);// The SSTable for subcompaction range will be (start, end]
    status = FinishCompactionOutputFile(sub_compact, input);
  }
  if (status.ok()) {
    status = input->status();
  }
  delete input;
//  input = nullptr;
}

Status DBImpl::DoIndexMerge(CompactionState* compact) {
  FlexCompStatsOperation metadata_stats(FlexCompStats::Operation::MetadataMerge,
      RDMA_Manager::node_id, 0, compact->compaction->level());

  // std::cout << "do index merge begin!" << std::endl;
  const uint64_t start_micros = env_->NowMicros();
  int64_t imm_micros = 0;  // Micros spent doing imm_ compactions

  Log(options_.info_log, "Merging %d@%d + %d@%d file indexes",
      compact->compaction->num_input_files(0), compact->compaction->level(),
      compact->compaction->num_input_files(1),
      compact->compaction->level() + 1);

  assert(versions_->NumLevelFiles(compact->compaction->level()) > 0);
  assert(compact->builder == nullptr);

  if (snapshots_.empty()) {
    compact->smallest_snapshot = versions_->LastSequence();
  } else {
    compact->smallest_snapshot = snapshots_.oldest()->sequence_number();
  }

  Iterator* input = versions_->MakeIndexIterator(compact->compaction);

  input->SeekToFirst();
#ifndef NDEBUG
  int Not_drop_counter = 0;
  int number_of_key = 0;
#endif
  Status status;
  ParsedInternalKey ikey;
  std::string current_user_key;
  bool has_current_user_key = false;
  SequenceNumber last_sequence_for_key = kMaxSequenceNumber;
  std::string key;
  assert(input->Valid());
  
  // 🌟 物理跳转(Scan 退化)统计指标
  uint64_t current_jump_count = 0;
  uint64_t last_file_num = 0;  // 记录上一个 Index Entry 指向的真实物理文件号
  
  while (input->Valid() && !shutting_down_.load(std::memory_order_acquire)) {
    key = input->key().ToString();
    assert(input->Valid());
    assert(*key.data() == 0);

    // Handle key/value, add to state, etc.
    bool drop = false;
    if (!ParseInternalKey(key, &ikey)) {
      current_user_key.clear();
      has_current_user_key = false;
      last_sequence_for_key = kMaxSequenceNumber;
    } else {
      if (!has_current_user_key ||
          user_comparator()->Compare(ikey.user_key, Slice(current_user_key)) !=
              0) {
        current_user_key.assign(ikey.user_key.data(), ikey.user_key.size());
        has_current_user_key = true;
        last_sequence_for_key = kMaxSequenceNumber;
      }
      if (last_sequence_for_key <= compact->smallest_snapshot) {
        drop = true;  // (A)
      }

      last_sequence_for_key = ikey.sequence;
    }
#ifndef NDEBUG
    number_of_key++;
#endif
    if (!drop) {
      if (compact->builder == nullptr) {
        status = OpenCompactionOutputFile(compact);
        if (!status.ok()) {
          break;
        }
      }
      if (compact->builder->NumEntries() == 0) {
        compact->current_output()->smallest.DecodeFrom(key);
      }
#ifndef NDEBUG
      Not_drop_counter++;
#endif
      
      Slice value = input->value(); // 这里存放的是序列化后的 BlockHandle

      // -----------------------------------------------------------------
      // 🌟 解析 combined_offset，提取底层的 file_num，统计物理跳转
      // -----------------------------------------------------------------
      BlockHandle handle;
      Slice handle_input = value;
      Status s = handle.DecodeFrom(&handle_input);
      
      if (s.ok()) {
        uint64_t combined_offset = handle.offset();
        uint64_t current_file_num = combined_offset >> 32;

        if (last_file_num != 0 && current_file_num != last_file_num) {
          current_jump_count++;
        }
        last_file_num = current_file_num;
      }
      compact->builder->AddIndex(key, input->value()); 

      // 取消 FileSize 判定截止 SSTable 文件，因此永远只产生一个表
    }
    
    input->Next();
  }

#ifndef NDEBUG
  printf("For compaction, Total number of key touched is %d, KV left is %d\n", number_of_key,
         Not_drop_counter);
#endif
  
  if (status.ok() && shutting_down_.load(std::memory_order_acquire)) {
    status = Status::IOError("Deleting DB during compaction");
  }
  if (status.ok() && compact->builder != nullptr) {
    compact->current_output()->largest.DecodeFrom(key);
    compact->current_output()->jump_count = current_jump_count;
    assert(*compact->current_output()->largest.user_key().data() == 0);

    status = FinishIndexMergeFile(compact, input);
  }
  if (status.ok()) {
    status = input->status();
  }
  delete input;
  input = nullptr;

  CompactionStats stats;
  stats.micros = env_->NowMicros() - start_micros - imm_micros;
  for (int which = 0; which < 2; which++) {
    for (int i = 0; i < compact->compaction->num_input_files(which); i++) {
      stats.bytes_read += compact->compaction->input(which, i)->file_size;
    }
  }

  assert(compact->outputs.size() == 1); 
  stats.bytes_written += compact->outputs[0].file_size;
  
  undefine_mutex.Lock();
  stats_[compact->compaction->level() + 1].Add(stats);

  if (status.ok()) {
    std::unique_lock<std::mutex> l(superversion_memlist_mtx, std::defer_lock);
    status = InstallCompactionResults(compact, &l);
    InstallSuperVersion();
  }
  undefine_mutex.Unlock();
  
  if (status.ok()) {
    // for(const auto& iter : *compact->compaction->edit()->GetDeletedFiles()){
    //   assert(table_cache_ != nullptr);
    //   std::cout << "erase file: " << std::get<1>(iter) << std::endl;
    //   table_cache_->Evict(std::get<1>(iter), std::get<2>(iter));
    // }
    assert(compact->compaction->edit()->GetNewFiles() != nullptr);

    // -------------------------------------------------------------------
    // 🌟 智能调度：单线程只产出一个表，直接打钢印并投递单表对齐任务！
    // -------------------------------------------------------------------
    if (compact->compaction->edit()->GetNewFiles() != nullptr) {
      // 依然申请一个家族 ID，保持与 Tiering 系统其余部分的元数据格式统一
      uint64_t current_run_id = versions_->NewFileNumber(); 
      
      for (const auto& iter : *compact->compaction->edit()->GetNewFiles()) {
        auto meta = iter.second;
        
        // 赋予身份
        meta->sub_level_id = current_run_id; 
        
        // 独立判决，直接抛给轻量级的原生单表调度器
        // The space planner handles both single-table and grouped outputs.
      }
    }
  }
  if (!status.ok()) {
    RecordBackgroundError(status);
  }
  VersionSet::LevelSummaryStorage tmp;
  Log(options_.info_log, "compacted to: %s", versions_->LevelSummary(&tmp));
  
  // std::cout << "do index merge end!" << std::endl;
  
  metadata_stats.SetResult(status.ok());
  return status;
}

// 这是一个静态函数，Env 的线程池会调用它
void DBImpl::BGAlignmentWrapper(void* arg) {
    AlignmentTaskArgs* task = reinterpret_cast<AlignmentTaskArgs*>(arg);
    // 转发给真正的非静态成员函数
    task->db->DoBackgroundAlignment(task->meta);
    // 任务执行完，释放包装器内存
    delete task; 
}

// 这是真正的后台对齐执行者
void DBImpl::DoBackgroundAlignment(std::shared_ptr<RemoteMemTableMetaData> meta) {
    Cache::Handle* handle = nullptr;
    
    // 🌟 在后台线程中安全获取 Table 句柄
    Table* virtual_table = table_cache_->GetTableAndHandle(meta, &handle);

    if (virtual_table != nullptr) {
        uint8_t target_node_id = meta->shard_target_node_id;
        
        // std::cout << "⚙️ [CN] Env BG-Thread processing DataAlignment for Table " 
        //           << meta->number << "..." << std::endl;
        
        Status align_status = DataAlignment(virtual_table, target_node_id);
        
        if (!align_status.ok()) {
            std::cout << "❌ [CN] Async DataAlignment Error for Table " << meta->number 
                      << ": " << align_status.ToString() << std::endl;
        }

        // 释放缓存句柄
        table_cache_->ReleaseHandle(handle);
    }
}

static PayloadGarbageEstimate CurrentPayloadGarbage(
    Version* current, const std::vector<std::shared_ptr<RemoteMemTableMetaData>>& selected) {
    std::vector<PayloadGarbageFile> files;
    for(int level=0;level<config::kNumLevels;++level)
      for(const auto& file:current->FilesForSpaceGc(level))files.push_back(file->GarbageAccountingFile());
    std::unordered_set<uint64_t> owners;
    for(const auto& file:selected)
      for(const auto& ref:file->GarbageAccountingFile().references)owners.insert(ref.owner);
    return PayloadGarbageAccounting(files).ForOwners(owners);
}

bool DBImpl::ShouldTriggerDataAlignment(std::shared_ptr<RemoteMemTableMetaData> meta) {
    // 1. 🛡️ 并发护盾：如果该虚拟表正在被 IndexMerge 或其他后台线程操作，直接放过它！
    if (meta->UnderCompaction) {
        return false;
    }

    const auto payload_garbage=CurrentPayloadGarbage(versions_->current(),{meta});
    if(!payload_garbage.valid)return false;
    const double garbage_ratio=payload_garbage.ratio();

    // 4. 🌟 真正的 Scan 性能杀手：物理跳转次数 (守护读性能)
    uint64_t jumps = meta->jump_count;

    bool need_alignment = (garbage_ratio >= options_.garbage_ratio_threshold) || 
                          (jumps >= options_.jump_count_threshold);

    if (FlexCompStats::LoggingEnabled()) {
    std::cout << "📊 [Alignment Score] Table: " << meta->number 
              << " | Garbage: " << garbage_ratio * 100 << "%"
              << " | Scan Jumps: " << jumps 
              << " | Trigger? " << (need_alignment ? "YES 🚀" : "NO 💤") 
              << std::endl;
    }

    // 5. 🔒 宣告主权：如果决定触发 DataAlignment，立即将该表标记为“正在合并”
    if (need_alignment) {
        meta->UnderCompaction = true;
    }

    return need_alignment;
}

bool DBImpl::ShouldTriggerGroupDataAlignment(int level, const std::vector<std::shared_ptr<RemoteMemTableMetaData>>& group_metas) {
    const auto group_skip = [this, level, &group_metas](const char* reason) {
        if (FlexCompStats::LoggingEnabled()) {
        std::fprintf(stderr, "[FlexCompAlignmentCheck] node_id=%u db=%p event=group_skip level=%d reason=%s tables=%zu total_jumps=not_evaluated jump_threshold=%llu\n",
            static_cast<unsigned>(RDMA_Manager::node_id), static_cast<void*>(this),
            level, reason, group_metas.size(),
            static_cast<unsigned long long>(options_.jump_count_threshold));
        }
    };
    if (group_metas.empty()) {
        group_skip("empty_group");
        return false;
    }

    // 🔒 依然需要大锁，保护 Version 读取和并发状态评估
    // std::lock_guard<std::mutex> lock(superversion_memlist_mtx);

    Version* current = versions_->current();
    
    // 🌟 保留这个判断作为双保险：
    // 如果原生的 IndexMerge 还在收尾，或者碰巧有残留，立刻退让
    if (!current->in_progress[level].empty()) {
        group_skip("index_merge_in_progress");
        return false;
    }

    // 🛡️ 检查文件锁：防其他并发任务撞车
    for (const auto& meta : group_metas) {
        if (meta->UnderCompaction) {
            group_skip("table_under_compaction");
            return false;
        }
    }

    const auto payload_garbage=CurrentPayloadGarbage(current,group_metas);
    if(!payload_garbage.valid){group_skip("invalid_payload_accounting");return false;}
    const uint64_t total_physical_size=payload_garbage.physical_bytes;
    const uint64_t total_logical_size=payload_garbage.referenced_bytes;
    uint64_t total_jumps=0;
    for(const auto& meta:group_metas)total_jumps+=meta->jump_count;
    const double group_garbage_ratio=payload_garbage.ratio();

    bool need_alignment = (group_garbage_ratio >= options_.garbage_ratio_threshold) || 
                          (total_jumps >= options_.jump_count_threshold);

    uint64_t run_id = group_metas[0]->sub_level_id; // 家族钢印

    if (FlexCompStats::LoggingEnabled()) {
    std::fprintf(stderr, "[FlexCompAlignmentCheck] node_id=%u db=%p event=group_evaluated level=%d run_id=%llu first_table=%llu tables=%zu total_jumps=%llu jump_threshold=%llu physical_bytes=%llu logical_bytes=%llu garbage_ratio=%.9f effective_garbage_threshold=configured configured_garbage_threshold=%.9f trigger_by_jumps=%u trigger_by_garbage=%u decision=%s\n",
        static_cast<unsigned>(RDMA_Manager::node_id), static_cast<void*>(this), level,
        static_cast<unsigned long long>(run_id),
        static_cast<unsigned long long>(group_metas[0]->number), group_metas.size(),
        static_cast<unsigned long long>(total_jumps),
        static_cast<unsigned long long>(options_.jump_count_threshold),
        static_cast<unsigned long long>(total_physical_size),
        static_cast<unsigned long long>(total_logical_size), group_garbage_ratio,
        options_.garbage_ratio_threshold,
        static_cast<unsigned>(total_jumps >= options_.jump_count_threshold),
        static_cast<unsigned>(group_garbage_ratio >= options_.garbage_ratio_threshold), need_alignment ? "trigger" : "below_threshold");
    }

    // std::cout << "📊 [Group Alignment Score] Run ID: " << run_id 
    //           << " | Tables: " << group_metas.size()
    //           << " | Group Garbage: " << group_garbage_ratio * 100 << "%"
    //           << " | Group Scan Jumps: " << total_jumps 
    //           << " | Trigger? " << (need_alignment ? "YES 🚀" : "NO 💤") 
    //           << std::endl;

    if (need_alignment) {
        // 🔒 宣告主权：只上文件级的小锁！
        for (auto& meta : group_metas) {
            meta->UnderCompaction = true;
        }

        // 🚨【已删除】旧版本的 current->in_progress[level].insert(...)
        // 为什么删除？因为现在我们在 MaybeScheduleFlushOrCompaction 外部获取这个 true 返回值后，
        // 会统一执行 level_is_locked_[level].store(true)，那才是真正的防撞车大锁！
    }

    return need_alignment;
}

Status DBImpl::DoCompactionWork(CompactionState* compact) {
  const uint64_t start_micros = env_->NowMicros();
  int64_t imm_micros = 0;  // Micros spent doing imm_ compactions

  Log(options_.info_log, "Compacting %d@%d + %d@%d files",
      compact->compaction->num_input_files(0), compact->compaction->level(),
      compact->compaction->num_input_files(1),
      compact->compaction->level() + 1);

  assert(versions_->NumLevelFiles(compact->compaction->level()) > 0);
  assert(compact->builder == nullptr);
//  assert(compact->outfile == nullptr);
  if (snapshots_.empty()) {
    compact->smallest_snapshot = versions_->LastSequence();
  } else {
    compact->smallest_snapshot = snapshots_.oldest()->sequence_number();
  }

  Iterator* input = versions_->MakeInputIterator(compact->compaction);

  // Release mutex while we're actually doing the compaction work
//  undefine_mutex.Unlock();

  input->SeekToFirst();
#ifndef NDEBUG
  int Not_drop_counter = 0;
  int number_of_key = 0;
#endif
  Status status;
  // TODO: try to create two ikey for parsed key, they can in turn represent the current user key
  //  and former one, which can save the data copy overhead.
  ParsedInternalKey ikey;
  std::string current_user_key;
  bool has_current_user_key = false;
  SequenceNumber last_sequence_for_key = kMaxSequenceNumber;
  std::string key;
  assert(input->Valid());
  while (input->Valid() && !shutting_down_.load(std::memory_order_acquire)) {
    key = input->key().ToString();
    assert(input->Valid());
    assert(*key.data() == 0);
//    assert(key.data()[0] == '0');
    //We do not need to check whether the output file have too much overlap with level n + 2.
    // If there is a lot of overlap subcompaction can be triggered.
    //compact->compaction->ShouldStopBefore(key) &&
//    if (compact->builder != nullptr) {
//      status = FinishCompactionOutputFile(compact, input);
//      if (!status.ok()) {
//        break;
//      }
//    }
    // key merged below!!!
    // Handle key/value, add to state, etc.
    bool drop = false;
    if (!ParseInternalKey(key, &ikey)) {
      // Do not hide error keys
      current_user_key.clear();
      has_current_user_key = false;
      last_sequence_for_key = kMaxSequenceNumber;
    } else {
      if (!has_current_user_key ||
          user_comparator()->Compare(ikey.user_key, Slice(current_user_key)) !=
              0) {
        // First occurrence of this user key
        current_user_key.assign(ikey.user_key.data(), ikey.user_key.size());
        has_current_user_key = true;
        last_sequence_for_key = kMaxSequenceNumber;
        // this will result in the key not drop, next if will always be false because of
        // the last_sequence_for_key.
      }
      //TODO: Can we replace this with if (last_sequence_for_key != kMaxSequenceNumber)
      if (last_sequence_for_key <= compact->smallest_snapshot) {
        // Hidden by an newer entry for same user key

        drop = true;  // (A)
      }
//      else if (ikey.type == kTypeDeletion &&
//                 ikey.sequence <= compact->smallest_snapshot &&
//                 compact->compaction->IsBaseLevelForKey(ikey.user_key)) {
//        // TOTHINK(0ruihong) :what is this for?
//        //  Generally delete can only be deleted when there is definitely no file contain the
//        //  same key in the upper level.
//        // For this user key:
//        // (1) there is no data in higher levels
//        // (2) data in lower levels will have larger sequence numbers
//        // (3) data in layers that are being compacted here and have
//        //     smaller sequence numbers will be dropped in the next
//        //     few iterations of this loop (by rule (A) above).
//        // Therefore this deletion marker is obsolete and can be dropped.
//        drop = true;
//      }

      last_sequence_for_key = ikey.sequence;
    }
#ifndef NDEBUG
    number_of_key++;
#endif
    if (!drop) {
      // Open output file if necessary
      if (compact->builder == nullptr) {
        status = OpenCompactionOutputFile(compact);
        if (!status.ok()) {
          break;
        }
      }
      if (compact->builder->NumEntries() == 0) {
        compact->current_output()->smallest.DecodeFrom(key);
      }
#ifndef NDEBUG
      Not_drop_counter++;
#endif
      compact->builder->Add(key, input->value());
//      assert(key.data()[0] == '0');
      // Close output file if it is big enough

      if (compact->builder->FileSize() >=
          compact->compaction->MaxOutputFileSize()) {
//        assert(key.data()[0] == '0');
        compact->current_output()->largest.DecodeFrom(key);
        assert(*compact->current_output()->largest.user_key().data() == 0);

        status = FinishCompactionOutputFile(compact, input);
        if (!status.ok()) {
          break;
        }
      }
    }
//    assert(key.data()[0] == '0');
//    if(*key.data() != 0){
//      printf("break here");
//    }
    //TOFIX: The Next will destroy the buffer that key currently rely on if the input reach
    // an invalid state. I have to use std::string rather than Slice to hold the key.  If not,
    // the key will be corrupted when assigning it to "largest" in the table metadata.
    // Or I can make the cahched buffer always a full block size so the deallocaiton is long enogu
    // to avoid the bug
    input->Next();
//    if(*key.data() != 0){
//      printf("break here");
//    }
    //NOTE(ruihong): When the level iterator is invalid it will be deleted and then the key will
    // be invalid also.
//    assert(key.data()[0] == '0');
  }
//  reinterpret_cast<TimberSaw::MergingIterator>
  // You can not call prev here because the iterator is not valid any more
//  input->Prev();
//  assert(input->Valid());
#ifndef NDEBUG
  printf("For compaction, Total number of key touched is %d, KV left is %d\n", number_of_key,
         Not_drop_counter);
#endif
//  assert(key.data()[0] == '0');
  if (status.ok() && shutting_down_.load(std::memory_order_acquire)) {
    status = Status::IOError("Deleting DB during compaction");
  }
  if (status.ok() && compact->builder != nullptr) {
//    assert(key.data()[0] == '0');
    compact->current_output()->largest.DecodeFrom(key);
    // The assertion always failed below. need to understand why.
    assert(*compact->current_output()->largest.user_key().data() == 0);

    status = FinishCompactionOutputFile(compact, input);
  }
  if (status.ok()) {
    status = input->status();
  }
  delete input;
  input = nullptr;

  CompactionStats stats;
  stats.micros = env_->NowMicros() - start_micros - imm_micros;
  for (int which = 0; which < 2; which++) {
    for (int i = 0; i < compact->compaction->num_input_files(which); i++) {
      stats.bytes_read += compact->compaction->input(which, i)->file_size;
    }
  }
  for (size_t i = 0; i < compact->outputs.size(); i++) {
    stats.bytes_written += compact->outputs[i].file_size;
  }
  // TODO: we can remove this lock.
  undefine_mutex.Lock();
  stats_[compact->compaction->level() + 1].Add(stats);

  if (status.ok()) {
    std::unique_lock<std::mutex> l(superversion_memlist_mtx, std::defer_lock);
    status = InstallCompactionResults(compact, &l);
    InstallSuperVersion();
  }
  undefine_mutex.Unlock();

  if (status.ok()) {
    for(const auto& iter : *compact->compaction->edit()->GetDeletedFiles()){
      table_cache_->Evict(std::get<1>(iter), std::get<2>(iter));
    }
//    printf("open compaciton tables1\n");
    for(const auto& iter : *compact->compaction->edit()->GetNewFiles()){
      Iterator* it = versions_->table_cache_->NewIterator(ReadOptions(), iter.second);
      status = it->status();
      delete it;
    }
    // Verify that the table is usable
    //#ifndef NDEBUG
    //      it->SeekToFirst();
    //      size_t counter = 0;
    //      while(it->Valid()){
    //        counter++;
    //        it->Next();
    //      }
    //      assert(counter = Not_drop_counter);
    //#endif
  }

  if (!status.ok()) {
    RecordBackgroundError(status);
  }
  VersionSet::LevelSummaryStorage tmp;
  Log(options_.info_log, "compacted to: %s", versions_->LevelSummary(&tmp));
  // NOtifying all the waiting threads.

  return status;
}

namespace {

struct IterState {
  port::Mutex* const mu;
  Version* const version;
  MemTable* const mem ;
//  MemTable* const imm GUARDED_BY(mu);
  MemTableListVersion* imm_version;
  IterState(port::Mutex* mutex, MemTable* mem, MemTableListVersion* imm_version, Version* version)
      : mu(mutex), version(version), mem(mem), imm_version(imm_version) {}
};

static void CleanupIteratorState(void* arg1, void* arg2) {
  IterState* state = reinterpret_cast<IterState*>(arg1);
//  state->mu->Lock();
  state->mem->Unref();
  if (state->imm_version != nullptr) state->imm_version->Unref();
  state->version->Unref(7);
//  state->mu->Unlock();
  delete state;
}

}  // anonymous namespace

Iterator* DBImpl::NewInternalIterator(const ReadOptions& options,
                                      SequenceNumber* latest_snapshot,
                                      uint32_t* seed) {
  SequenceNumber snapshot;
  *latest_snapshot = versions_->LastSequence();
  // TODO: make the user defined snapshot work. THe superversion should be confirmed when
  // creating the snapshot.
  SuperVersion* sv;
  if (options.snapshot != nullptr) {
    snapshot =
        static_cast<const SnapshotImpl*>(options.snapshot)->sequence_number();

  } else {
    snapshot = versions_->LastSequence();
    sv = GetThreadLocalSuperVersion();

  }

  MemTable* mem = sv->mem;
  MemTableListVersion* imm = sv->imm;
  Version* current = sv->current;
  // The iterator will can not use superversion, becuase the iterator can exist,
  // for a long time. while we have to return the superversion by the end of this
  // function. Otherwise we can not get the superversion out side this funciton.
  // THe superversion can not exist in such a long existing class. THe fundamental
  // reason is that the superverison can not be gotten twice without return.
  mem->Ref();
  imm->Ref();
  current->Ref(7);
  //  if (sv != nullptr){
  //    sv->Ref();
  //    if (sv == super_version.load()){// there is no superversion change between.
  //      MemTable* mem = sv->mem;
  //      MemTableListVersion* imm = sv->imm;
  //      Version* current = sv->current;
  //      mem->Ref();
  //      if (imm != nullptr) imm->Ref();
  //      current->Ref();
  //    }else{
  //      sv->Unref();
  //    }
  //
  //  }
  bool have_stat_update = false;
  Version::GetStats stats;
  // Collect together all needed child iterators
  std::vector<Iterator*> list;
  list.push_back(mem->NewIterator());
//  mem->Ref();
//  imm
  imm->AddIteratorsToList(&list);
  const size_t scan_sst_begin = list.size();
  current->AddIterators(options, &list);
  ScanRdmaStats::RegisterRootChildren(list.data(), list.size(), scan_sst_begin);
  Iterator* internal_iter =
      NewMergingIterator(&internal_comparator_, &list[0], list.size());
//  versions_->current()->Ref(0);

  IterState* cleanup = new IterState(&undefine_mutex, mem, imm, current);
  internal_iter->RegisterCleanup(CleanupIteratorState, cleanup, nullptr);

  *seed = ++seed_;
//  undefine_mutex.Unlock();
  ReturnAndCleanupSuperVersion(sv);
  return internal_iter;
}
//Iterator* DBImpl::NewInternalSEQIterator(const ReadOptions& options,
//                                      SequenceNumber* latest_snapshot,
//                                      uint32_t* seed) {
//  SequenceNumber snapshot;
//  *latest_snapshot = versions_->LastSequence();
//  // TODO: make the user defined snapshot work. THe superversion should be confirmed when
//  // creating the snapshot.
//  SuperVersion* sv;
//  if (options.snapshot != nullptr) {
//    snapshot =
//        static_cast<const SnapshotImpl*>(options.snapshot)->sequence_number();
//
//  } else {
//    snapshot = versions_->LastSequence();
//    sv = GetThreadLocalSuperVersion();
//
//  }
//
//  MemTable* mem = sv->mem;
//  MemTableListVersion* imm = sv->imm;
//  Version* current = sv->current;
//  // The iterator will can not use superversion, becuase the iterator can exist,
//  // for a long time. while we have to return the superversion by the end of this
//  // function. Otherwise we can not get the superversion out side this funciton.
//  // THe superversion can not exist in such a long existing class. THe fundamental
//  // reason is that the superverison can not be gotten twice without return.
//  mem->Ref();
//  imm->Ref();
//  current->Ref(7);
//
//  //  if (sv != nullptr){
//  //    sv->Ref();
//  //    if (sv == super_version.load()){// there is no superversion change between.
//  //      MemTable* mem = sv->mem;
//  //      MemTableListVersion* imm = sv->imm;
//  //      Version* current = sv->current;
//  //      mem->Ref();
//  //      if (imm != nullptr) imm->Ref();
//  //      current->Ref();
//  //    }else{
//  //      sv->Unref();
//  //    }
//  //
//  //  }
//  bool have_stat_update = false;
//  Version::GetStats stats;
//  // Collect together all needed child iterators
//  std::vector<Iterator*> list;
//  list.push_back(mem->NewIterator());
////  mem->Ref();
//  //  imm
//  imm->AddIteratorsToList(&list);
//  current->AddSEQIterators(options, &list);
//  Iterator* internal_iter =
//      NewMergingIterator(&internal_comparator_, &list[0], list.size());
////  versions_->current()->Ref(0);
//
//  IterState* cleanup = new IterState(&undefine_mutex, mem, imm, current);
//  internal_iter->RegisterCleanup(CleanupIteratorState, cleanup, nullptr);
//
//  *seed = ++seed_;
//  //  undefine_mutex.Unlock();
//  if (options.snapshot == nullptr){
//    ReturnAndCleanupSuperVersion(sv);
//  }
//
//  return internal_iter;
//}

Iterator* DBImpl::TEST_NewInternalIterator() {
  SequenceNumber ignored;
  uint32_t ignored_seed;
  return NewInternalIterator(ReadOptions(), &ignored, &ignored_seed);
}

int64_t DBImpl::TEST_MaxNextLevelOverlappingBytes() {
  MutexLock l(&undefine_mutex);
  return versions_->MaxNextLevelOverlappingBytes();
}

Status DBImpl::Get(const ReadOptions& options, const Slice& key,
                   std::string* value) {
  Status s;
  SequenceNumber snapshot;
  if (options.snapshot != nullptr) {
    snapshot =
        static_cast<const SnapshotImpl*>(options.snapshot)->sequence_number();
  } else {
    snapshot = versions_->LastSequence();
  }
  //TODO: we should move the get version before the fetching of snapshot.
  auto sv = GetThreadLocalSuperVersion();

  MemTable* mem = sv->mem;
  MemTableListVersion* imm = sv->imm;
  Version* current = sv->current;


  Version::GetStats stats;

  // Unlock while reading from files and memtables
  {
//    undefine_mutex.Unlock();
    // First look in the memtable, then in the immutable memtable (if any).
    LookupKey lkey(key, snapshot);

    if (mem->Get(lkey, value, &s)) {
      // Done
    } else if (imm != nullptr && imm->Get(lkey, value, &s)) {
      // Done
    } else {
      s = current->Get(options, lkey, value, &stats);
//      have_stat_update = true;
    }
//    undefine_mutex.Lock();
  }
  // TODO keep the file compaction. we remove it as we want.
//  if (have_stat_update && current->UpdateStats(stats)) {
//    MaybeScheduleFlushOrCompaction();
//  }
  //TOthink: whether we need a lock for the dereference
  ReturnAndCleanupSuperVersion(sv);
  return s;
}

Iterator* DBImpl::NewIterator(const ReadOptions& options, const Slice& key) {
  SequenceNumber latest_snapshot;
  uint32_t seed;
  Iterator* iter = NewInternalIterator(options, &latest_snapshot, &seed);
  return NewDBIterator(this, user_comparator(), iter,
                       (options.snapshot != nullptr
                            ? static_cast<const SnapshotImpl*>(options.snapshot)
                                  ->sequence_number()
                            : latest_snapshot),
                       seed);
}

Iterator* DBImpl::NewIterator(const ReadOptions& options) {
  SequenceNumber latest_snapshot;
  uint32_t seed;
  Iterator* iter = NewInternalIterator(options, &latest_snapshot, &seed);
  return NewDBIterator(this, user_comparator(), iter,
                       (options.snapshot != nullptr
                            ? static_cast<const SnapshotImpl*>(options.snapshot)
                                  ->sequence_number()
                            : latest_snapshot),
                       seed);
}
//#ifdef BYTEADDRESSABLE
//Iterator* DBImpl::NewSEQIterator(const ReadOptions& options) {
//  SequenceNumber latest_snapshot;
//  uint32_t seed;
//  Iterator* iter = NewInternalSEQIterator(options, &latest_snapshot, &seed);
//  return NewDBIterator(this, user_comparator(), iter,
//                       (options.snapshot != nullptr
//                            ? static_cast<const SnapshotImpl*>(options.snapshot)
//                                  ->sequence_number()
//                            : latest_snapshot),
//                       seed);
//}
//#endif
void DBImpl::RecordReadSample(Slice key) {
  MutexLock l(&undefine_mutex);
  if (versions_->current()->RecordReadSample(key)) {
    MaybeScheduleFlushOrCompaction();
  }
}

const Snapshot* DBImpl::GetSnapshot() {
  //TODO: get snapshot need to get the superversion before the sequential number
  MutexLock l(&undefine_mutex);
  return snapshots_.New(versions_->LastSequence());
}

void DBImpl::ReleaseSnapshot(const Snapshot* snapshot) {
  MutexLock l(&undefine_mutex);
  snapshots_.Delete(static_cast<const SnapshotImpl*>(snapshot));
}

// Convenience methods
Status DBImpl::Put(const WriteOptions& o, const Slice& key, const Slice& val) {
  return DB::Put(o, key, val);
}

Status DBImpl::Delete(const WriteOptions& options, const Slice& key) {
  return DB::Delete(options, key);
}
//
//Status DBImpl::Write(const WriteOptions& options, WriteBatch* updates) {
//  Writer w(&undefine_mutex);
//  w.batch = updates;
//  w.sync = options.sync;
//  w.done = false;
//
//  MutexLock l(&undefine_mutex);
//  writers_.push_back(&w);
//  while (!w.done && &w != writers_.front()) {
//    w.cv.Wait();
//  }
//  if (w.done) {
//    return w.status;
//  }
//
//  // May temporarily Unlock and wait.
//  Status status = MakeRoomForWrite(updates == nullptr);
//  uint64_t last_sequence = versions_->LastSequence();
//  Writer* last_writer = &w;
//  if (status.ok() && updates != nullptr) {  // nullptr batch is for compactions
//    // TODO: Remove all the Lock, use fettch and add to atomically increase the
//    // TODO: sequence num. Use concurrent write in the Rocks DB to write
//    // TODO:  skiplist concurrently. NO log is needed as well.
//    WriteBatch* write_batch = BuildBatchGroup(&last_writer);
//    WriteBatchInternal::SetSequence(write_batch, last_sequence + 1);
//    last_sequence += WriteBatchInternal::Count(write_batch);
//
//    // Add to log and apply to memtable.  We can release the Lock
//    // during this phase since &w is currently responsible for logging
//    // and protects against concurrent loggers and concurrent writes
//    // into mem_.
//    {
//      undefine_mutex.Unlock();
//      status = log_->AddRecord(WriteBatchInternal::Contents(write_batch));
//      bool sync_error = false;
//      if (status.ok() && options.sync) {
//        status = logfile_->Sync();
//        if (!status.ok()) {
//          sync_error = true;
//        }
//      }
//      if (status.ok()) {
//        status = WriteBatchInternal::InsertInto(write_batch, mem_);
//      }
//      undefine_mutex.Lock();
//      if (sync_error) {
//        // The state of the log file is indeterminate: the log record we
//        // just added may or may not show up when the DB is re-opened.
//        // So we force the DB into a mode where all future writes fail.
//        RecordBackgroundError(status);
//      }
//    }
//    if (write_batch == tmp_batch_) tmp_batch_->Clear();
//
//    versions_->SetLastSequence(last_sequence);
//  }
//
//  while (true) {
//    Writer* ready = writers_.front();
//    writers_.pop_front();
//    if (ready != &w) {
//      ready->status = status;
//      ready->done = true;
//      ready->cv.Signal();
//    }
//    if (ready == last_writer) break;
//  }
//
//  // Notify new head of write queue
//  if (!writers_.empty()) {
//    writers_.front()->cv.Signal();
//  }
//
//  return status;
//}
Status DBImpl::Write(const WriteOptions& options, WriteBatch* updates) {
//  Writer w(&undefine_mutex);
//  w.batch = updates;
//  w.sync = options.sync;
//  w.done = false;

  // May temporarily Unlock and wait.
//  Status status = Status::OK();
#ifdef TIMEPRINT
  auto start = std::chrono::high_resolution_clock::now();
  auto total_start = std::chrono::high_resolution_clock::now();
#endif
  size_t kv_num = WriteBatchInternal::Count(updates);
  assert(kv_num == 1);
  uint64_t sequence = versions_->AssignSequnceNumbers(kv_num);
  //todo: remove
//  kv_counter0.fetch_add(1);
  MemTable* mem;
  Status status = PickupTableToWrite(updates == nullptr, sequence, mem);
#ifdef TIMEPRINT
  auto stop = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
  std::printf("preprocessing, time elapse is %zu\n",  duration.count());
#endif
//    size_t seq_count = 1;
//  spin_mutex.Lock();
//  uint64_t sequence = versions_->LastSequence_nonatomic();
//  versions_->SetLastSequence_nonatomic(sequence+seq_count);
//  spin_mutex.Unlock();
//  uint64_t sequence = 10;
  //TOTHINK: what if a write with a higher seq first go outside MakeRoomForwrite,
  // and it is supposed to write to the new memtable which has not been created yet.
  // hint how about set the metable barrier as seq_num rather than memory size?
#ifdef TIMEPRINT
  start = std::chrono::high_resolution_clock::now();
#endif
  if (status.ok()) {  // nullptr batch is for compactions
    assert(updates != nullptr);
    WriteBatchInternal::SetSequence(updates, sequence);

//    if (sequence >= mem_.load()->GetFirstseq()) {
//      status = WriteBatchInternal::InsertInto(updates, mem_);
//    }else{
//      // TODO: some write may have write to immtable, the immutable need to be notified
//      // when all the outgoing write on this table have finished and flush to storage
//      status = WriteBatchInternal::InsertInto(updates, imm_);
//    }
    assert(sequence <= mem->Getlargest_seq_supposed() && sequence >= mem->GetFirstseq());
    status = WriteBatchInternal::InsertInto(updates, mem);
    mem->increase_seq_count(kv_num);
#if defined(LOG_TYPE) && LOG_TYPE == 0
    std::unique_lock<std::mutex> l(log_mtx);
    status = log_->AddRecord(WriteBatchInternal::Contents(updates));
    if (put_counter.fetch_add(1)%REDO_LOG_PER_TXN == 0){
      status = logfile_->Sync();
    }
#endif
#if defined(LOG_TYPE) && LOG_TYPE == 1
    WriteBatch batch;
    // supppose the command is 72Bytes long, and every command have 10 updates.
    char key[8];
    char value[64];
    batch.Put(key, value);
    if (put_counter.fetch_add(1)%REDO_LOG_PER_TXN == 0){
      std::unique_lock<std::mutex> l(log_mtx);
      status = log_->AddRecord(WriteBatchInternal::Contents(&batch));
      status = logfile_->Sync();
    }
#endif
  }else{
    printf("Weird status not OK");
    assert(0==1);
  }
//  kv_counter1.fetch_add(1);
//  if (mem_switching){}
//  thread_ready_num++;
//  printf("thread ready %d\n", thread_ready_num);
//  if (thread_ready_num >= thread_num) {
//    cv.notify_all();
//  }
#ifdef TIMEPRINT
  stop = std::chrono::high_resolution_clock::now();
  duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
  auto total_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - total_start);
  std::printf("Real insert to memtable, time elapse is %zu\n",  duration.count());
  std::printf("total time, time elapse is %zu\n",  total_duration.count());
#endif
//  printf("A value has been inserted\n");
  return status;
}

// seldom Lock
//// TOTHINK The write batch should not too large. other wise the wait function may
//// memtable could overflow even before the actual write.
Status DBImpl::PickupTableToWrite(bool force, uint64_t seq_num, MemTable*& mem_r) {
  Status s = Status::OK();
  //Get a snapshot it is vital for the CAS but not vital for the wait logic.
  mem_r = mem_.load();
  // First check whether we need to switch the table, we do not Lock here, because
  // most of the time the memtable will not be switched. we will Lock inside and
  // get the table
  bool delayed = false;
  //TODO(RUIHONG): Avoid lock twice when swithing the memtable.
  while(seq_num > mem_r->Getlargest_seq_supposed()){
    //before switch the table we need to check whether there is enough room
    // for a new table.

    size_t level0_filenum = versions_->NumLevelFiles(0);
    if (imm_.current_memtable_num() >= config::Immutable_StopWritesTrigger
        || level0_filenum >= config::kL0_StopWritesTrigger) {
      // We have filled up the current memtable, but the previous
      // one is still being compacted, so we wait.
      // the wait will never get signalled.

      // We check the imm again in the while loop, because the state may have already been changed before you acquire the Lock.
      std::unique_lock<std::mutex> lck(superversion_memlist_mtx);
//      imm_mtx.lock();
      Log(options_.info_log, "Current memtable full; waiting...\n");
      mem_r = mem_.load();
      while ((imm_.current_memtable_num() >= config::Immutable_StopWritesTrigger || versions_->NumLevelFiles(0) >=
             config::kL0_StopWritesTrigger) && seq_num > mem_r->Getlargest_seq_supposed()) {
        assert(seq_num > mem_r->GetFirstseq());
//        std::cout << "Writer is going to wait current immutable number " << (imm_.current_memtable_num()) << " Level 0 file number "
//                  << (versions_->NumLevelFiles(0)) <<std::endl;
        write_stall_cv.wait(lck);
//        printf("thread was waked up\n");
        mem_r = mem_.load();
      }
//      imm_mtx.unlock();
    } else if(level0_filenum > config::kL0_SlowdownWritesTrigger && !delayed){
      env_->SleepForMicroseconds(1000);
      delayed = true;
    }else{
      std::unique_lock<std::mutex> l(superversion_memlist_mtx);
//      assert(locked == false);
#ifndef NDEBUG
      while(true){
        if (!locked)
          break;
      }

      locked = true;
#endif
      mem_r = mem_.load();
      //After aquire the lock check the status again
      if (imm_.current_memtable_num() <= config::Immutable_StopWritesTrigger&&
          versions_->NumLevelFiles(0) <= config::kL0_StopWritesTrigger &&
          seq_num > mem_r->Getlargest_seq_supposed()){
        assert(versions_->PrevLogNumber() == 0);
        MemTable* temp_mem = new MemTable(internal_comparator_);
        uint64_t last_mem_seq = mem_r->Getlargest_seq_supposed();
        //The memtable seq barrier is (  ];
        temp_mem->SetFirstSeq(last_mem_seq+1);
        // starting from this sequenctial number, the data should write the the new memtable
        // set the immutable as seq_num - 1
        temp_mem->SetLargestSeq(last_mem_seq + MEMTABLE_SEQ_SIZE);
        temp_mem->Ref();
        mem_r->SetFlushState(MemTable::FLUSH_REQUESTED);
        mem_.store(temp_mem);
        //set the flush flag for imm
        assert(imm_.current_memtable_num() <= config::Immutable_StopWritesTrigger);
        imm_.Add(mem_r);
        has_imm_.store(true, std::memory_order_release);
        InstallSuperVersion();
        // if we have create a new table then the new table will definite be
        // the table we will write.
        mem_r = temp_mem;
//        imm_mtx.unlock();
        MaybeScheduleFlushOrCompaction();
#ifndef NDEBUG
        locked = false;
#endif
        return s;
      }
#ifndef NDEBUG
      locked = false;
#endif
//      imm_mtx.unlock();
      l.unlock();
    }
    mem_r = mem_.load();
    // For the safety concern (such as the thread get context switch)
    // the mem_ may not be the one this table should write, need to go through
    // the table searching procedure below.
  }
  //if not which table should this writer need to write?
  while(true){
    if (seq_num >= mem_r->GetFirstseq() && seq_num <= mem_r->Getlargest_seq_supposed()){
      return s;
    }else {
      // get the snapshot for imm then check it so that this memtable pointer is guarantee
      // to be the one this thread want.
      // TODO: use imm_mtx to control the access.
      std::unique_lock<std::mutex> l(superversion_memlist_mtx);
      mem_r = imm_.PickMemtablesSeqBelong(seq_num);
      if (mem_r != nullptr)
        return s;
    }
  }
}
// TOTHINK The write batch should not too large. other wise the wait function may
// memtable could overflow even before the actual write.
// ---------------Lock free----------------
//Status DBImpl::PickupTableToWrite(bool force, uint64_t seq_num, MemTable*& mem_r) {
//  Status s = Status::OK();
//  //Get a snapshot it is vital for the CAS but not vital for the wait logic.
//  mem_r = mem_.load();
//  size_t counter = 0;
//  int sleep_counter =0;
//  // First check whether we need to switch the table.
//  while(seq_num > mem_r->Getlargest_seq_supposed()){
//    //before switch the table we need to check whether there is enough room
//    // for a new table.
//    if (imm_.load() != nullptr) {
//      // We have filled up the current memtable, but the previous
//      // one is still being compacted, so we wait.
//      // the wait will never get signalled.
//
//      // We check the imm again in the while loop, because the state may have already been changed before you acquire the Lock.
////      undefine_mutex.Lock();
////      Log(options_.info_log, "Current memtable full; waiting...\n");
////      mem_r = mem_.load();
////      while (imm_.load() != nullptr && seq_num > mem_r->Getlargest_seq_supposed()) {
//        assert(seq_num > mem_r->GetFirstseq());
////        usleep(1);
//        counter++;
//
//        if (counter>200){
//          if (sleep_counter % 1000 == 0)
//            printf("sleep counter for flush waiting is %d\n", sleep_counter);
//          sleep_counter++;
//
//
//          env_->SleepForMicroseconds(10);
////          usleep(10);
//          counter = 0;
//        }
//
////        mem_r = mem_.load();
////      }
////      undefine_mutex.Unlock();
//    }else if(versions_->NumLevelFiles(0) >=
//             config::kL0_StopWritesTrigger){
//      // if level 0 is contain too much files, just wait here.
//      if (counter>200){
//        if (sleep_counter % 1000 == 0)
//          printf("sleep counter for level 0 waiting is %d\n", sleep_counter);
//        sleep_counter++;
//        env_->SleepForMicroseconds(10);// slightly larger than wait for flushing.
////          usleep(10);
//        counter = 0;
//      }
//    }
//    else{
//      assert(versions_->PrevLogNumber() == 0);
//      MemTable* temp_mem = new MemTable(internal_comparator_);
//      uint64_t last_mem_seq = mem_r->Getlargest_seq_supposed();
//      temp_mem->SetFirstSeq(last_mem_seq+1);
//      // starting from this sequenctial number, the data should write the the new memtable
//      // set the immutable as seq_num - 1
//      temp_mem->SetLargestSeq(last_mem_seq + MEMTABLE_SEQ_SIZE);
//      temp_mem->Ref();
//      mem_r->SetFlushState(MemTable::FLUSH_REQUESTED);
//
//      // CAS strong means that one thread will definitedly win under the concurrent,
//      // if it is weak then after the metable is full all the threads may gothrough the while
//      // loop multiple times.
//      if(mem_.compare_exchange_strong(mem_r, temp_mem)){
//        memtable_counter.fetch_add(1);
//        has_imm_.store(true, std::memory_order_release);
//
//        force = false;  // Do not force another compaction if have room
//
//        //set the flush flag for imm
////        assert(imm_.load()->Get_seq_count() == MEMTABLE_SEQ_SIZE);
////        assert(mem_r->Get_seq_count() == MEMTABLE_SEQ_SIZE);
//        assert(imm_.load() == nullptr);
//        imm_.store(mem_r);
//        MaybeScheduleFlushOrCompaction();
//        mem_r = temp_mem;
//        return s;
//      }else{
//        temp_mem->SimpleDelete();
//
//      }
//    }
//    mem_r = mem_.load();
//    // For the safety concern (such as the thread get context switch)
//    // the mem_ may not be the one this table should write, need to go through
//    // the table searching procedure below.
//  }
//  //if not which table should this writer need to write?
//  while(true){
//    if (seq_num >= mem_r->GetFirstseq() && seq_num <= mem_r->Getlargest_seq_supposed()){
//      return s;
//    }else {
//      // get the snapshot for imm then check it so that this memtable pointer is guarantee
//      // to be the one this thread want.
//      mem_r = imm_.load();
//      assert(imm_.load()!= nullptr);
//      assert(MEMTABLE_SEQ_SIZE - mem_r->Get_seq_count() <= 4);
//      printf("write to imm table");
//      if (seq_num >= mem_r->GetFirstseq() && seq_num <= mem_r->Getlargest_seq_supposed()) {
//        return s;
//      }
//    }
//  }
//}
// REQUIRES: undefine_mutex is held
// REQUIRES: this thread is currently at the front of the writer queue
//Status DBImpl::MakeRoomForWrite(bool force, uint64_t seq_num, MemTable*& mem_r) {
////  undefine_mutex.AssertHeld();
////  assert(!writers_.empty());
//  bool allow_delay = !force;
//  Status s = Status::OK();
//
//  while (true) {
//    mem_r = mem_.load();
//    if (!bg_error_.ok()) {
//      // Yield previous error
//      s = bg_error_;
//      break;
////    } else if (allow_delay && versions_->NumLevelFiles(0) >=
////                                  config::kL0_SlowdownWritesTrigger) {
////      // We are getting close to hitting a hard limit on the number of
////      // L0 files.  Rather than delaying a single write by several
////      // seconds when we hit the hard limit, start delaying each
////      // individual write by 1ms to reduce latency variance.  Also,
////      // this delay hands over some CPU to the compaction thread in
////      // case it is sharing the same core as the writer.
//////      undefine_mutex.Unlock();
//////      env_->SleepForMicroseconds(1000);
//////      allow_delay = false;  // Do not delay a single write more than once
//////      undefine_mutex.Lock();
//    } else if (seq_num <= mem_r->GetFirstseq()) {
//      assert(imm_.load()!= nullptr);
//      mem_r = imm_.load();
//      break;
//    } else if (!force &&
//               (seq_num <= mem_r->Getlargest_seq_supposed())) {
//      // There is room in current memtable
//      break;
//
//    } else if (imm_.load() != nullptr) {
//      // We have filled up the current memtable, but the previous
//      // one is still being compacted, so we wait.
//      // the wait will never get signalled.
//
//      // We check the imm again in the while loop, because the state may have already
//      // been changed before you acquire the Lock.
//      undefine_mutex.Lock();
//      Log(options_.info_log, "Current memtable full; waiting...\n");
//      while (imm_.load() != nullptr){
//        background_work_finished_signal_.Wait();
//      }
//      undefine_mutex.Unlock();
//
//
////    } else if (versions_->NumLevelFiles(0) >= config::kL0_StopWritesTrigger) {
////      // There are too many level-0 files.
////      Log(options_.info_log, "Too many L0 files; waiting...\n");
////      background_work_finished_signal_.Wait();
//    } else {
//      // Attempt to switch to a new memtable and trigger compaction of old
//      assert(versions_->PrevLogNumber() == 0);
//
//
////      mem_switching.store(true);
//
//      MemTable* temp_mem = new MemTable(internal_comparator_);
//      uint64_t last_mem_seq = mem_r->Getlargest_seq_supposed();
//      temp_mem->SetFirstSeq(last_mem_seq);
//      // starting from this sequenctial number, the data should write the the new memtable
//      // set the immutable as seq_num - 1
//      temp_mem->SetLargestSeq(last_mem_seq - 1 + MEMTABLE_SEQ_SIZE);
//      temp_mem->Ref();
//      mem_r->SetFlushState(MemTable::FLUSH_REQUESTED);
//
//      //CAS strong means that one thread will definitedly win under the concurrent,
//      // if it is weak then after the metable is full all the threads may gothrough the while
//      // loop multiple times.
//      if(mem_.compare_exchange_strong(mem_r, temp_mem)){
//        has_imm_.store(true, std::memory_order_release);
//
//        force = false;  // Do not force another compaction if have room
//
//        //set the flush flag for imm
//        imm_.store(mem_r);
//        MaybeScheduleFlushOrCompaction();
//      }else{
//        temp_mem->Unref();
//      };
//
//    }
//  }
//  return s;
//}

// REQUIRES: Writer list must be non-empty
// REQUIRES: First writer must have a non-null batch
WriteBatch* DBImpl::BuildBatchGroup(Writer** last_writer) {
//  undefine_mutex.AssertHeld();
  assert(!writers_.empty());
  Writer* first = writers_.front();
  WriteBatch* result = first->batch;
  assert(result != nullptr);

  size_t size = WriteBatchInternal::ByteSize(first->batch);

  // Allow the group to grow up to a maximum size, but if the
  // original write is small, limit the growth so we do not slow
  // down the small write too much.
  size_t max_size = 1 << 20;
  if (size <= (128 << 10)) {
    max_size = size + (128 << 10);
  }

  *last_writer = first;
  std::deque<Writer*>::iterator iter = writers_.begin();
  ++iter;  // Advance past "first"
  for (; iter != writers_.end(); ++iter) {
    Writer* w = *iter;
    if (w->sync && !first->sync) {
      // Do not include a sync write into a batch handled by a non-sync write.
      break;
    }

    if (w->batch != nullptr) {
      size += WriteBatchInternal::ByteSize(w->batch);
      if (size > max_size) {
        // Do not make batch too big
        break;
      }

      // Append to *result
      if (result == first->batch) {
        // Switch to temporary batch instead of disturbing caller's batch
        result = tmp_batch_;
        assert(WriteBatchInternal::Count(result) == 0);
        WriteBatchInternal::Append(result, first->batch);
      }
      WriteBatchInternal::Append(result, w->batch);
    }
    *last_writer = w;
  }
  return result;
}



bool DBImpl::GetProperty(const Slice& property, std::string* value) {
  value->clear();
  if (property == Slice("TimberSaw.flexcomp-stats")) {
    *value = FlexCompStats::Get().Snapshot(RDMA_Manager::node_id);
    return true;
  }
  if (property == Slice("TimberSaw.version-space")) {
    *value = versions_->SpaceSnapshotJSON();
    return true;
  }

//  MutexLock l(&undefine_mutex);
  MemTable* mem = mem_.load();
//  MemTableListVersion* imm = imm_->current();
  Slice in = property;
  Slice prefix("TimberSaw.");
  if (!in.starts_with(prefix)) return false;
  in.remove_prefix(prefix.size());

  if (in.starts_with("num-files-at-level")) {
    in.remove_prefix(strlen("num-files-at-level"));
    uint64_t level;
    bool ok = ConsumeDecimalNumber(&in, &level) && in.empty();
    if (!ok || level >= config::kNumLevels) {
      return false;
    } else {
      char buf[100];
      std::snprintf(buf, sizeof(buf), "%d",
                    versions_->NumLevelFiles(static_cast<int>(level)));
      *value = buf;
      return true;
    }
  } else if (in == "stats") {
    char buf[200];
    std::snprintf(buf, sizeof(buf),
                  "                               Compactions\n"
                  "Level  Files Size(MB) Time(sec) Read(MB) Write(MB)\n"
                  "--------------------------------------------------\n");
    value->append(buf);
    for (int level = 0; level < config::kNumLevels; level++) {
      int files = versions_->NumLevelFiles(level);
      if (stats_[level].micros > 0 || files > 0) {
        std::snprintf(buf, sizeof(buf), "%3d %8d %8.0f %9.0f %8.0f %9.0f\n",
                      level, files, versions_->NumLevelBytes(level) / 1048576.0,
                      stats_[level].micros / 1e6,
                      stats_[level].bytes_read / 1048576.0,
                      stats_[level].bytes_written / 1048576.0);
        value->append(buf);
      }
    }
    return true;
  } else if (in == "sstables") {
    *value = versions_->current()->DebugString();
    return true;
  } else if (in == "approximate-memory-usage" ||
             in == "memory-usage-breakdown") {
    const size_t mutable_memtable_usage =
        mem ? mem->ApproximateMemoryUsage() : 0;
    const size_t immutable_memtable_usage =
        imm_.ApproximateMemoryUsageExcludingLast();
    const size_t memtable_usage =
        mutable_memtable_usage + immutable_memtable_usage;
    const size_t table_cache_entries =
        table_cache_ != nullptr ? table_cache_->EntryCount() : 0;
    const size_t table_cache_local_usage =
        table_cache_ != nullptr ? table_cache_->TotalLocalBytes() : 0;
    const size_t data_cache_usage =
        options_.block_cache != nullptr ? options_.block_cache->TotalCharge() : 0;
    const size_t total_usage =
        memtable_usage + table_cache_local_usage + data_cache_usage;

    if (in == "memory-usage-breakdown") {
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
          static_cast<unsigned long long>(memtable_usage),
          static_cast<unsigned long long>(mutable_memtable_usage),
          static_cast<unsigned long long>(immutable_memtable_usage),
          static_cast<unsigned long long>(table_cache_entries),
          static_cast<unsigned long long>(table_cache_local_usage),
          static_cast<unsigned long long>(data_cache_usage),
          static_cast<unsigned long long>(total_usage));
      value->append(buf);
      return true;
    }

    char buf[50];
    std::snprintf(buf, sizeof(buf), "%llu",
                  static_cast<unsigned long long>(total_usage));
    value->append(buf);
    return true;
  }

  return false;
}

void DBImpl::GetApproximateSizes(const Range* range, int n, uint64_t* sizes) {
  // TODO(opt): better implementation
  MutexLock l(&undefine_mutex);
  Version* v = versions_->current();
//  v->Ref(0);

  for (int i = 0; i < n; i++) {
    // Convert user_key into a corresponding internal key.
    InternalKey k1(range[i].start, kMaxSequenceNumber, kValueTypeForSeek);
    InternalKey k2(range[i].limit, kMaxSequenceNumber, kValueTypeForSeek);
    uint64_t start = versions_->ApproximateOffsetOf(v, k1);
    uint64_t limit = versions_->ApproximateOffsetOf(v, k2);
    sizes[i] = (limit >= start ? limit - start : 0);
  }

  v->Unref(0);
}


// Default implementations of convenience methods that subclasses of DB
// can call if they wish
Status DB::Put(const WriteOptions& opt, const Slice& key, const Slice& value) {
  WriteBatch batch;
  batch.Put(key, value);
  return Write(opt, &batch);
}

Status DB::Delete(const WriteOptions& opt, const Slice& key) {
  WriteBatch batch;
  batch.Delete(key);
  return Write(opt, &batch);
}

DB::~DB() = default;

Status DB::Open(const Options& options, const std::string& dbname, DB** dbptr) {
  *dbptr = nullptr;

  if (options.StringShardInfo == nullptr){
    //If it is not sharded
    DBImpl* impl = new DBImpl(options, dbname);
    impl->undefine_mutex.Lock();
    VersionEdit edit(0);
    // Recover handles create_if_missing, error_if_exists
    bool save_manifest = false;
    Status s = impl->Recover(&edit, &save_manifest);
    if (s.ok() && impl->mem_ == nullptr) {
      // Create new log and a corresponding memtable.
      uint64_t new_log_number = impl->versions_->NewFileNumber();
      WritableFile* lfile;
      s = options.env->NewWritableFile(LogFileName(dbname, new_log_number),
                                       &lfile);
      if (s.ok()) {
        edit.SetLogNumber(new_log_number);
        impl->logfile_ = lfile;
        impl->logfile_number_ = new_log_number;
        impl->log_ = new log::Writer(lfile);
        impl->mem_ = new MemTable(impl->internal_comparator_);
        impl->mem_.load()->SetFirstSeq(0);
        impl->mem_.load()->SetLargestSeq(MEMTABLE_SEQ_SIZE-1);
        impl->mem_.load()->Ref();
      }
    }
    if (s.ok() && save_manifest) {
      edit.SetPrevLogNumber(0);  // No older logs needed after recovery.
      edit.SetLogNumber(impl->logfile_number_);
      //    std::unique_lock<std::mutex> lck(impl->versionset_mtx,std::defer_lock);
      s = impl->versions_->LogAndApply(&edit);
    }
    if (s.ok()) {
      //    impl->RemoveObsoleteFiles();
      impl->MaybeScheduleFlushOrCompaction();
    }
    impl->InstallSuperVersion();
    impl->undefine_mutex.Unlock();
    if (s.ok()) {
      assert(impl->mem_ != nullptr);
      *dbptr = impl;
    } else {
      assert(false);
      delete impl;
    }
    return s;
  }else{// If it is sharded.
    Status s;
    uint8_t memory_node_num = Env::Default()->rdma_mg->memory_nodes.size();
    DBImpl_Sharding* impl_with_shards = new DBImpl_Sharding(options, dbname);
    *dbptr = impl_with_shards;
//    int i = 0;
//    uint8_t shard_target_node_id = 2*i;
    for(auto iter : *impl_with_shards->GetShards_pool()){

      DBImpl* impl = iter.second;
      //The node id space are shared by both compute nodes and memory nodes.
      // we need to twice the id.
//      shard_target_node_id = 2*i;
      //TODO: the target node id should be set before we setup the client handling threads.
//      impl->SetTargetnodeid(shard_target_node_id);
//      i++;
//      impl->SetTargetnodeid()
      impl->undefine_mutex.Lock();
      VersionEdit edit(0);
      // Recover handles create_if_missing, error_if_exists
      bool save_manifest = false;
      s = impl->Recover(&edit, &save_manifest);
      if (s.ok() && impl->mem_ == nullptr) {
        // Create new log and a corresponding memtable.
        uint64_t new_log_number = impl->versions_->NewFileNumber();
        WritableFile* lfile;
        s = options.env->NewWritableFile(LogFileName(dbname, new_log_number),
                                         &lfile);
        if (s.ok()) {
          edit.SetLogNumber(new_log_number);
          impl->logfile_ = lfile;
          impl->logfile_number_ = new_log_number;
          impl->log_ = new log::Writer(lfile);
          impl->mem_ = new MemTable(impl->internal_comparator_);
          impl->mem_.load()->SetFirstSeq(0);
          impl->mem_.load()->SetLargestSeq(MEMTABLE_SEQ_SIZE-1);
          impl->mem_.load()->Ref();
        }
      }
      if (s.ok() && save_manifest) {
        edit.SetPrevLogNumber(0);  // No older logs needed after recovery.
        edit.SetLogNumber(impl->logfile_number_);
        //    std::unique_lock<std::mutex> lck(impl->versionset_mtx,std::defer_lock);
        s = impl->versions_->LogAndApply(&edit);
      }
      if (s.ok()) {
        //    impl->RemoveObsoleteFiles();
        impl->MaybeScheduleFlushOrCompaction();
      }
      impl->InstallSuperVersion();
      impl->undefine_mutex.Unlock();
      if (s.ok()) {
          assert(impl->mem_ != nullptr);
      }else{
        delete impl;
      }
    }
    if (s.ok()) {
      //    assert(impl->mem_ != nullptr);
//      assert(false);
      *dbptr = impl_with_shards;
    } else {
      assert(false);
      delete impl_with_shards;

    }
    return s;
  }


}

Snapshot::~Snapshot() = default;

Status DestroyDB(const std::string& dbname, const Options& options) {
  Env* env = options.env;
  std::vector<std::string> filenames;
  Status result = env->GetChildren(dbname, &filenames);
  if (!result.ok()) {
    // Ignore error in case directory does not exist
    return Status::OK();
  }

  FileLock* lock;
  const std::string lockname = LockFileName(dbname);
  result = env->LockFile(lockname, &lock);
  if (result.ok()) {
    uint64_t number;
    FileType type;
    for (size_t i = 0; i < filenames.size(); i++) {
      if (ParseFileName(filenames[i], &number, &type) &&
          type != kDBLockFile) {  // Lock file will be deleted at end
        Status del = env->RemoveFile(dbname + "/" + filenames[i]);
        if (result.ok() && !del.ok()) {
          result = del;
        }
      }
    }
    env->UnlockFile(lock);  // Ignore error since state is already gone
    env->RemoveFile(lockname);
    env->RemoveDir(dbname);  // Ignore error in case dir contains other files
  }
  return result;
}

}  // namespace TimberSaw
