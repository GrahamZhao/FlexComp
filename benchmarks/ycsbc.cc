#include "util/scan_rdma_stats.h"
#include "util/flexcomp_stats.h"
#include "util/timer.h"
#include "util/ycsb.h"
#include <cmath>
#include <future>
#include <gperftools/profiler.h>
#include <sys/types.h>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <ctime>
#include <thread>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <malloc.h>
#include <sstream>
#include <random>

#include "TimberSaw/cache.h"
#include "db/table_cache.h"
#include "TimberSaw/comparator.h"
#include "TimberSaw/db.h"
#include "TimberSaw/env.h"
#include "TimberSaw/filter_policy.h"
#include "TimberSaw/write_batch.h"
#include "port/port.h"
#include "util/crc32c.h"
#include "util/histogram.h"
#include "util/mutexlock.h"
#include "util/random.h"
#include "util/testutil.h"

static int FLAGS_num = 100000;

static int FLAGS_loads = -1;

static int FLAGS_load_vs_num = 1;

// Number of read operations to do.  If negative, do FLAGS_num reads.
static int FLAGS_reads = -1;

// Number of concurrent threads to run.
static int FLAGS_threads = 1;

// Size of each value
static int FLAGS_value_size = 400;
// Size of each value
static int FLAGS_key_size = 24;
// Arrange to generate values that shrink to this fraction of
// their original size after compression
static double FLAGS_compression_ratio = 0.5;

// Print histogram of operation timings
static bool FLAGS_histogram = false;

// print throughput for every 2 MIllion batch
static bool FLAGS_batchprint = false;

// Count the number of string comparisons performed
static bool FLAGS_comparisons = false;

// Number of bytes to buffer in memtable before compacting
// (initialized to default value by "main")
static int FLAGS_write_buffer_size = 0;

// Number of bytes written to each file.
// (initialized to default value by "main")
static int FLAGS_max_file_size = 0;

// Approximate size of user data packed per block (before compression.
// (initialized to default value by "main")
static int FLAGS_block_size = 0;

// Number of bytes to use as a table_cache of uncompressed data.
// Negative means use no table_cache.
static int FLAGS_cache_size = 1 * 1024 * 1024 * 1024ull;

// Maximum number of files to keep open at the same time (use default if == 0)
static int FLAGS_open_files = 0;

static int FLAGS_block_restart_interval = 1;
// Bloom filter bits per key.
// Negative means use default settings.
static int FLAGS_bloom_bits = 10;

// Common key prefix length.
static int FLAGS_key_prefix = 0;

// If true, do not destroy the existing database.  If you set this
// flag and also specify a benchmark that wants a fresh database, that
// benchmark will fail.
static bool FLAGS_use_existing_db = false;

// if larger than 0, the compute node will always have this number of shards no matter how many memory
// nodes are there. THe shards will be distributed to the memory nodes in a round robin
// manner.
static int FLAGS_fixed_compute_shards_num = 0;
// whether the writer threads aware of the NUMA archetecture.
static bool FLAGS_enable_numa = false;
// If true, reuse existing log/MANIFEST files when re-opening a database.
static bool FLAGS_reuse_logs = false;

// Use the db with the following name.
static const char *FLAGS_db = nullptr;

static int FLAGS_readwritepercent = 90;
static int FLAGS_ops_between_duration_checks = 2000;
static int FLAGS_duration = 0;

using namespace TimberSaw;
TimberSaw::Env *g_env = nullptr;
TimberSaw::RDMA_Manager *rdma_mg = nullptr;
Cache *cache_;
const FilterPolicy *filter_policy_;

uint64_t number_of_key_total;
uint64_t number_of_key_per_compute;
uint64_t number_of_key_per_shard;

uint64_t perload_ops;
uint64_t tran_ops;

class CountComparator : public Comparator
{
public:
    CountComparator(const Comparator *wrapped) : wrapped_(wrapped) {}
    ~CountComparator() override {}
    int Compare(const Slice &a, const Slice &b) const override
    {
        count_.fetch_add(1, std::memory_order_relaxed);
        return wrapped_->Compare(a, b);
    }
    const char *Name() const override { return wrapped_->Name(); }
    void FindShortestSeparator(std::string *start,
                               const Slice &limit) const override
    {
        wrapped_->FindShortestSeparator(start, limit);
    }

    void FindShortSuccessor(std::string *key) const override
    {
        return wrapped_->FindShortSuccessor(key);
    }

    size_t comparisons() const { return count_.load(std::memory_order_relaxed); }

    void reset() { count_.store(0, std::memory_order_relaxed); }

private:
    mutable std::atomic<size_t> count_{0};
    const Comparator *const wrapped_;
};

CountComparator count_comparator_(BytewiseComparator());

// #define COMPUTE_ID 0
#define MAX_MACHINE_NUM 8
using Value = uint64_t;

// #define USE_CORO
#define DMTREE_LATENCY
#define DMTREE_MAX_LATENCY_SIZE 100000

// 协程是否需要实现
DB *db_;
WriteOptions write_options_;

uint64_t num_threads = 0;
int kCoroCnt = 4;
int kNodeCount = 7;
int kComputeNodeCount = 6;
int kMemoryNodeCount = 1;

using namespace std;
using namespace sds;
using OpRecord = util::OpRecord;

vector<uint64_t> all_keys;
bool rehash_key_ = true;
util::WorkloadBuilder *builder_[MAX_THREAD_NUM];

#ifdef DMTREE_LATENCY
uint64_t exeTime[MAX_THREAD_NUM][kMaxCoro];
struct timespec time_start[MAX_THREAD_NUM][kMaxCoro];
struct timespec time_end[MAX_THREAD_NUM][kMaxCoro];

double request_latency[MAX_THREAD_NUM][kMaxCoro];
uint64_t dis_latency[MAX_THREAD_NUM][kMaxCoro][DMTREE_MAX_LATENCY_SIZE];
uint64_t max_latency_ns[MAX_THREAD_NUM][kMaxCoro];
uint64_t over_1ms_latency_count[MAX_THREAD_NUM][kMaxCoro];
uint64_t over_10ms_latency_count[MAX_THREAD_NUM][kMaxCoro];

constexpr uint64_t kLatencyBucketWidthNs = 100;
constexpr uint64_t kOneMillisecondNs = 1000000;
constexpr uint64_t kTenMillisecondsNs = 10000000;

#ifdef CLOCK_MONOTONIC_RAW
constexpr clockid_t kLatencyClock = CLOCK_MONOTONIC_RAW;
#else
constexpr clockid_t kLatencyClock = CLOCK_MONOTONIC;
#endif
#endif

thread_local uint64_t thread_finish_ops;
thread_local uint64_t thread_finish_coros;
atomic<uint64_t> finish_thread_count;

atomic<uint64_t> load_count;

// update-only stability experiment: time-based RUN + post-run observation.
static uint64_t g_run_seconds = 0;
static uint64_t g_post_run_seconds = 0;
static std::atomic<uint64_t> g_run_deadline_ns{0};
static uint64_t g_update_rate_per_cn = 0;
static uint64_t g_pacing_start_ns = 0;
static std::atomic<uint64_t> g_pacing_ticket{0};
static std::atomic<uint64_t> g_run_ops{0};
static std::atomic<uint64_t> g_load_key_count{0};
static std::atomic<uint64_t> g_load_key_container_bytes{0};
static std::atomic<uint64_t> g_load_key_char_capacity_bytes{0};
static std::atomic<uint64_t> g_update_failures{0};
static std::atomic<int> g_phase{0};  // 0 load, 1 run, 2 post_run
static std::atomic<bool> g_stats_stop{false};

static uint64_t MonoNanos() {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ull + ts.tv_nsec;
}
static bool WaitForUpdateSlot() {
  if (g_update_rate_per_cn == 0) return true;
  const uint64_t ticket = g_pacing_ticket.fetch_add(1, std::memory_order_relaxed);
  const uint64_t target = g_pacing_start_ns + (ticket * 1000000000ull) / g_update_rate_per_cn;
  if (target >= g_run_deadline_ns.load(std::memory_order_relaxed)) return false;
  const struct timespec when = {static_cast<time_t>(target / 1000000000ull),
                               static_cast<long>(target % 1000000000ull)};
  while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &when, nullptr) == EINTR) {}
  return MonoNanos() < g_run_deadline_ns.load(std::memory_order_relaxed);
}
static uint64_t WallMillis() {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000ull + ts.tv_nsec / 1000000;
}
uint64_t rdma_cnt[MAX_THREAD_NUM][MAX_MACHINE_NUM];
uint64_t rdma_bw[MAX_THREAD_NUM][MAX_MACHINE_NUM];


void saveKeysToFile(const std::string& filename) {
    for(uint64_t i = 0; i < perload_ops + tran_ops + 1024; i++) {
        uint64_t key = i;
        if (rehash_key_) {
            key = util::FNVHash64(key);
        }
        all_keys.push_back(key);
    }
    sort(all_keys.begin(), all_keys.end());
    std::ofstream outfile(filename, std::ios::binary);  
    if (!outfile) {  
        std::cerr << "can not write to file" << filename << std::endl;  
        return;  
    }  

    size_t size = all_keys.size();  
    outfile.write(reinterpret_cast<const char*>(&size), sizeof(size));  
    outfile.write(reinterpret_cast<const char*>(all_keys.data()), size * sizeof(uint64_t));  

    std::cout << "save to file: " << filename << std::endl;  
}  

bool loadKeysFromFile(const std::string& filename) {  
    std::ifstream infile(filename, std::ios::binary);  
    if (!infile) {  
        std::cerr << "can not read from file" << filename << std::endl;  
        return false;  
    }  

    size_t size;  
    infile.read(reinterpret_cast<char*>(&size), sizeof(size));  

    all_keys.resize(size);  
    infile.read(reinterpret_cast<char*>(all_keys.data()), size * sizeof(uint64_t));  

    if (infile.gcount() != size * sizeof(uint64_t)) {  
        std::cerr << "read file error" << std::endl;  
        return false;  
    }  

    std::cout << "read from file: " << filename << std::endl;  
    return true;  
}  

void reset()
{
    cout << "A part finished." << endl;
    for (int i = 0; i < MAX_THREAD_NUM; i++)
    {
        for (int j = 0; j < MAX_MACHINE_NUM; j++)
        {
            rdma_cnt[i][j] = 0;
            rdma_bw[i][j] = 0;
        }
    }
#ifdef DMTREE_LATENCY
    for (int i = 0; i < MAX_THREAD_NUM; i++)
    {
        for (int j = 0; j < kMaxCoro; j++)
        {
            request_latency[i][j] = 0;
            memset(dis_latency[i][j], 0, sizeof(dis_latency[i][j]));
            max_latency_ns[i][j] = 0;
            over_1ms_latency_count[i][j] = 0;
            over_10ms_latency_count[i][j] = 0;
        }
    }
#endif
}

#ifdef DMTREE_LATENCY
struct LatencyStats
{
    uint64_t sample_count = 0;
    uint64_t over_1ms_count = 0;
    uint64_t over_10ms_count = 0;
    double avg_latency_us = 0;
    double p75_latency_us = 0;
    double p90_latency_us = 0;
    double p99_latency_us = 0;
    double p999_latency_us = 0;
    double p9999_latency_us = 0;
    double max_latency_us = 0;
};

double bucket_to_latency_us(size_t bucket_idx)
{
    return (static_cast<double>(bucket_idx) + 0.5) * 0.1;
}

double percentile_latency_us(const std::vector<uint64_t> &latency_histogram,
                             uint64_t sample_count,
                             double percentile)
{
    if (sample_count == 0)
    {
        return 0;
    }

    uint64_t target_rank = static_cast<uint64_t>(std::ceil(percentile * sample_count));
    if (target_rank == 0)
    {
        target_rank = 1;
    }

    uint64_t cumulative_count = 0;
    for (size_t bucket_idx = 0; bucket_idx < latency_histogram.size(); ++bucket_idx)
    {
        cumulative_count += latency_histogram[bucket_idx];
        if (cumulative_count >= target_rank)
        {
            return bucket_to_latency_us(bucket_idx);
        }
    }

    return bucket_to_latency_us(latency_histogram.size() - 1);
}

LatencyStats collect_latency_stats(uint64_t thread_cnt)
{
    LatencyStats stats;
    std::vector<uint64_t> merged_latency_histogram(DMTREE_MAX_LATENCY_SIZE, 0);
    double total_latency_ns = 0;

    for (uint64_t thread_idx = 0; thread_idx < thread_cnt; ++thread_idx)
    {
        for (int coro_idx = 0; coro_idx < kMaxCoro; ++coro_idx)
        {
            total_latency_ns += request_latency[thread_idx][coro_idx];
            stats.over_1ms_count += over_1ms_latency_count[thread_idx][coro_idx];
            stats.over_10ms_count += over_10ms_latency_count[thread_idx][coro_idx];
            stats.max_latency_us = std::max(
                stats.max_latency_us,
                static_cast<double>(max_latency_ns[thread_idx][coro_idx]) / 1000.0);
            for (size_t bucket_idx = 0; bucket_idx < DMTREE_MAX_LATENCY_SIZE; ++bucket_idx)
            {
                merged_latency_histogram[bucket_idx] += dis_latency[thread_idx][coro_idx][bucket_idx];
            }
        }
    }

    for (const auto &bucket_count : merged_latency_histogram)
    {
        stats.sample_count += bucket_count;
    }

    if (stats.sample_count == 0)
    {
        return stats;
    }

    stats.avg_latency_us = total_latency_ns / stats.sample_count / 1000.0;
    stats.p75_latency_us = percentile_latency_us(merged_latency_histogram, stats.sample_count, 0.75);
    stats.p90_latency_us = percentile_latency_us(merged_latency_histogram, stats.sample_count, 0.90);
    stats.p99_latency_us = percentile_latency_us(merged_latency_histogram, stats.sample_count, 0.99);
    stats.p999_latency_us = percentile_latency_us(merged_latency_histogram, stats.sample_count, 0.999);
    stats.p9999_latency_us = percentile_latency_us(merged_latency_histogram, stats.sample_count, 0.9999);
    return stats;
}

void start_latency_measurement(int th_id, int coro_id = 0)
{
    clock_gettime(kLatencyClock, &time_start[th_id][coro_id]);
}

void finish_latency_measurement(int th_id, int coro_id = 0)
{
    clock_gettime(kLatencyClock, &time_end[th_id][coro_id]);

    int64_t latency_ns =
        (static_cast<int64_t>(time_end[th_id][coro_id].tv_sec) -
         static_cast<int64_t>(time_start[th_id][coro_id].tv_sec)) *
            1000000000LL +
        (static_cast<int64_t>(time_end[th_id][coro_id].tv_nsec) -
         static_cast<int64_t>(time_start[th_id][coro_id].tv_nsec));

    if (latency_ns < 0)
    {
        return;
    }

    exeTime[th_id][coro_id] = static_cast<uint64_t>(latency_ns);
    request_latency[th_id][coro_id] += exeTime[th_id][coro_id];
    max_latency_ns[th_id][coro_id] = std::max(max_latency_ns[th_id][coro_id], exeTime[th_id][coro_id]);
    if (exeTime[th_id][coro_id] > kOneMillisecondNs)
    {
        over_1ms_latency_count[th_id][coro_id]++;
    }
    if (exeTime[th_id][coro_id] > kTenMillisecondsNs)
    {
        over_10ms_latency_count[th_id][coro_id]++;
    }

    uint64_t latency_bucket = exeTime[th_id][coro_id] / kLatencyBucketWidthNs;
    if (latency_bucket >= DMTREE_MAX_LATENCY_SIZE)
    {
        // cout << "long time " << exeTime[th_id][coro_id] << " ns" << endl;
        latency_bucket = DMTREE_MAX_LATENCY_SIZE - 1;
    }
    dis_latency[th_id][coro_id][latency_bucket]++;
}
#endif

std::string build_key_str(uint64_t key)
{
    auto k = all_keys[key];
    auto str = std::to_string(k);
    if (str.size() < FLAGS_key_size)
    {
        return std::string(FLAGS_key_size - str.size(), '0') + str;
    }
    else
    {
        return str.substr(0, FLAGS_key_size);
    }
}

// Helper for quickly generating random data.
class RandomGenerator {
 private:
  std::string data_;
  int pos_;

 public:
  RandomGenerator() {
    // We use a limited amount of data over and over again and ensure
    // that it is larger than the compression window (32KB), and also
    // large enough to serve all typical value sizes we want to write.
    Random rnd(301);
    std::string piece;
    while (data_.size() < 1048576) {
      // Add a short fragment that is as compressible as specified
      // by FLAGS_compression_ratio.
      // test::CompressibleString(&rnd, FLAGS_compression_ratio, 100, &piece);
      data_.append("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    }
    pos_ = 0;
  }

  Slice Generate(size_t len) {
    if (pos_ + len > data_.size()) {
      pos_ = 0;
      assert(len < data_.size());
    }
    pos_ += len;
    return Slice(data_.data() + pos_ - len, len);
  }
};

// 将模板参数改为 <char[]> 移除 const
Slice AllocateKey(std::unique_ptr<char[]>* key_guard, size_t key_size) {
    char* data = new char[key_size];
    key_guard->reset(data); // 🌟 这样 unique_ptr 内部 100% 调用 delete[]
    return Slice(key_guard->get(), key_size);
}

void do_transaction(int th_id, Slice &key, RandomGenerator &a)
{
    auto &builder = builder_[th_id];

#ifdef DMTREE_LATENCY
    start_latency_measurement(th_id);
#endif
    OpRecord record;
    builder->fill_record(record);
    write_options_ = WriteOptions();
    ReadOptions options;

    uint64_t node_id = (TimberSaw::RDMA_Manager::node_id - 1) / 2;
    if (record.type != util::INSERT) {
        record.key = record.key % (perload_ops / rdma_mg->compute_nodes.size()) + node_id * number_of_key_per_compute;
    }

    Status s;
    auto k = build_key_str(record.key);
    key.Reset(k.c_str(), FLAGS_key_size);
    if(key.size() != FLAGS_key_size) {
        cout << "error " << key.ToString().c_str() << std::endl;
    }

    int rc;
    if (record.type == util::INSERT)
    {
        Value value = 12;
        s = db_->Put(write_options_, key, a.Generate(FLAGS_value_size));
        if (!s.ok())
        {
            cout << "Not insert " << key.ToString().c_str() << std::endl;
        }
    }
    if (record.type == util::READ)
    {
        string value;
        if (!db_->Get(options, key, &value).ok())
        {
            // cout << "Not find " << key.ToString().c_str() << std::endl;
        }
    }
    if (record.type == util::UPDATE)
    {
        Value value = 12;
        s = db_->Put(write_options_, key, a.Generate(FLAGS_value_size));
        if (!s.ok()) g_update_failures.fetch_add(1, std::memory_order_relaxed);
    }
    if (record.type == util::SCAN)
    {
        TimberSaw::ScanRdmaScope scan_stats(th_id, record.scan_len);
        std::vector<std::string> results;
        Iterator *iter = db_->NewIterator(options, key);
        {
            TimberSaw::ScanRdmaPhaseScope seek_phase(TimberSaw::ScanRdmaPhase::Seek);
            iter->Seek(key);
        }
        TimberSaw::ScanRdmaStats::CaptureSeekChildren();
        int count = 0;
        while (iter->Valid() && count < record.scan_len)
        {
            Slice value;
            {
                TimberSaw::ScanRdmaPhaseScope value_phase(TimberSaw::ScanRdmaPhase::Value);
                value = iter->value();
            }
            // A lazy value read may fail after positioning succeeded. Do not
            // append an empty/stale result or advance past that failure.
            if (!iter->status().ok()) break;
            results.emplace_back(value.data(), value.size());
            {
                TimberSaw::ScanRdmaPhaseScope next_phase(TimberSaw::ScanRdmaPhase::Next);
                iter->Next();
            }
            count++;
        }
        const Status scan_status = iter->status();
        delete iter;
        scan_stats.Finish(count, scan_status.ok());
    }
    if (record.type == util::READMODIFYWRITE)
    {
        string value;
        if (db_->Get(options, key, &value).ok())
        {
        }
        s = db_->Put(write_options_, key, a.Generate(FLAGS_value_size));
    }

    g_run_ops.fetch_add(1, std::memory_order_relaxed);
#ifdef DMTREE_LATENCY
    finish_latency_measurement(th_id);
#endif
}

std::vector<std::string> build_shuffled_load_keys(uint64_t start, uint64_t num_ops)
{
    std::vector<std::string> keys;
    keys.reserve(num_ops);
    for (uint64_t i = 0; i < num_ops; ++i) {
        keys.push_back(build_key_str(start + i));
    }

    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(keys.begin(), keys.end(), g);

    return keys;
}

uint64_t thread_load_random(const std::vector<std::string> &keys, int th_id)
{
    const uint64_t num_ops = keys.size();

    std::unique_ptr<char[]> key_guard;
    Slice key = AllocateKey(&key_guard, FLAGS_key_size);
    RandomGenerator a;

    uint64_t count = 0;
    cout << "load shuffled key count: " << num_ops << std::endl;
    Status s;

    for (uint64_t i = 0; i < num_ops; ++i)
    {
#ifdef DMTREE_LATENCY
        start_latency_measurement(th_id);
#endif
        if (load_count++ % 100000 == 0)
        {
            printf("load %d times\n", load_count.load());
        }
        // 使用打乱后的 key
        const std::string &k = keys[i];
        assert(k.size() == FLAGS_key_size);
        key.Reset(k.data(), k.size());
        
        if(key.size() != FLAGS_key_size) {
            cout << "error " << key.ToString().c_str() << std::endl;
        }
        s = db_->Put(write_options_, key, a.Generate(FLAGS_value_size));
        if (!s.ok())
        {
            cout << "Not insert " << key.ToString().c_str() << std::endl;
        }
#ifdef DMTREE_LATENCY
        finish_latency_measurement(th_id);
#endif
        count++;
    }
    return count;
}

uint64_t thread_load(uint64_t start, uint64_t num_ops, int th_id)
{
    std::unique_ptr<char[]> key_guard;
    Slice key = AllocateKey(&key_guard, FLAGS_key_size);
    RandomGenerator a;

    uint64_t count = 0;
    cout << "load range: [" << start << "," << start + num_ops << "]"
         << std::endl;
    Status s;

    for (uint64_t i = 0; i < num_ops; ++i)
    {
#ifdef DMTREE_LATENCY
        start_latency_measurement(th_id);
#endif
        if (load_count++ % 100000 == 0)
        {
            printf("load %d times\n", load_count.load());
        }
        auto k = build_key_str(start + i);
        Value value = 12;
        key.Reset(k.c_str(), FLAGS_key_size);
        if(key.size() != FLAGS_key_size) {
            cout << "error " << key.ToString().c_str() << std::endl;
        }
        s = db_->Put(write_options_, key, a.Generate(FLAGS_value_size));
        if (!s.ok())
        {
            cout << "Not insert " << key.ToString().c_str() << std::endl;
        }
#ifdef DMTREE_LATENCY
        finish_latency_measurement(th_id);
#endif
        count++;
    }
    return count;
}

// Both experiments begin RUN immediately after the shared LOAD barrier.
// Keep this helper inert so future callers cannot accidentally warm GETs.
uint64_t thread_warm(uint64_t start, uint64_t num_ops)
{
    (void)start;
    (void)num_ops;
    return 0;
}

uint64_t thread_run(const uint64_t num_ops, const uint64_t tran_ops, int th_id)
{
    TimberSaw::ScanRdmaStats::BeginThread(th_id);
    // dmv->registerThread();
    uint64_t count = 0;

#ifdef USE_CORO
    run_coroutine(num_ops, num_threads, kCoroCnt);
    count += num_ops;
#else
    std::unique_ptr<char[]> key_guard;
    Slice key = AllocateKey(&key_guard, FLAGS_key_size);
    RandomGenerator a;

    if (g_run_seconds == 0) {
        for (uint64_t i = 0; i < num_ops; ++i)
        {
            do_transaction(th_id, key, a);
            count++;
        }
    } else {
        // Time-based RUN: repeat the key quota until the shared deadline.
        while (MonoNanos() < g_run_deadline_ns.load(std::memory_order_relaxed))
        {
            for (uint64_t i = 0; i < num_ops; ++i)
            {
                if (!WaitForUpdateSlot()) break;
                do_transaction(th_id, key, a);
                count++;
                if ((i & 2047) == 2047 &&
                    MonoNanos() >= g_run_deadline_ns.load(std::memory_order_relaxed)) break;
            }
        }
    }
#endif
    TimberSaw::ScanRdmaStats::FlushThread();
    assert(g_run_seconds != 0 || count == num_ops);
    return count;
}

void Open()
{
    assert(db_ == nullptr);
    Options options;
    options.env = g_env;
    options.create_if_missing = !FLAGS_use_existing_db;
    options.block_cache = (FLAGS_cache_size >= 0 ? NewLRUCache(FLAGS_cache_size) : nullptr);
    options.write_buffer_size = FLAGS_write_buffer_size;
    options.max_file_size = FLAGS_max_file_size;
    options.block_size = FLAGS_block_size;
    options.bloom_bits = FLAGS_bloom_bits;
    options.block_restart_interval = FLAGS_block_restart_interval;
    if (FLAGS_comparisons)
    {
        options.comparator = &count_comparator_;
    }
#if TABLE_STRATEGY == 2
    //    options.max_open_files = FLAGS_open_files;

#else
    options.max_open_files = FLAGS_open_files;

#endif
    options.filter_policy = (FLAGS_bloom_bits >= 0
                           ? NewBloomFilterPolicy(FLAGS_bloom_bits)
                           : nullptr);
    options.reuse_logs = FLAGS_reuse_logs;
    //
    rdma_mg = Env::Default()->rdma_mg.get();
    // TODO: Keep every compute node have 100 million key range
    // number_of_key_total = FLAGS_num * FLAGS_threads * rdma_mg->compute_nodes.size(); // whole range.
    // number_of_key_per_compute = FLAGS_num * FLAGS_threads;
    number_of_key_total = perload_ops;
    number_of_key_per_compute = (perload_ops + tran_ops) / rdma_mg->compute_nodes.size();

    //    number_of_key_total = FLAGS_num*FLAGS_threads; // whole range.
    //    number_of_key_per_compute =
    //        number_of_key_total /rdma_mg->compute_nodes.size();
    // TODO: compute_shards
    if (FLAGS_fixed_compute_shards_num > 0)
    {
        options.StringShardInfo = new std::vector<std::pair<string, string>>();
        number_of_key_per_shard = number_of_key_per_compute / FLAGS_fixed_compute_shards_num;
        for (int i = 0; i < FLAGS_fixed_compute_shards_num; ++i)
        {
            uint64_t lower_bound = number_of_key_per_compute * (rdma_mg->node_id - 1) / 2 + i * number_of_key_per_shard;
            uint64_t upper_bound = number_of_key_per_compute * (rdma_mg->node_id - 1) / 2 + (i + 1) * number_of_key_per_shard;
            // in case that the number_of_key_per_shard is rounded down.
            if (i == FLAGS_fixed_compute_shards_num - 1)
            {
                upper_bound = number_of_key_per_compute * (rdma_mg->node_id + 1) / 2;
            }
            auto l = build_key_str(lower_bound);
            auto u = build_key_str(upper_bound);
            options.StringShardInfo->emplace_back(l, u);
        }
    }
    else if (rdma_mg->memory_nodes.size() > 1)
    {
        options.ShardInfo = new std::vector<std::pair<Slice, Slice>>();
        number_of_key_per_shard = number_of_key_per_compute / rdma_mg->memory_nodes.size();
        for (int i = 0; i < rdma_mg->memory_nodes.size(); ++i)
        {
            char *data_low = new char[FLAGS_key_size];
            char *data_up = new char[FLAGS_key_size];
            Slice key_low = Slice(data_low, FLAGS_key_size);
            Slice key_up = Slice(data_up, FLAGS_key_size);
            // TODO: 需要界定范围，所以无法采用rehash的key
            uint64_t lower_bound = number_of_key_per_compute * (rdma_mg->node_id - 1) / 2 + i * number_of_key_per_shard;
            uint64_t upper_bound = number_of_key_per_compute * (rdma_mg->node_id - 1) / 2 + (i + 1) * number_of_key_per_shard;
            if (i == rdma_mg->memory_nodes.size() - 1)
            {
                // in case that the number_of_key_pershard round down.
                upper_bound = number_of_key_per_compute * (rdma_mg->node_id + 1) / 2;
            }
            auto l = build_key_str(lower_bound);
            key_low = l;
            auto u = build_key_str(upper_bound);
            key_up = u;
            options.ShardInfo->emplace_back(key_low, key_up);
        }
    }
    for (auto iter : *options.StringShardInfo)
    {
        std::cout << "ashard range :" << iter.second << "~" << iter.first << std::endl;
    }
    Status s = DB::Open(options, FLAGS_db, &db_);
    if (!s.ok())
    {
        std::fprintf(stderr, "open error: %s\n", s.ToString().c_str());
        std::exit(1);
    }
}

// Diagnostic only: distinguish fixed workload buffers from allocator/engine growth.
static uint64_t XmlSize(const std::string& xml, const char* tag) {
  size_t p = xml.rfind(tag);
  if (p == std::string::npos) return 0;
  p = xml.find("size=\"", p);
  return p == std::string::npos ? 0 : std::strtoull(xml.c_str() + p + 6, nullptr, 10);
}
static std::string AllocatorMemoryJSON() {
  char* buffer = nullptr;
  size_t size = 0;
  FILE* stream = open_memstream(&buffer, &size);
  if (stream == nullptr) return "{\"available\":false}";
  const int rc = malloc_info(0, stream);
  const int close_rc = std::fclose(stream);
  if (rc != 0 || close_rc != 0 || buffer == nullptr) {
    std::free(buffer);
    return "{\"available\":false}";
  }
  const std::string xml(buffer, size);
  std::free(buffer);
  const uint64_t heap = XmlSize(xml, "<system type=\"current\"");
  const uint64_t fast = XmlSize(xml, "<total type=\"fast\"");
  const uint64_t rest = XmlSize(xml, "<total type=\"rest\"");
  const uint64_t mapped = XmlSize(xml, "<total type=\"mmap\"");
  const uint64_t free_bytes = fast + rest;
  std::ostringstream out;
  out << "{\"available\":true,\"heap_system_bytes\":" << heap
      << ",\"heap_free_bytes\":" << free_bytes
      << ",\"mmap_allocated_bytes\":" << mapped
      << ",\"allocated_including_overhead_estimate_bytes\":"
      << ((heap > free_bytes ? heap - free_bytes : 0) + mapped) << '}';
  return out.str();
}
static std::string ProcessMemoryJSON() {
  std::ifstream input("/proc/self/status");
  std::string line;
  std::ostringstream out;
  out << '{'; bool first = true;
  while (std::getline(input, line)) {
    const size_t pos = line.find(':');
    if (pos == std::string::npos) continue;
    const std::string name = line.substr(0, pos);
    if (name != "VmRSS" && name != "VmHWM" && name != "RssAnon" &&
        name != "RssFile" && name != "RssShmem" && name != "VmSize") continue;
    if (!first) out << ','; first = false;
    out << '"' << name << "_bytes\":"
        << (std::strtoull(line.c_str() + pos + 1, nullptr, 10) * 1024ull);
  }
  out << '}'; return out.str();
}
static std::string EngineMemoryJSON() {
  std::string text;
  if (!db_->GetProperty("TimberSaw.memory-usage-breakdown", &text))
    return "{\"available\":false}";
  std::istringstream input(text); std::string line;
  std::ostringstream out; out << "{\"available\":true";
  while (std::getline(input, line)) {
    const size_t begin = line.find_first_not_of(' '), colon = line.find(':');
    if (begin == std::string::npos || colon == std::string::npos) continue;
    const std::string key = line.substr(begin, colon - begin);
    if (key != "memtable_bytes" && key != "mutable_memtable_bytes" &&
        key != "immutable_memtable_bytes" && key != "table_cache_entries" &&
        key != "table_cache_local_bytes" && key != "data_cache_bytes" &&
        key != "total_tracked_bytes") continue;
    out << ",\"" << key << "\":"
        << std::strtoull(line.c_str() + colon + 1, nullptr, 10);
  }
  out << '}'; return out.str();
}
static std::string WorkloadMemoryJSON() {
  const uint64_t containers = g_load_key_container_bytes.load();
  const uint64_t chars = g_load_key_char_capacity_bytes.load();
  std::ostringstream out;
  out << "{\"precomputed_key_count\":" << all_keys.size()
      << ",\"precomputed_key_size_bytes\":" << all_keys.size() * sizeof(uint64_t)
      << ",\"precomputed_key_capacity_bytes\":" << all_keys.capacity() * sizeof(uint64_t)
      << ",\"load_key_count\":" << g_load_key_count.load()
      << ",\"load_key_container_capacity_bytes\":" << containers
      << ",\"load_key_char_capacity_bytes\":" << chars
      << ",\"fixed_key_storage_capacity_bytes\":"
      << all_keys.capacity() * sizeof(uint64_t) + containers + chars
      << ",\"string_object_bytes\":" << sizeof(std::string)
      << ",\"generator_count\":" << num_threads
      << ",\"generator_object_bytes_each\":" << sizeof(util::ScrambledZipfianGenerator)
      << '}'; return out.str();
}

static std::string UpdateSpacePayload(const char* phase) {
  const uint64_t sample_begin_ms = WallMillis();
  std::string space, mem;
  db_->GetProperty("TimberSaw.version-space", &space);
  db_->GetProperty("TimberSaw.approximate-memory-usage", &mem);
  std::string remote = rdma_mg->RemotePoolUsageJSON();
  const std::string local = rdma_mg->LocalPoolUsageJSON();
  const std::string workload_memory = WorkloadMemoryJSON();
  const std::string allocator_memory = AllocatorMemoryJSON();
  const std::string engine_memory = EngineMemoryJSON();
  const std::string process_memory = ProcessMemoryJSON();
  return "{\"phase\":\"" + std::string(phase) +
      "\",\"unix_ms\":" + std::to_string(WallMillis()) +
      ",\"sample_begin_unix_ms\":" + std::to_string(sample_begin_ms) +
      ",\"run_ops\":" + std::to_string(g_run_ops.load()) +
      ",\"update_failures\":" + std::to_string(g_update_failures.load()) +
      ",\"cn_tracked_bytes\":" + (mem.empty() ? "0" : mem) +
      ",\"remote_pools\":" + remote +
      ",\"cn_local_rdma_pools\":" + local +
      ",\"workload_memory\":" + workload_memory +
      ",\"allocator_memory\":" + allocator_memory +
      ",\"engine_memory\":" + engine_memory +
      ",\"process_memory\":" + process_memory +
      ",\"version\":" + (space.empty() ? "null" : space) + "}";
}

static void StatsSnapshotLoop() {
  const uint64_t node = TimberSaw::RDMA_Manager::node_id;
  static const char* kPhase[] = {"load", "run", "post_run"};
  while (!g_stats_stop.load(std::memory_order_relaxed)) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (g_stats_stop.load(std::memory_order_relaxed)) break;
    if (!TimberSaw::FlexCompStats::LoggingEnabled()) continue;
    std::string payload = UpdateSpacePayload(kPhase[g_phase.load()]);
    TimberSaw::FlexCompStats::Get().RecordPayload(node, "cn_space_snapshot", payload);
  }
}

int main(const int argc, const char *argv[])
{
    if (argc < 8) {
        fprintf(stderr,
                "Usage: %s <threads> <coros> <workload> <distribution> <load_ops> <run_ops> <node_id> [value_size]\n", argv[0]);
        exit(1);
    }

    // TimberSaw::RDMA_Manager::node_id = COMPUTE_ID + 1;
    load_count.store(0);
    finish_thread_count.store(0);
    // perload_ops = 100000000;
    // tran_ops = 1000000;

    num_threads = stoi(argv[1]);
    kCoroCnt = stoi(argv[2]);
    string worloads = argv[3];
    string distribution = argv[4];
    perload_ops = stoi(argv[5]);
    tran_ops = stoi(argv[6]);
    TimberSaw::RDMA_Manager::node_id = stoi(argv[7]);
    if (argc >= 9) FLAGS_value_size = stoi(argv[8]);
    if (const char* v = std::getenv("FLEXCOMP_RUN_SECONDS")) g_run_seconds = std::strtoull(v, nullptr, 10);
    if (const char* v = std::getenv("FLEXCOMP_UPDATE_RATE_PER_CN")) g_update_rate_per_cn = std::strtoull(v, nullptr, 10);
    if (const char* v = std::getenv("FLEXCOMP_POST_RUN_SECONDS")) g_post_run_seconds = std::strtoull(v, nullptr, 10);
    if (!TimberSaw::ScanRdmaStats::Initialize(TimberSaw::RDMA_Manager::node_id)) {
        return 1;
    }
    std::printf("[FlexCompConfig] node_id=%u key_bytes=%d value_bytes=%d flush_buffer_bytes=%llu\n",
        static_cast<unsigned>(TimberSaw::RDMA_Manager::node_id), FLAGS_key_size,
        FLAGS_value_size, static_cast<unsigned long long>(RDMA_WRITE_BLOCK));
    std::fflush(stdout);
    TimberSaw::FlexCompStats::Get().PrintSnapshot(TimberSaw::RDMA_Manager::node_id);

    if(!loadKeysFromFile("entry.data")) {
        saveKeysToFile("entry.data");
    }

    // 基础参数初始化
    FLAGS_write_buffer_size = TimberSaw::Options().write_buffer_size;
    FLAGS_max_file_size = TimberSaw::Options().max_file_size;
    FLAGS_block_size = TimberSaw::Options().block_size;
    FLAGS_open_files = TimberSaw::Options().max_open_files;
    FLAGS_fixed_compute_shards_num = 8;

    g_env = TimberSaw::Env::Default();
    std::string default_db_path;

    if (FLAGS_db == nullptr) {
        g_env->GetTestDirectory(&default_db_path);
        default_db_path += "/dbbench";
        FLAGS_db = default_db_path.c_str();
    }
    
    Open();
    
    // 确保 rdma_mg 在 Open 之后已经就绪
    if (rdma_mg == nullptr || rdma_mg->compute_nodes.empty()) {
        fprintf(stderr, "🚨 FATAL: RDMA Manager not ready or no compute nodes!\n");
        exit(1);
    }
    std::thread stats_thread(StatsSnapshotLoop);

    // ========================================================================
    // STAGE 1: Multi-threaded Loading
    // ========================================================================
    cout << "--- Starting Multi-threaded Load Stage ---" << endl;
    vector<future<uint64_t>> actual_ops;
    utils::Timer<double> load_timer;
    
    uint64_t cn_num = rdma_mg->compute_nodes.size();
#ifdef DMTREE_LATENCY
    LatencyStats load_latency_stats;
    LatencyStats run_latency_stats;
#endif

    // 初始化 Workload Builders
    for (int i = 0; i < num_threads; ++i) {
        uint64_t node_offset = (((rdma_mg->node_id - 1) / 2 ) % cn_num);
        uint64_t insert_start = node_offset * number_of_key_per_compute + (perload_ops / cn_num);
        builder_[i] = util::WorkloadBuilder::Create(worloads.c_str(), distribution, perload_ops, insert_start, 0.99);
    }

    uint64_t compute_node_idx = (TimberSaw::RDMA_Manager::node_id - 1) / 2;
    uint64_t load_base = compute_node_idx * number_of_key_per_compute;
    uint64_t ops_per_thread = (perload_ops / cn_num) / num_threads;

    std::vector<std::vector<std::string>> load_keys_by_thread;
    load_keys_by_thread.reserve(num_threads);
    for (int i = 0; i < num_threads; ++i) {
        uint64_t start = load_base + i * ops_per_thread;
        uint64_t count = (i == num_threads - 1) ?
                         (perload_ops / cn_num) - (i * ops_per_thread) : ops_per_thread;
        load_keys_by_thread.emplace_back(build_shuffled_load_keys(start, count));
        const auto& keys = load_keys_by_thread.back();
        uint64_t chars = 0;
        for (const auto& k : keys) chars += k.capacity() + 1;
        g_load_key_count.fetch_add(keys.size());
        g_load_key_container_bytes.fetch_add(keys.capacity() * sizeof(std::string));
        g_load_key_char_capacity_bytes.fetch_add(chars);
    }

    uint64_t total_load_sum = 0;
    rdma_mg->sync_with_computes_Cside();
    load_timer.Start();
    for (int i = 0; i < num_threads; ++i) {
        actual_ops.emplace_back(async(launch::async, thread_load_random, std::cref(load_keys_by_thread[i]), i));
    }
    for (auto &n : actual_ops) total_load_sum += n.get();

    double load_duration = load_timer.End();
#ifdef DMTREE_LATENCY
    load_latency_stats = collect_latency_stats(num_threads);
#endif
    cout << "Load Finished. Ops: " << total_load_sum << ", Time: " << load_duration << " s" << endl;

    rdma_mg->sync_with_computes_Cside();
    reset(); 

    cout << "--- GET warmup disabled: 0 operations; RUN follows LOAD barrier ---" << endl;

    // ========================================================================
    // STAGE 3: Running Transactions (Run)
    // ========================================================================
    cout << "--- Starting Multi-threaded Transaction Stage (" << num_threads << " threads) ---" << endl;
    cout.flush();

    const bool verify_gc_reads = std::getenv("FLEXCOMP_VERIFY_GC_READS") != nullptr;
    std::unique_ptr<Iterator> gc_pinned_iterator;
    if (verify_gc_reads) {
        const auto first_key = build_key_str(load_base);
        gc_pinned_iterator.reset(db_->NewIterator(ReadOptions(), Slice(first_key)));
        gc_pinned_iterator->Seek(Slice(first_key));
    }

    actual_ops.clear();
    utils::Timer<double> run_timer;
    run_timer.Start();
    g_phase.store(1);
    g_pacing_start_ns = MonoNanos();
    if (g_run_seconds > 0) g_run_deadline_ns.store(g_pacing_start_ns + g_run_seconds * 1000000000ull);
    TimberSaw::FlexCompStats::Get().RecordPayload(TimberSaw::RDMA_Manager::node_id, "run_start_snapshot", UpdateSpacePayload("run_start"));

    // 🌟 3. 启动并行 Run 线程
    const uint64_t node_run_ops = tran_ops / cn_num +
        (compute_node_idx < tran_ops % cn_num ? 1 : 0);
    for (int i = 0; i < num_threads; ++i) {
        const uint64_t ops = node_run_ops / num_threads +
            (static_cast<uint64_t>(i) < node_run_ops % num_threads ? 1 : 0);
        actual_ops.emplace_back(async(launch::async, thread_run, ops, tran_ops, i));
    }

    uint64_t total_run_sum = 0;
    for (auto &n : actual_ops) total_run_sum += n.get();
    
    double run_duration = run_timer.End();
    g_phase.store(2);
    TimberSaw::FlexCompStats::Get().RecordPayload(TimberSaw::RDMA_Manager::node_id, "foreground_stop_snapshot", UpdateSpacePayload("foreground_stop"));
    TimberSaw::ScanRdmaStats::PrintSummary();
    cout << "Run Finished. Ops: " << total_run_sum << endl;
    cout << "--- Transaction Stage Finished --- " << endl;

    rdma_mg->sync_with_computes_Cside();
    g_phase.store(2);
    {
      TimberSaw::FlexCompStats::Get().RecordPayload(TimberSaw::RDMA_Manager::node_id, "run_end_snapshot", UpdateSpacePayload("run_end"));
      std::string space;
      db_->GetProperty("TimberSaw.version-space", &space);
      std::cout << "[Update30] run-end version-space: " << space << std::endl;
    }
    if (g_post_run_seconds > 0) {
      std::cout << "--- Post-run observation window: " << g_post_run_seconds
                << " s (no foreground writes) ---" << std::endl;
      const uint64_t post_deadline = MonoNanos() + g_post_run_seconds * 1000000000ull;
      while (MonoNanos() < post_deadline) std::this_thread::sleep_for(std::chrono::seconds(1));
    }
#ifdef DMTREE_LATENCY
    run_latency_stats = collect_latency_stats(num_threads);
#endif
    
    // ========================================================================
    // Final Statistics Output
    // ========================================================================
    if (verify_gc_reads) {
        const uint64_t loaded = perload_ops / cn_num;
        uint64_t gets = 0, scan_keys = 0, pinned_keys = 0;
        const auto fail = [](const char* what) {
            std::fprintf(stderr, "[GC READ CHECK FAILED] %s\n", what);
            std::abort();
        };
        for (uint64_t i = 0; i < 512; ++i) {
            const auto k = build_key_str(load_base + i * loaded / 512);
            std::string value;
            if (!db_->Get(ReadOptions(), Slice(k), &value).ok() || value.size() != FLAGS_value_size)
                fail("Get missing key or wrong value size");
            ++gets;
        }
        for (uint64_t i = 0; i < 16; ++i) {
            // NewIterator(key) scans one shard. Sample inside each range,
            // not 32 keys before a shard boundary.
            const uint64_t begin = load_base + (2 * i + 1) * loaded / 32;
            const auto k = build_key_str(begin);
            std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions(), Slice(k)));
            it->Seek(Slice(k));
            for (uint64_t j = 0; j < 128; ++j) {
                const auto expected = build_key_str(begin + j);
                if (!it->Valid() || it->key() != Slice(expected) || it->value().size() != FLAGS_value_size) {
                    std::fprintf(stderr, "GC scan mismatch sample=%llu offset=%llu valid=%u expected=%s actual=%s value_size=%zu\n",
                        (unsigned long long)i, (unsigned long long)j, it->Valid(), expected.c_str(),
                        it->Valid() ? it->key().ToString().c_str() : "<end>",
                        it->Valid() ? it->value().size() : 0);
                    fail("fresh iterator key order or value size");
                }
                ++scan_keys; it->Next();
            }
            if (!it->status().ok()) fail("fresh iterator status");
        }
        for (uint64_t j = 0; j < 128; ++j) {
            const auto expected = build_key_str(load_base + j);
            if (!gc_pinned_iterator->Valid() || gc_pinned_iterator->key() != Slice(expected) ||
                gc_pinned_iterator->value().size() != FLAGS_value_size)
                fail("iterator retained across updates");
            ++pinned_keys; gc_pinned_iterator->Next();
        }
        if (!gc_pinned_iterator->status().ok()) fail("pinned iterator status");
        gc_pinned_iterator.reset();
        std::printf("[GC READ CHECK PASS] gets=%llu fresh_scan_keys=%llu pinned_scan_keys=%llu\n",
                    (unsigned long long)gets, (unsigned long long)scan_keys, (unsigned long long)pinned_keys);
    }

    const double load_mops = total_load_sum / load_duration / 1e6;
    const double run_mops = total_run_sum / run_duration / 1e6;
    cout << "\n------------------ Final Results ------------------" << endl;
    cout << "Stage [LOAD] | Time: " << load_duration << "s | MOPS: " << load_mops << endl;
    cout << "Stage [RUN ] | Time: " << run_duration << "s | MOPS: " << run_mops << endl;
#ifdef DMTREE_LATENCY
    auto percent_ratio = [](uint64_t count, uint64_t total) {
        return total == 0 ? 0.0 : static_cast<double>(count) * 100.0 / total;
    };
    const double load_estimated_inflight = load_mops * load_latency_stats.avg_latency_us;
    const double run_estimated_inflight = run_mops * run_latency_stats.avg_latency_us;

    cout << "Stage [LOAD] | Avg Latency: " << load_latency_stats.avg_latency_us << " us" << endl;
    cout << "Stage [LOAD] | Estimated Inflight: " << load_estimated_inflight << endl;
    cout << "Stage [LOAD] | Tail Latency | P75: " << load_latency_stats.p75_latency_us
         << " us | P90: " << load_latency_stats.p90_latency_us
         << " us | P99: " << load_latency_stats.p99_latency_us
         << " us | P999: " << load_latency_stats.p999_latency_us
         << " us | P9999: " << load_latency_stats.p9999_latency_us << " us" << endl;
    cout << "Stage [LOAD] | Slow Ops | >1ms: " << load_latency_stats.over_1ms_count
         << " (" << percent_ratio(load_latency_stats.over_1ms_count, load_latency_stats.sample_count) << "%)"
         << " | >10ms: " << load_latency_stats.over_10ms_count
         << " (" << percent_ratio(load_latency_stats.over_10ms_count, load_latency_stats.sample_count) << "%)"
         << " | Max: " << load_latency_stats.max_latency_us << " us" << endl;
    cout << "Stage [RUN ] | Avg Latency: " << run_latency_stats.avg_latency_us << " us" << endl;
    cout << "Stage [RUN ] | Estimated Inflight: " << run_estimated_inflight << endl;
    cout << "Stage [RUN ] | Tail Latency | P75: " << run_latency_stats.p75_latency_us
         << " us | P90: " << run_latency_stats.p90_latency_us
         << " us | P99: " << run_latency_stats.p99_latency_us
         << " us | P999: " << run_latency_stats.p999_latency_us
         << " us | P9999: " << run_latency_stats.p9999_latency_us << " us" << endl;
    cout << "Stage [RUN ] | Slow Ops | >1ms: " << run_latency_stats.over_1ms_count
         << " (" << percent_ratio(run_latency_stats.over_1ms_count, run_latency_stats.sample_count) << "%)"
         << " | >10ms: " << run_latency_stats.over_10ms_count
         << " (" << percent_ratio(run_latency_stats.over_10ms_count, run_latency_stats.sample_count) << "%)"
         << " | Max: " << run_latency_stats.max_latency_us << " us" << endl;
#endif

#ifdef DMTREE_MEMORY_USAGE
    std::string memory_usage_breakdown;
    if (db_ != nullptr &&
        db_->GetProperty("TimberSaw.memory-usage-breakdown",
                         &memory_usage_breakdown)) {
        cout << "Memory Usage Breakdown:" << endl
             << memory_usage_breakdown << endl;
    } else {
        cout << "Memory Usage Breakdown: (failed)" << endl;
    }
#endif

    for (int i = 0; i < num_threads; ++i) {
        if (builder_[i] != nullptr) {
            delete builder_[i];
            builder_[i] = nullptr;
        }
    }
    {
      TimberSaw::FlexCompStats::Get().RecordPayload(TimberSaw::RDMA_Manager::node_id, "final_snapshot", UpdateSpacePayload("final"));
      std::string space;
      db_->GetProperty("TimberSaw.version-space", &space);
      std::cout << "[Update30] final version-space: " << space << std::endl;
    }
    g_stats_stop.store(true);
    stats_thread.join();
    TimberSaw::FlexCompStats::Get().PrintSnapshot(TimberSaw::RDMA_Manager::node_id);
    cout << "Benchmark Finished Successfully!" << endl;
    return 0;
}
