#include "util/flexcomp_stats.h"
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#ifdef NUMA
#include <numa.h>
#include <numaif.h>
#endif
#include <sys/types.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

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
#define PRINT_BATCH 4000000
// Comma-separated list of operations to run in the specified order
//   Actual benchmarks:
//      fillseq       -- write N values in sequential key order in async mode
//      fillrandom    -- write N values in random key order in async mode
//      overwrite     -- overwrite N values in random key order in async mode
//      fillsync      -- write N/100 values in random key order in sync mode
//      fill100K      -- write N/1000 100K values in random order in async mode
//      deleteseq     -- delete N keys in sequential order
//      deleterandom  -- delete N keys in random order
//      readseq       -- read N times sequentially
//      readreverse   -- read N times in reverse order
//      readrandom    -- read N times in random order
//      readmissing   -- read N missing keys in random order
//      readhot       -- read N times in random order from 1% section of DB
//      seekrandom    -- N random seeks
//      seekordered   -- N ordered seeks
//      open          -- cost of opening a DB
//      crc32c        -- repeated crc32c of 4K of data
//   Meta operations:
//      compact     -- Compact the entire DB
//      stats       -- Print DB stats
//      sstables    -- Print sstable info
//      heapprofile -- Dump a heap profile (if supported by this port)
static const char* FLAGS_benchmarks =
    "fillseq,"
    "fillsync,"
    "fillrandom,"
    "overwrite,"
    "readrandom,"
    "readrandom,"  // Extra run to allow previous compactions to quiesce
    "readseq,"
    "readreverse,"
    "compact,"
    "readrandom,"
    "readseq,"
    "readreverse,"
    "fill100K,"
    "crc32c,"
    "snappycomp,"
    "snappyuncomp,";

// A argument setting the range of key-value pair generated
// Real inserted number per thread = FLAGS_num by default.
static int FLAGS_num = 1000000;

static int FLAGS_loads = -1;

static int FLAGS_load_vs_num = 1;

// Number of read operations to do.  If negative, do FLAGS_num reads.
static int FLAGS_reads = -1;

// Number of concurrent threads to run.
static int FLAGS_threads = 32;

// Size of each value
static int FLAGS_value_size = 400;
// Size of each value
static int FLAGS_key_size = 24;
// Arrange to generate values that shrink to this fraction of
// their original size after compression
static double FLAGS_compression_ratio = 1;

// Print histogram of operation timings
static bool FLAGS_histogram = false;

// print throughput for every 2 MIllion batch
static bool FLAGS_batchprint = false;

// Count the number of string comparisons performed
static bool FLAGS_comparisons = false;

// Number of bytes to buffer in memtable before compacting
// (initialized to default value by "main")
static int FLAGS_write_buffer_size = 64 * 1024 * 1024;

// Number of bytes written to each file.
// (initialized to default value by "main")
static int FLAGS_max_file_size = 64 * 1024 * 1024;

// Approximate size of user data packed per block (before compression.
// (initialized to default value by "main")
static int FLAGS_block_size = 8192;

// Number of bytes to use as a table_cache of uncompressed data.
// Negative means use no table_cache.
static int64_t FLAGS_cache_size = 8LL * 1024 * 1024 * 1024;

// Maximum number of files to keep open at the same time (use default if == 0)
static int FLAGS_open_files = 100000;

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
//nodes are there. THe shards will be distributed to the memory nodes in a round robin
// manner.
static int FLAGS_fixed_compute_shards_num = 0;
// whether the writer threads aware of the NUMA archetecture.
static bool FLAGS_enable_numa = false;
// If true, reuse existing log/MANIFEST files when re-opening a database.
static bool FLAGS_reuse_logs = false;

// Use the db with the following name.
static const char* FLAGS_db = nullptr;

static int FLAGS_readwritepercent = 90;
static int FLAGS_ops_between_duration_checks = 2000;
static int FLAGS_duration = 0;

// Parameters for the key-range based MixGraph workload described in
// "Characterizing, Modeling, and Benchmarking RocksDB Key-Value Workloads at
// Facebook" (FAST '20).
static double FLAGS_keyrange_dist_a = 0.0;
static double FLAGS_keyrange_dist_b = 0.0;
static double FLAGS_keyrange_dist_c = 0.0;
static double FLAGS_keyrange_dist_d = 0.0;
static int64_t FLAGS_keyrange_num = 1;
static double FLAGS_key_dist_a = 0.0;
static double FLAGS_key_dist_b = 0.0;
static double FLAGS_value_theta = 0.0;
static double FLAGS_value_k = 0.2615;
static double FLAGS_value_sigma = 25.45;
static double FLAGS_iter_theta = 0.0;
static double FLAGS_iter_k = 2.517;
static double FLAGS_iter_sigma = 14.236;
static double FLAGS_mix_get_ratio = 1.0;
static double FLAGS_mix_put_ratio = 0.0;
static double FLAGS_mix_seek_ratio = 0.0;
static int64_t FLAGS_mix_max_scan_len = 10000;
static int64_t FLAGS_mix_max_value_size = 1024;
static bool FLAGS_sine_mix_rate = false;
static int64_t FLAGS_sine_mix_rate_interval_milliseconds = 10000;
static double FLAGS_sine_mix_rate_noise = 0.0;
static double FLAGS_sine_a = 1.0;
static double FLAGS_sine_b = 1.0;
static double FLAGS_sine_c = 0.0;
static double FLAGS_sine_d = 1.0;

static bool BenchmarkListContains(const char* benchmark_name) {
  const char* benchmarks = FLAGS_benchmarks;
  const size_t target_size = std::strlen(benchmark_name);
  while (benchmarks != nullptr) {
    const char* separator = std::strchr(benchmarks, ',');
    const size_t name_size = separator == nullptr
                                 ? std::strlen(benchmarks)
                                 : static_cast<size_t>(separator - benchmarks);
    if (name_size == target_size &&
        std::strncmp(benchmarks, benchmark_name, target_size) == 0) {
      return true;
    }
    benchmarks = separator == nullptr ? nullptr : separator + 1;
  }
  return false;
}

static bool MixGraphRequested() {
  return BenchmarkListContains("mixgraph") ||
         BenchmarkListContains("mixgraphshard");
}

static bool ValidateMixGraphFlags() {
  if (!MixGraphRequested()) {
    return true;
  }

  auto fail = [](const char* message) {
    std::fprintf(stderr, "Invalid MixGraph configuration: %s\n", message);
    return false;
  };

  if (FLAGS_num <= 0 || FLAGS_threads <= 0) {
    return fail("--num and --threads must both be positive");
  }
  if (FLAGS_mix_get_ratio < 0.0 || FLAGS_mix_put_ratio < 0.0 ||
      FLAGS_mix_seek_ratio < 0.0) {
    return fail("query ratios must be non-negative");
  }
  const double ratio_sum = FLAGS_mix_get_ratio + FLAGS_mix_put_ratio +
                           FLAGS_mix_seek_ratio;
  if (!std::isfinite(ratio_sum) || ratio_sum <= 0.0) {
    return fail("the sum of query ratios must be positive and finite");
  }

  const bool key_dist_a_set = FLAGS_key_dist_a != 0.0;
  const bool key_dist_b_set = FLAGS_key_dist_b != 0.0;
  if (key_dist_a_set != key_dist_b_set) {
    return fail("--key_dist_a and --key_dist_b must be set together");
  }
  if (key_dist_a_set &&
      (FLAGS_key_dist_a <= 0.0 || FLAGS_key_dist_b <= 0.0 ||
       !std::isfinite(FLAGS_key_dist_a) ||
       !std::isfinite(FLAGS_key_dist_b))) {
    return fail("power-distribution parameters must be positive and finite");
  }

  const uint64_t key_count = static_cast<uint64_t>(FLAGS_num) *
                             static_cast<uint64_t>(FLAGS_threads);
  const bool keyrange_model =
      FLAGS_keyrange_dist_a != 0.0 || FLAGS_keyrange_dist_b != 0.0 ||
      FLAGS_keyrange_dist_c != 0.0 || FLAGS_keyrange_dist_d != 0.0;
  if (FLAGS_keyrange_num <= 0 ||
      static_cast<uint64_t>(FLAGS_keyrange_num) > key_count) {
    return fail("--keyrange_num must be in [1, --num * --threads]");
  }
  if (keyrange_model) {
    bool has_positive_weight = false;
    for (int64_t range = FLAGS_keyrange_num; range >= 1; --range) {
      const double weight =
          FLAGS_keyrange_dist_a *
              std::exp(FLAGS_keyrange_dist_b * range) +
          FLAGS_keyrange_dist_c *
              std::exp(FLAGS_keyrange_dist_d * range);
      if (!std::isfinite(weight) || weight < 0.0) {
        return fail("every key-range weight must be finite and non-negative");
      }
      has_positive_weight =
          has_positive_weight || weight >= std::pow(10.0, -16.0);
    }
    if (!has_positive_weight) {
      return fail("at least one key-range must have positive weight");
    }
  }

  if (!std::isfinite(FLAGS_value_theta) ||
      !std::isfinite(FLAGS_value_k) ||
      !std::isfinite(FLAGS_value_sigma) || FLAGS_value_sigma <= 0.0 ||
      !std::isfinite(FLAGS_iter_theta) || !std::isfinite(FLAGS_iter_k) ||
      !std::isfinite(FLAGS_iter_sigma) || FLAGS_iter_sigma <= 0.0) {
    return fail(
        "value and iterator Pareto parameters must be finite, with positive "
        "sigma values");
  }
  if (FLAGS_mix_max_value_size < 10 ||
      FLAGS_mix_max_value_size >= 1024 * 1024) {
    return fail("--mix_max_value_size must be in [10, 1048575]");
  }
  if (FLAGS_mix_max_scan_len <= 0) {
    return fail("--mix_max_scan_len must be positive");
  }
  if (FLAGS_sine_mix_rate_interval_milliseconds <= 0) {
    return fail("the sine QPS update interval must be positive");
  }
  if (!std::isfinite(FLAGS_sine_mix_rate_noise) ||
      FLAGS_sine_mix_rate_noise < 0.0 ||
      FLAGS_sine_mix_rate_noise > 1.0) {
    return fail("--sine_mix_rate_noise must be in [0, 1]");
  }
  if (FLAGS_sine_mix_rate) {
    if (!std::isfinite(FLAGS_sine_a) || !std::isfinite(FLAGS_sine_b) ||
        !std::isfinite(FLAGS_sine_c) || !std::isfinite(FLAGS_sine_d)) {
      return fail("sine QPS parameters must be finite");
    }
    if (FLAGS_sine_d - std::abs(FLAGS_sine_a) <= 0.0) {
      return fail("the base sine QPS curve must remain strictly positive");
    }
  }
  return true;
}
namespace TimberSaw {

namespace {
TimberSaw::Env* g_env = nullptr;
TimberSaw::RDMA_Manager* rdma_mg = nullptr;
uint64_t number_of_key_total;
uint64_t number_of_key_per_compute;
uint64_t number_of_key_per_shard;
class Duration {
 public:
  Duration(uint64_t max_seconds, int64_t max_ops, int64_t ops_per_stage = 0) {
    max_seconds_ = max_seconds;
    max_ops_= max_ops;
    ops_per_stage_ = (ops_per_stage > 0) ? ops_per_stage : max_ops;
    ops_ = 0;
    start_at_ = g_env->NowMicros();
  }

  int64_t GetStage() { return std::min(ops_, max_ops_ - 1) / ops_per_stage_; }

  bool Done(int64_t increment) {
    if (increment <= 0) increment = 1;    // avoid Done(0) and infinite loops
    ops_ += increment;

    if (max_seconds_) {
      // Recheck every appx 1000 ops (exact iff increment is factor of 1000)
      auto granularity = FLAGS_ops_between_duration_checks;
      if ((ops_ / granularity) != ((ops_ - increment) / granularity)) {
        uint64_t now = g_env->NowMicros();
        return ((now - start_at_) / 1000000) >= max_seconds_;
      } else {
        return false;
      }
    } else {
      return ops_ > max_ops_;
    }
  }

 private:
  uint64_t max_seconds_;
  int64_t max_ops_;
  int64_t ops_per_stage_;
  int64_t ops_;
  uint64_t start_at_;
};
class CountComparator : public Comparator {
 public:
  CountComparator(const Comparator* wrapped) : wrapped_(wrapped) {}
  ~CountComparator() override {}
  int Compare(const Slice& a, const Slice& b) const override {
    count_.fetch_add(1, std::memory_order_relaxed);
    return wrapped_->Compare(a, b);
  }
  const char* Name() const override { return wrapped_->Name(); }
  void FindShortestSeparator(std::string* start,
                             const Slice& limit) const override {
    wrapped_->FindShortestSeparator(start, limit);
  }

  void FindShortSuccessor(std::string* key) const override {
    return wrapped_->FindShortSuccessor(key);
  }

  size_t comparisons() const { return count_.load(std::memory_order_relaxed); }

  void reset() { count_.store(0, std::memory_order_relaxed); }

 private:
  mutable std::atomic<size_t> count_{0};
  const Comparator* const wrapped_;
};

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
      test::CompressibleString(&rnd, FLAGS_compression_ratio, 100, &piece);
      data_.append(piece);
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

class KeyBuffer {
 public:
  KeyBuffer() {
    assert(FLAGS_key_prefix < sizeof(buffer_));
    memset(buffer_, 'a', FLAGS_key_prefix);
  }
  KeyBuffer& operator=(KeyBuffer& other) = delete;
  KeyBuffer(KeyBuffer& other) = delete;

  void Set(int k) {
    std::snprintf(buffer_ + FLAGS_key_prefix,
                  sizeof(buffer_) - FLAGS_key_prefix, "%020d", k); //%016d means preceeding with 0s
  }

  Slice slice() const { return Slice(buffer_, FLAGS_key_prefix + 20); }

 private:
  char buffer_[1024];
};

#if defined(__linux)
static Slice TrimSpace(Slice s) {
  size_t start = 0;
  while (start < s.size() && isspace(s[start])) {
    start++;
  }
  size_t limit = s.size();
  while (limit > start && isspace(s[limit - 1])) {
    limit--;
  }
  return Slice(s.data() + start, limit - start);
}
#endif

static void AppendWithSpace(std::string* str, Slice msg) {
  if (msg.empty()) return;
  if (!str->empty()) {
    str->push_back(' ');
  }
  str->append(msg.data(), msg.size());
}

class Stats {
 private:
  double start_;
  double finish_;
  double seconds_;
  int done_;
  int next_report_;
  int64_t bytes_;
  int64_t batch_bytes_;

  double last_op_finish_;
  Histogram hist_;
  std::string message_;

 public:
  std::atomic<unsigned int> batch_done_;
  std::atomic<unsigned int> batch_found;
  std::atomic<double> last_batch_finish;

  Stats() { Start(); }

  void Start() {
    next_report_ = 100;
    hist_.Clear();
    done_ = 0;
    bytes_ = 0;
    seconds_ = 0;
    message_.clear();
    start_ = finish_ = last_op_finish_ = last_batch_finish = g_env->NowMicros();
  }

  void Merge(const Stats& other) {
    hist_.Merge(other.hist_);
    done_ += other.done_;
    bytes_ += other.bytes_;
    seconds_ += other.seconds_;
    if (other.start_ < start_) start_ = other.start_;
    if (other.finish_ > finish_) finish_ = other.finish_;

    // Just keep the messages from one thread
    if (message_.empty()) message_ = other.message_;
  }
  void Merge_batch(Stats& other) {
    // Merge should be thread safe and clear the batch every call, we need to pass another
    // argument for a central stat.
    batch_done_ += other.batch_done_.load();
    other.batch_done_.store(0);
    batch_found += other.batch_found.load();
    other.batch_found.store(0);
//    done_ += other.done_;
//    bytes_ += other.bytes_;
//    seconds_ += other.seconds_;
//    if (other.start_ < start_) start_ = other.start_;
//    if (other.finish_ > finish_) finish_ = other.finish_;

    // Just keep the messages from one thread
//    if (message_.empty()) message_ = other.message_;
  }

  void Stop() {
    finish_ = g_env->NowMicros();
    seconds_ = (finish_ - start_) * 1e-6;
  }

  void AddMessage(Slice msg) { AppendWithSpace(&message_, msg); }

  void FinishedSingleOp() {
    if (FLAGS_histogram) {
      double now = g_env->NowMicros();
      double micros = now - last_op_finish_;
      hist_.Add(micros);
      if (micros > 20000) {
        std::fprintf(stderr, "long op: %.1f micros%30s\r", micros, "");
        std::fflush(stderr);
      }
      last_op_finish_ = now;
    }

    done_++;
    batch_done_.fetch_add(1);
    if (done_ >= next_report_) {
      if (next_report_ < 1000)
        next_report_ += 100;
      else if (next_report_ < 5000)
        next_report_ += 500;
      else if (next_report_ < 10000)
        next_report_ += 1000;
      else if (next_report_ < 50000)
        next_report_ += 5000;
      else if (next_report_ < 100000)
        next_report_ += 10000;
      else if (next_report_ < 500000)
        next_report_ += 50000;
      else
        next_report_ += 100000;
      std::fprintf(stderr, "... finished %d ops%30s\r", done_, "");
      std::fflush(stderr);

//      if (FLAGS_batchprint && done_%2000000 == 0){
//        // print the throughput since last time
//        double now = g_env->NowMicros();
//        double elapsed = (now - last_batch_finish) * 1e-6;
//        std::string extra;
//        if (bytes_ > 0) {
//          // Rate is computed on actual elapsed time, not the sum of per-thread
//          // elapsed times.
//
//          char rate[100];
//          std::snprintf(rate, sizeof(rate), "%6.1f MB/s",
//                        (bytes_ / 1048576.0) / elapsed);
//          extra = rate;
//        }
//        AppendWithSpace(&extra, message_);
//
//        std::fprintf(stdout, "%-12s: %8.3f micros/op; %ld ops/sec;%s%s\n",
//                     name.ToString().c_str(), seconds_ * 1e6 / done_, (long)(done_/elapsed),
//                     (extra.empty() ? "" : " "), extra.c_str());
//      }
    }
  }
  void FinishedMultipleOp(int num) {
    if (FLAGS_histogram) {
      double now = g_env->NowMicros();
      double micros = now - last_op_finish_;
      hist_.Add(micros);
      if (micros > 20000) {
        std::fprintf(stderr, "long op: %.1f micros%30s\r", micros, "");
        std::fflush(stderr);
      }
      last_op_finish_ = now;
    }

    done_ = done_ + num;
    batch_done_.fetch_add(1);

    if (done_ >= next_report_) {
      if (next_report_ < 1000)
        next_report_ += 100;
      else if (next_report_ < 5000)
        next_report_ += 500;
      else if (next_report_ < 10000)
        next_report_ += 1000;
      else if (next_report_ < 50000)
        next_report_ += 5000;
      else if (next_report_ < 100000)
        next_report_ += 10000;
      else if (next_report_ < 500000)
        next_report_ += 50000;
      else
        next_report_ += 100000;
      std::fprintf(stderr, "... finished %d ops%30s\r", done_, "");
      std::fflush(stderr);
    }
  }

  void AddBytes(int64_t n) { bytes_ += n; }

  void Report(const Slice& name) {
    // Pretend at least one op was done in case we are running a benchmark
    // that does not call FinishedSingleOp().
    if (done_ < 1) done_ = 1;
    double elapsed = (finish_ - start_) * 1e-6;
    std::string extra;
    if (bytes_ > 0) {
      // Rate is computed on actual elapsed time, not the sum of per-thread
      // elapsed times.

      char rate[100];
      std::snprintf(rate, sizeof(rate), "%6.1f MB/s",
                    (bytes_ / 1048576.0) / elapsed);
      extra = rate;
    }
    AppendWithSpace(&extra, message_);

    std::fprintf(stdout, "%-12s: %8.3f micros/op; %ld ops/sec;%s%s\n",
                 name.ToString().c_str(), seconds_ * 1e6 / done_, (long)(done_/elapsed),
                 (extra.empty() ? "" : " "), extra.c_str());

    if (FLAGS_histogram) {
      std::fprintf(stdout, "Microseconds per op:\n%s\n",
                   hist_.ToString().c_str());
    }
    std::fflush(stdout);
  }
  void Report_Batch(const Slice& name, int thread_num, FILE* file) {
    // Pretend at least one op was done in case we are running a benchmark
    // that does not call FinishedSingleOp().
    if ( batch_done_< 1) batch_done_ = 1;
    double now = g_env->NowMicros();
    double elapsed = (now - last_batch_finish.load()) * 1e-6;
    last_batch_finish.store(now);
//    std::string extra;
//    if (bytes_ > 0) {
//      // Rate is computed on actual elapsed time, not the sum of per-thread
//      // elapsed times.
//
//      char rate[100];
//      std::snprintf(rate, sizeof(rate), "%6.1f MB/s",
//                    (bytes_ / 1048576.0) / elapsed);
//      extra = rate;
//    }
//    AppendWithSpace(&extra, message_);

    std::fprintf(file, "Batch throughput %-12s: %8.3f micros/op; %ld ops/sec;, time stamp is %f, (%d of %d found)\n",
                 name.ToString().c_str(), elapsed*(thread_num-1) * 1e6 / batch_done_, (long)(batch_done_/elapsed), now-start_, batch_found.load(), batch_done_.load());

    std::fflush(file);
    batch_done_.store(0);
    batch_found.store(0);
  }
};

// Request-service latency histogram used only by MixGraph. Throttling and
// workload-generation time are deliberately excluded: a sample starts
// immediately before DB::Get/DB::Put/NewIterator and ends when that top-level
// operation (including a Seek scan) has completed.
//
// The first 10 ms use 100 ns buckets so the common case has the same 0.1 us
// resolution as ycsbc. Latencies from 10 ms to 1 s use 1 ms buckets, followed
// by one overflow bucket. The exact sum and maximum are tracked separately, so
// the average and maximum remain accurate even for overflow samples.
class MixGraphLatencyHistogram {
 private:
  static constexpr uint64_t kFineBucketWidthNs = 100;
  static constexpr uint64_t kFineLimitNs = 10ULL * 1000 * 1000;
  static constexpr uint64_t kCoarseBucketWidthNs = 1000ULL * 1000;
  static constexpr uint64_t kCoarseLimitNs = 1000ULL * 1000 * 1000;
  static constexpr size_t kFineBucketCount =
      kFineLimitNs / kFineBucketWidthNs;
  static constexpr size_t kCoarseBucketCount =
      (kCoarseLimitNs - kFineLimitNs) / kCoarseBucketWidthNs;
  static constexpr size_t kOverflowBucket =
      kFineBucketCount + kCoarseBucketCount;
  static constexpr size_t kBucketCount = kOverflowBucket + 1;

  std::vector<uint64_t> buckets_;
  uint64_t sample_count_;
  long double total_latency_ns_;
  uint64_t max_latency_ns_;

 public:
  MixGraphLatencyHistogram()
      : buckets_(kBucketCount, 0),
        sample_count_(0),
        total_latency_ns_(0.0),
        max_latency_ns_(0) {}

  void Add(uint64_t latency_ns) {
    size_t bucket;
    if (latency_ns < kFineLimitNs) {
      bucket = static_cast<size_t>(latency_ns / kFineBucketWidthNs);
    } else if (latency_ns < kCoarseLimitNs) {
      bucket = kFineBucketCount + static_cast<size_t>(
          (latency_ns - kFineLimitNs) / kCoarseBucketWidthNs);
    } else {
      bucket = kOverflowBucket;
    }
    ++buckets_[bucket];
    ++sample_count_;
    total_latency_ns_ += static_cast<long double>(latency_ns);
    max_latency_ns_ = std::max(max_latency_ns_, latency_ns);
  }

  void Merge(const MixGraphLatencyHistogram& other) {
    for (size_t i = 0; i < kBucketCount; ++i) {
      buckets_[i] += other.buckets_[i];
    }
    sample_count_ += other.sample_count_;
    total_latency_ns_ += other.total_latency_ns_;
    max_latency_ns_ = std::max(max_latency_ns_, other.max_latency_ns_);
  }

  uint64_t SampleCount() const { return sample_count_; }

  double AverageMicros() const {
    if (sample_count_ == 0) {
      return 0.0;
    }
    return static_cast<double>(total_latency_ns_ / sample_count_ / 1000.0L);
  }

  double MaxMicros() const {
    return static_cast<double>(max_latency_ns_) / 1000.0;
  }

  double PercentileMicros(double percentile) const {
    if (sample_count_ == 0) {
      return 0.0;
    }
    uint64_t target = static_cast<uint64_t>(
        std::ceil(percentile * static_cast<double>(sample_count_)));
    target = std::max<uint64_t>(target, 1);

    uint64_t cumulative = 0;
    for (size_t bucket = 0; bucket < kBucketCount; ++bucket) {
      cumulative += buckets_[bucket];
      if (cumulative < target) {
        continue;
      }
      if (bucket < kFineBucketCount) {
        return (static_cast<double>(bucket) + 0.5) *
               static_cast<double>(kFineBucketWidthNs) / 1000.0;
      }
      if (bucket < kOverflowBucket) {
        const size_t coarse_bucket = bucket - kFineBucketCount;
        return (static_cast<double>(kFineLimitNs) +
                (static_cast<double>(coarse_bucket) + 0.5) *
                    static_cast<double>(kCoarseBucketWidthNs)) /
               1000.0;
      }
      // The overflow bucket has no upper boundary. Returning the exact maximum
      // is conservative and avoids pretending to have precision above 1 s.
      return MaxMicros();
    }
    return MaxMicros();
  }
};

// State shared by all concurrent executions of the same benchmark.
struct SharedState {
  port::Mutex mu;
  port::CondVar cv GUARDED_BY(mu);
  port::Mutex mu_1;
  port::CondVar cv_1 GUARDED_BY(mu_1);
  port::Mutex mix_rate_mu;
  port::Mutex mix_latency_mu;
  bool batch_ready = false;
  int total GUARDED_BY(mu);

  // Each thread goes through the following states:
  //    (1) initializing
  //    (2) waiting for others to be initialized
  //    (3) running
  //    (4) done

  int num_initialized GUARDED_BY(mu);
  std::atomic<int> num_done;
  bool start GUARDED_BY(mu);

  // Process-wide MixGraph rate state. All worker threads reserve slots from
  // this single timeline, so sine_d and sine_a describe aggregate QPS rather
  // than per-thread QPS.
  uint64_t mix_start_micros;
  uint64_t mix_last_rate_update_micros;
  double mix_next_op_micros;
  double mix_current_qps;

  // Aggregate MixGraph statistics. Each worker publishes its local counters
  // once at the end to keep the hot loop free of atomic operations.
  std::atomic<uint64_t> mix_gets;
  std::atomic<uint64_t> mix_puts;
  std::atomic<uint64_t> mix_seeks;
  std::atomic<uint64_t> mix_get_found;
  std::atomic<uint64_t> mix_seek_found;
  std::atomic<uint64_t> mix_value_bytes;
  std::atomic<uint64_t> mix_scanned_keys;
  MixGraphLatencyHistogram mix_latency;

  SharedState(int total)
      : cv(&mu),
        cv_1(&mu_1),
        total(total),
        num_initialized(0),
        num_done(0),
        start(false),
        mix_start_micros(0),
        mix_last_rate_update_micros(0),
        mix_next_op_micros(0.0),
        mix_current_qps(0.0),
        mix_gets(0),
        mix_puts(0),
        mix_seeks(0),
        mix_get_found(0),
        mix_seek_found(0),
        mix_value_bytes(0),
        mix_scanned_keys(0) {}
};

// Per-thread state for concurrent executions of the same benchmark.
struct ThreadState {
  int tid;      // 0..n-1 when running in n threads
  Random64 rand;  // Has different seeds for different threads
//  Random rand;
  Stats stats;
  SharedState* shared;

  ThreadState(int index, int seed) : tid(index), rand(seed), shared(nullptr) {}
};

}  // namespace

class Benchmark {
 private:
  Cache* cache_;
  const FilterPolicy* filter_policy_;
  DB* db_;
  int num_;
  int value_size_;
  int entries_per_batch_;
  WriteOptions write_options_;
  int reads_;
  int heap_counter_;
  CountComparator count_comparator_;
  int total_thread_count_;
  std::vector<std::string> validation_keys;

  static double SafeUniformUnit(uint64_t random_value, uint64_t range) {
    assert(range > 0);
    return (static_cast<double>(random_value % range) + 1.0) /
           (static_cast<double>(range) + 1.0);
  }

  static int64_t ParetoCdfInversion(double u, double theta, double k,
                                    double sigma) {
    u = std::max(std::numeric_limits<double>::min(),
                 std::min(u, 1.0));
    double result;
    if (k == 0.0) {
      result = theta - sigma * std::log(u);
    } else {
      result = theta + sigma * (std::pow(u, -k) - 1.0) / k;
    }
    if (!std::isfinite(result)) {
      return std::numeric_limits<int64_t>::max();
    }
    if (result <= static_cast<double>(std::numeric_limits<int64_t>::min())) {
      return std::numeric_limits<int64_t>::min();
    }
    if (result >= static_cast<double>(std::numeric_limits<int64_t>::max())) {
      return std::numeric_limits<int64_t>::max();
    }
    return static_cast<int64_t>(std::ceil(result));
  }

  static uint64_t PowerCdfInversion(double u, double a, double b) {
    const double result = std::pow(u / a, 1.0 / b);
    if (!std::isfinite(result) || result < 0.0) {
      return result < 0.0 ? 0 : std::numeric_limits<uint64_t>::max();
    }
    if (result >= static_cast<double>(std::numeric_limits<uint64_t>::max())) {
      return std::numeric_limits<uint64_t>::max();
    }
    return static_cast<uint64_t>(std::ceil(result));
  }

  class QueryDecider {
   public:
    void Initiate(const std::vector<double>& input_ratios) {
      const int range_max = 1000;
      double sum = 0.0;
      for (double ratio : input_ratios) {
        sum += ratio;
      }
      range_ = 0;
      for (double ratio : input_ratios) {
        range_ += static_cast<int>(
            std::ceil(range_max * (ratio / sum)));
        cumulative_types_.push_back(range_);
      }
    }

    int GetType(uint64_t random_value) const {
      assert(range_ > 0);
      const int position = static_cast<int>(random_value % range_);
      for (size_t i = 0; i < cumulative_types_.size(); ++i) {
        if (position < cumulative_types_[i]) {
          return static_cast<int>(i);
        }
      }
      return 0;
    }

   private:
    std::vector<int> cumulative_types_;
    int range_ = 0;
  };

  struct KeyrangeUnit {
    uint64_t keyrange_start;
    uint64_t keyrange_access;
  };

  class GenerateTwoTermExpKeys {
   public:
    bool Initiate(uint64_t total_keys, int64_t keyrange_num, double dist_a,
                  double dist_b, double dist_c, double dist_d) {
      keyrange_num_ = keyrange_num;
      keyrange_size_ = total_keys / static_cast<uint64_t>(keyrange_num_);
      if (keyrange_size_ == 0) {
        return false;
      }

      uint64_t amplify = 0;
      uint64_t keyrange_start = 0;
      for (int64_t range = keyrange_num_; range >= 1; --range) {
        double probability = dist_a * std::exp(dist_b * range) +
                             dist_c * std::exp(dist_d * range);
        if (probability < std::pow(10.0, -16.0)) {
          probability = 0.0;
        }
        if (amplify == 0 && probability > 0.0) {
          const double scaled = std::floor(1.0 / probability) + 1.0;
          if (!std::isfinite(scaled) ||
              scaled >=
                  static_cast<double>(std::numeric_limits<uint64_t>::max())) {
            return false;
          }
          amplify = static_cast<uint64_t>(scaled);
        }

        uint64_t access = 0;
        if (probability > 0.0) {
          const double scaled_access =
              std::floor(static_cast<double>(amplify) * probability);
          if (!std::isfinite(scaled_access) || scaled_access < 0.0 ||
              scaled_access >=
                  static_cast<double>(std::numeric_limits<uint64_t>::max())) {
            return false;
          }
          access = static_cast<uint64_t>(scaled_access);
        }
        if (access > std::numeric_limits<uint64_t>::max() - keyrange_start) {
          return false;
        }
        keyrange_set_.push_back({keyrange_start, access});
        keyrange_start += access;
      }
      keyrange_rand_max_ = keyrange_start;
      if (keyrange_rand_max_ == 0) {
        return false;
      }

      Random64 location_random(keyrange_rand_max_);
      for (int64_t index = 0; index < keyrange_num_; ++index) {
        const uint64_t position =
            location_random.Next() % static_cast<uint64_t>(keyrange_num_);
        std::swap(keyrange_set_[index], keyrange_set_[position]);
      }

      uint64_t offset = 0;
      for (auto& unit : keyrange_set_) {
        unit.keyrange_start = offset;
        offset += unit.keyrange_access;
      }
      return true;
    }

    uint64_t GetKeyID(uint64_t initial_random, double key_dist_a,
                      double key_dist_b) const {
      assert(keyrange_rand_max_ > 0);
      const uint64_t keyrange_random =
          initial_random % keyrange_rand_max_;
      size_t start = 0;
      size_t end = keyrange_set_.size();
      while (start + 1 < end) {
        const size_t middle = start + (end - start) / 2;
        if (keyrange_random < keyrange_set_[middle].keyrange_start) {
          end = middle;
        } else {
          start = middle;
        }
      }

      uint64_t key_offset;
      if (key_dist_a == 0.0 && key_dist_b == 0.0) {
        key_offset = initial_random % keyrange_size_;
      } else {
        const double u = SafeUniformUnit(initial_random, keyrange_size_);
        const uint64_t key_seed =
            PowerCdfInversion(u, key_dist_a, key_dist_b);
        Random64 key_random(key_seed);
        key_offset = key_random.Next() % keyrange_size_;
      }
      return keyrange_size_ * static_cast<uint64_t>(start) + key_offset;
    }

   private:
    uint64_t keyrange_rand_max_ = 0;
    uint64_t keyrange_size_ = 0;
    int64_t keyrange_num_ = 0;
    std::vector<KeyrangeUnit> keyrange_set_;
  };

  static double SineMixRate(double elapsed_seconds) {
    return FLAGS_sine_a *
               std::sin(FLAGS_sine_b * elapsed_seconds + FLAGS_sine_c) +
           FLAGS_sine_d;
  }

  static double AddMixRateNoise(double original, Random64* random) {
    if (FLAGS_sine_mix_rate_noise == 0.0) {
      return original;
    }
    const double unit = static_cast<double>(random->Next() >> 11) *
                        (1.0 / 9007199254740992.0);
    const double delta = (unit - 0.5) * std::abs(FLAGS_sine_a) *
                         FLAGS_sine_mix_rate_noise;
    return std::max(1.0, original + delta);
  }

  static void ThrottleMixGraph(ThreadState* thread) {
    if (!FLAGS_sine_mix_rate) {
      return;
    }

    uint64_t sleep_micros = 0;
    {
      MutexLock lock(&thread->shared->mix_rate_mu);
      const uint64_t now = g_env->NowMicros();
      if (thread->shared->mix_start_micros == 0) {
        thread->shared->mix_start_micros = now;
        thread->shared->mix_last_rate_update_micros = now;
        thread->shared->mix_next_op_micros = static_cast<double>(now);
        thread->shared->mix_current_qps =
            AddMixRateNoise(SineMixRate(0.0), &thread->rand);
      }

      const uint64_t update_interval =
          static_cast<uint64_t>(FLAGS_sine_mix_rate_interval_milliseconds) *
          1000;
      if (now - thread->shared->mix_last_rate_update_micros >=
          update_interval) {
        const double elapsed_seconds =
            static_cast<double>(now - thread->shared->mix_start_micros) /
            1000000.0;
        thread->shared->mix_current_qps = AddMixRateNoise(
            SineMixRate(elapsed_seconds), &thread->rand);
        thread->shared->mix_last_rate_update_micros = now;
      }

      thread->shared->mix_current_qps =
          std::max(1.0, thread->shared->mix_current_qps);
      const double slot =
          std::max(static_cast<double>(now),
                   thread->shared->mix_next_op_micros);
      thread->shared->mix_next_op_micros =
          slot + 1000000.0 / thread->shared->mix_current_qps;
      if (slot > static_cast<double>(now)) {
        sleep_micros = static_cast<uint64_t>(
            std::ceil(slot - static_cast<double>(now)));
      }
    }

    while (sleep_micros > 0) {
      const int sleep_chunk = static_cast<int>(std::min<uint64_t>(
          sleep_micros, static_cast<uint64_t>(std::numeric_limits<int>::max())));
      g_env->SleepForMicroseconds(sleep_chunk);
      sleep_micros -= static_cast<uint64_t>(sleep_chunk);
    }
  }

  void PrintHeader() {
    const int kKeySize = 20 + FLAGS_key_prefix;
    PrintEnvironment();
    std::fprintf(stdout, "Keys:       %d bytes each\n", kKeySize);
    std::fprintf(
        stdout, "Values:     %d bytes each (%d bytes after compression)\n",
        FLAGS_value_size,
        static_cast<int>(FLAGS_value_size * FLAGS_compression_ratio + 0.5));
    std::fprintf(stdout, "Entries:    %d\n", num_);
    std::fprintf(stdout, "RawSize:    %.1f MB (estimated)\n",
                 ((static_cast<int64_t>(kKeySize + FLAGS_value_size) * num_) /
                  1048576.0));
    std::fprintf(
        stdout, "FileSize:   %.1f MB (estimated)\n",
        (((kKeySize + FLAGS_value_size * FLAGS_compression_ratio) * num_) /
         1048576.0));
    PrintWarnings();
    std::fprintf(stdout, "------------------------------------------------\n");
  }

  void PrintWarnings() {
#if defined(__GNUC__) && !defined(__OPTIMIZE__)
    std::fprintf(
        stdout,
        "WARNING: Optimization is disabled: benchmarks unnecessarily slow\n");
#endif
#ifndef NDEBUG
    std::fprintf(
        stdout,
        "WARNING: Assertions are enabled; benchmarks unnecessarily slow\n");
#endif

    // See if snappy is working by attempting to compress a compressible string
    const char text[] = "yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy";
    std::string compressed;
    if (!port::Snappy_Compress(text, sizeof(text), &compressed)) {
      std::fprintf(stdout, "WARNING: Snappy compression is not enabled\n");
    } else if (compressed.size() >= sizeof(text)) {
      std::fprintf(stdout, "WARNING: Snappy compression is not effective\n");
    }
  }

  void PrintEnvironment() {
    std::fprintf(stderr, "TimberSaw:    version %d.%d\n", kMajorVersion,
                 kMinorVersion);

#if defined(__linux)
    time_t now = time(nullptr);
    std::fprintf(stderr, "Date:       %s",
                 ctime(&now));  // ctime() adds newline

    FILE* cpuinfo = std::fopen("/proc/cpuinfo", "r");
    if (cpuinfo != nullptr) {
      char line[1000];
      int num_cpus = 0;
      std::string cpu_type;
      std::string cache_size;
      while (fgets(line, sizeof(line), cpuinfo) != nullptr) {
        const char* sep = strchr(line, ':');
        if (sep == nullptr) {
          continue;
        }
        Slice key = TrimSpace(Slice(line, sep - 1 - line));
        Slice val = TrimSpace(Slice(sep + 1));
        if (key == "model name") {
          ++num_cpus;
          cpu_type = val.ToString();
        } else if (key == "table_cache size") {
          cache_size = val.ToString();
        }
      }
      std::fclose(cpuinfo);
      std::fprintf(stderr, "CPU:        %d * %s\n", num_cpus, cpu_type.c_str());
      std::fprintf(stderr, "CPUCache:   %s\n", cache_size.c_str());
    }
#endif
  }

 public:
  Benchmark()
      : cache_(FLAGS_cache_size >= 0 ? NewLRUCache(FLAGS_cache_size) : nullptr),
        filter_policy_(FLAGS_bloom_bits >= 0
                           ? NewBloomFilterPolicy(FLAGS_bloom_bits)
                           : nullptr),
        db_(nullptr),
        num_(FLAGS_num),
        value_size_(FLAGS_value_size),
        entries_per_batch_(1),
        reads_(FLAGS_reads < 0 ? FLAGS_num : FLAGS_reads),
        heap_counter_(0),
        count_comparator_(BytewiseComparator()),
        total_thread_count_(0) {
    std::vector<std::string> files;
    g_env->GetChildren(FLAGS_db, &files);
    for (size_t i = 0; i < files.size(); i++) {
      if (Slice(files[i]).starts_with("heap-")) {
        g_env->RemoveFile(std::string(FLAGS_db) + "/" + files[i]);
      }
    }
    if (!FLAGS_use_existing_db) {
      DestroyDB(FLAGS_db, Options());
    }
  }

  ~Benchmark() {
    delete db_;
    delete cache_;
    delete filter_policy_;
  }
  Slice AllocateKey(std::unique_ptr<const char[]>* key_guard) {
    char* data = new char[FLAGS_key_size];
    const char* const_data = data;
    key_guard->reset(const_data);
    return Slice(key_guard->get(), FLAGS_key_size);
  }
  Slice AllocateKey(std::unique_ptr<const char[]>* key_guard, size_t key_size) {
    char* data = new char[key_size];
    const char* const_data = data;
    key_guard->reset(const_data);
    return Slice(key_guard->get(), key_size);
  }
  void GenerateKeyFromInt(uint64_t v, Slice* key) {

    char* start = const_cast<char*>(key->data());
    char* pos = start;
//    if (keys_per_prefix_ > 0) {
//      int64_t num_prefix = num_keys / keys_per_prefix_;
//      int64_t prefix = v % num_prefix;
//      int bytes_to_fill = std::min(prefix_size_, 8);
//      if (port::kLittleEndian) {
//        for (int i = 0; i < bytes_to_fill; ++i) {
//          pos[i] = (prefix >> ((bytes_to_fill - i - 1) << 3)) & 0xFF;
//        }
//      } else {
//        memcpy(pos, static_cast<void*>(&prefix), bytes_to_fill);
//      }
//      if (prefix_size_ > 8) {
//        // fill the rest with 0s
//        memset(pos + 8, '0', prefix_size_ - 8);
//      }
//      pos += prefix_size_;
//    }

    int bytes_to_fill = std::min(FLAGS_key_size, 8);
    if (port::kLittleEndian) {
      for (int i = 0; i < bytes_to_fill; ++i) {
        pos[i] = (v >> ((bytes_to_fill - i - 1) << 3)) & 0xFF;
      }
    } else {
      memcpy(pos, static_cast<void*>(&v), bytes_to_fill);
    }
    pos += bytes_to_fill;
    if (FLAGS_key_size > pos - start) {
      memset(pos, '0', FLAGS_key_size - (pos - start));
    }
  }
  void Run() {

    PrintHeader();
    Open();

    const char* benchmarks = FLAGS_benchmarks;
//    Validation_Write();
    while (benchmarks != nullptr) {

      const char* sep = strchr(benchmarks, ',');
      Slice name;
      if (sep == nullptr) {
        name = benchmarks;
        benchmarks = nullptr;
      } else {
        name = Slice(benchmarks, sep - benchmarks);
        benchmarks = sep + 1;
      }

      // Reset parameters that may be overridden below
      num_ = FLAGS_num;
      reads_ = (FLAGS_reads < 0 ? FLAGS_num : FLAGS_reads);
      value_size_ = FLAGS_value_size;
      entries_per_batch_ = 1;
      write_options_ = WriteOptions();

      void (Benchmark::*method)(ThreadState*) = nullptr;
      bool fresh_db = false;
      int num_threads = FLAGS_threads;

      if (name == Slice("open")) {
        method = &Benchmark::OpenBench;
        num_ /= 10000;
        if (num_ < 1) num_ = 1;
      } else if (name == Slice("fillseq")) {
        fresh_db = true;
        method = &Benchmark::WriteSeq;
      } else if (name == Slice("fillbatch")) {
        fresh_db = true;
        entries_per_batch_ = 1000;
        method = &Benchmark::WriteSeq;
      } else if (name == Slice("fillrandom")) {
        fresh_db = true;
        method = &Benchmark::WriteRandom;
      } else if (name == Slice("fillrandomshard")) {
        fresh_db = true;
        method = &Benchmark::WriteRandomSharded;
      } else if (name == Slice("overwrite")) {
        fresh_db = false;
        method = &Benchmark::WriteRandom;
      } else if (name == Slice("fillsync")) {
        fresh_db = true;
        num_ /= 1000;
        write_options_.sync = true;
        method = &Benchmark::WriteRandom;
      } else if (name == Slice("fill100K")) {
        fresh_db = true;
        num_ /= 1000;
        value_size_ = 100 * 1000;
        method = &Benchmark::WriteRandom;
      } else if (name == Slice("readseq")) {
        method = &Benchmark::ReadSequential;
      } else if (name == Slice("readreverse")) {
        method = &Benchmark::ReadReverse;
      } else if (name == Slice("readrandom")) {
        method = &Benchmark::ReadRandom;
      } else if (name == Slice("readrandomrange")) {
        method = &Benchmark::RangeReadRandom;
      } else if (name == Slice("readrandomshard")) {
        method = &Benchmark::ReadRandom_Sharded;
      } else if (name == Slice("readrandomwriterandom")) {
        method = &Benchmark::ReadRandomWriteRandom;
      } else if (name == Slice("mixgraph")) {
        method = &Benchmark::MixGraph;
      } else if (name == Slice("mixgraphshard")) {
        method = &Benchmark::MixGraphSharded;
      } else if (name == Slice("readmissing")) {
        method = &Benchmark::ReadMissing;
      } else if (name == Slice("seekrandom")) {
        method = &Benchmark::SeekRandom;
      } else if (name == Slice("seekordered")) {
        method = &Benchmark::SeekOrdered;
      } else if (name == Slice("readhot")) {
        method = &Benchmark::ReadHot;
      } else if (name == Slice("readrandomsmall")) {
        reads_ /= 1000;
        method = &Benchmark::ReadRandom;
      } else if (name == Slice("deleteseq")) {
        method = &Benchmark::DeleteSeq;
      } else if (name == Slice("deleterandom")) {
        method = &Benchmark::DeleteRandom;
      } else if (name == Slice("readwhilewriting")) {
        num_threads++;  // Add extra thread for writing
        method = &Benchmark::ReadWhileWriting;
      } else if (name == Slice("readwhilewriting_fixednum")) {
        num_threads++;  // Add extra thread for writing
        method = &Benchmark::ReadWhileWriting_fixnum;
      } else if (name == Slice("compact")) {
        method = &Benchmark::Compact;
      } else if (name == Slice("crc32c")) {
        method = &Benchmark::Crc32c;
      } else if (name == Slice("snappycomp")) {
        method = &Benchmark::SnappyCompress;
      } else if (name == Slice("snappyuncomp")) {
        method = &Benchmark::SnappyUncompress;
      } else if (name == Slice("heapprofile")) {
        HeapProfile();
      } else if (name == Slice("stats")) {
        PrintStats("TimberSaw.stats");
      } else if (name == Slice("sstables")) {
        PrintStats("TimberSaw.sstables");
      } else {
        if (!name.empty()) {  // No error message for empty name
          std::fprintf(stderr, "unknown benchmark '%s'\n",
                       name.ToString().c_str());
        }
      }

      if (fresh_db) {
        if (FLAGS_use_existing_db) {
          std::fprintf(stdout, "%-12s : skipped (--use_existing_db is true)\n",
                       name.ToString().c_str());
          method = nullptr;
        } else {
          delete db_;
          db_ = nullptr;
          DestroyDB(FLAGS_db, Options());
          Open();
          DEBUG("The second open finished.\n");
        }
      }

      if (method != nullptr) {
#ifdef PROCESSANALYSIS
        if (method == &Benchmark::ReadRandom || method == &Benchmark::ReadWhileWriting){
          TableCache::CleanAll();
        }
#endif
        DEBUG("The benchmark start.\n");
        RunBenchmark(num_threads, name, method);
        DEBUG("Benchmark finished\n");

      }
    }
    // Keep faster compute nodes connected until every node has completed the
    // full benchmark list.  Without this final reusable barrier, a fast node
    // can exit while another node is still running; the memory-node heartbeat
    // then posts to the disconnected main QP and terminates the shared Server,
    // which in turn causes transport retry errors on the remaining client.
    std::fprintf(stdout, "Waiting at final compute-node barrier\n");
    std::fflush(stdout);
    rdma_mg->sync_with_computes_Cside(true);
    std::fprintf(stdout, "Final compute-node barrier completed\n");
    std::fflush(stdout);
//    Validation_Read();
  }

 private:
  struct ThreadArg {
    Benchmark* bm;
    SharedState* shared;
    ThreadState* thread;
    void (Benchmark::*method)(ThreadState*);
  };

  static void ThreadBody(void* v) {
    ThreadArg* arg = reinterpret_cast<ThreadArg*>(v);
    SharedState* shared = arg->shared;
    ThreadState* thread = arg->thread;
    printf("Wait for thread start\n");
    {
      MutexLock l(&shared->mu);
      shared->num_initialized++;
      if (shared->num_initialized >= shared->total) {
        shared->cv.SignalAll();
      }
      while (!shared->start) {
        shared->cv.Wait();
      }
    }
    printf("Threads start to run\n");
    thread->stats.Start();
    (arg->bm->*(arg->method))(thread);
    thread->stats.Stop();

    {
      MutexLock l(&shared->mu);
      shared->num_done.fetch_add(1);
      if (shared->num_done >= shared->total) {
        shared->cv.SignalAll();
      }
    }
  }
  void print_throuput_every_batch(ThreadArg* arg, int n, Stats* batch_print_stat,
                               SharedState* shared_state, int thread_num,
                               Slice name) {
    batch_print_stat->Start();
    FILE * file = fopen("throughput_batch_print.txt", "a");
    while (shared_state->num_done!=thread_num){
      shared_state->mu_1.Lock();
      while (!shared_state->batch_ready) {
        shared_state->cv_1.Wait();
      }
      shared_state->batch_ready = false;

      for (int i = 0; i < n; i++) {
        batch_print_stat->Merge_batch(arg[i].thread->stats);
      }
      batch_print_stat->Report_Batch(name, n, file);
      shared_state->mu_1.Unlock();
    }
    fclose(file);
  }

  static void AddMixGraphSummary(const SharedState& shared, Stats* stats) {
    const uint64_t gets = shared.mix_gets.load();
    const uint64_t puts = shared.mix_puts.load();
    const uint64_t seeks = shared.mix_seeks.load();
    const uint64_t get_found = shared.mix_get_found.load();
    const uint64_t seek_found = shared.mix_seek_found.load();
    const uint64_t value_bytes = shared.mix_value_bytes.load();
    const uint64_t scanned_keys = shared.mix_scanned_keys.load();
    const double average_value_size =
        puts == 0 ? 0.0 : static_cast<double>(value_bytes) / puts;
    const double average_scan_length =
        seeks == 0 ? 0.0 : static_cast<double>(scanned_keys) / seeks;

    char message[320];
    std::snprintf(
        message, sizeof(message),
        "( Gets:%" PRIu64 " Puts:%" PRIu64 " Seeks:%" PRIu64
        " GetFound:%" PRIu64 " SeekFound:%" PRIu64
        " avg_value:%.1f avg_scan:%.1f)",
        gets, puts, seeks, get_found, seek_found, average_value_size,
        average_scan_length);
    stats->AddMessage(message);
  }

  static void ReportMixGraphLatency(const SharedState& shared) {
    const MixGraphLatencyHistogram& latency = shared.mix_latency;
    std::fprintf(stdout,
                 "Stage [MIXGRAPH] | Latency Samples: %" PRIu64
                 " | Max: %.4f us\n",
                 latency.SampleCount(), latency.MaxMicros());
    std::fprintf(stdout, "Stage [MIXGRAPH] | Avg Latency: %.4f us\n",
                 latency.AverageMicros());
    std::fprintf(stdout,
                 "Stage [MIXGRAPH] | Tail Latency | P99: %.4f us\n",
                 latency.PercentileMicros(0.99));
    std::fflush(stdout);
  }

  void RunBenchmark(int n, Slice name,
                    void (Benchmark::*method)(ThreadState*)) {
//    printf("Bechmark start\n");
// 🌟 新增：清理上次实验留下的验证 Key
    validation_keys.clear();
    std::vector<std::string>().swap(validation_keys); // 彻底释放内存容量
    if (method == &Benchmark::WriteRandom || method == &Benchmark::WriteRandomSharded)
      Validation_Write();
//    if (name.ToString() == "readrandom"){
//    }
    SharedState shared(n);
    //TODO(chuqing): try to activate here, but failed
    ThreadArg* arg = new ThreadArg[n];
    for (int i = 0; i < n; i++) {
#ifdef NUMA
      if (FLAGS_enable_numa) {
        // Performs a local allocation of memory to threads in numa node.
        int n_nodes = numa_num_task_nodes();  // Number of nodes in NUMA.
        numa_exit_on_error = 1;
        int numa_node = i % n_nodes;
        bitmask* nodes = numa_allocate_nodemask();
        numa_bitmask_clearall(nodes);
        numa_bitmask_setbit(nodes, numa_node);
        // numa_bind() call binds the process to the node and these
        // properties are passed on to the thread that is created in
        // StartThread method called later in the loop.
        numa_bind(nodes);
        numa_set_strict(1);
        numa_free_nodemask(nodes);
      }
#endif
      arg[i].bm = this;
      arg[i].method = method;
      arg[i].shared = &shared;
      ++total_thread_count_;
      // Seed the thread's random state deterministically based upon thread
      // creation across all benchmarks. This ensures that the seeds are unique
      // but reproducible when rerunning the same set of benchmarks.
      arg[i].thread = new ThreadState(i, /*seed=*/1000 + total_thread_count_);
      arg[i].thread->shared = &shared;
      printf("start front-end threads\n");
      g_env->StartThread(ThreadBody, &arg[i]);
    }
    std::thread* t_print = nullptr;
    if (FLAGS_batchprint){
      Stats batch_stat;
      t_print = new std::thread(&Benchmark::print_throuput_every_batch, this, arg, n, &batch_stat, &shared, n, name);
      t_print->detach();
    }

    shared.mu.Lock();
    while (shared.num_initialized < n) {
      shared.cv.Wait();
    }
    //sync with all the other compute nodes here
    rdma_mg->sync_with_computes_Cside();

    shared.start = true;
    rdma_mg->Print_Remote_CPU_RPC(0);
    shared.cv.SignalAll();
    while (shared.num_done < n) {
      shared.cv.Wait();
    }
    shared.mu.Unlock();
//    if (FLAGS_batchprint){
//      t_print->join();
//      delete t_print;
//    }
    if (method == &Benchmark::MixGraph ||
        method == &Benchmark::MixGraphSharded) {
      AddMixGraphSummary(shared, &arg[0].thread->stats);
    }
    for (int i = 1; i < n; i++) {
      arg[0].thread->stats.Merge(arg[i].thread->stats);
    }
    arg[0].thread->stats.Report(name);
    if (method == &Benchmark::MixGraph ||
        method == &Benchmark::MixGraphSharded) {
      ReportMixGraphLatency(shared);
    }
    if (FLAGS_comparisons) {
      fprintf(stdout, "Comparisons: %zu\n", count_comparator_.comparisons());
      count_comparator_.reset();
      fflush(stdout);
    }

    for (int i = 0; i < n; i++) {
      delete arg[i].thread;
    }
    delete[] arg;
    rdma_mg->Print_Remote_CPU_RPC(0);
    db_->WaitforAllbgtasks(false);
    if (method == &Benchmark::WriteRandom || method == &Benchmark::WriteRandomSharded)
      sleep(3); // wait for the last sstable disgestion.

    if (method == &Benchmark::ReadRandom || method == &Benchmark::ReadRandom_Sharded)
      Validation_Read();
    std::vector<std::string>().swap(validation_keys); // 彻底释放内存容量
  }

  void Crc32c(ThreadState* thread) {
    // Checksum about 500MB of data total
    const int size = 4096;
    const char* label = "(4K per op)";
    std::string data(size, 'x');
    int64_t bytes = 0;
    uint32_t crc = 0;
    while (bytes < 500 * 1048576) {
      crc = crc32c::Value(data.data(), size);
      thread->stats.FinishedSingleOp();
      bytes += size;
    }
    // Print so result is not dead
    std::fprintf(stderr, "... crc=0x%x\r", static_cast<unsigned int>(crc));

    thread->stats.AddBytes(bytes);
    thread->stats.AddMessage(label);
  }

  void SnappyCompress(ThreadState* thread) {
    RandomGenerator gen;
    Slice input = gen.Generate(Options().block_size);
    int64_t bytes = 0;
    int64_t produced = 0;
    bool ok = true;
    std::string compressed;
    while (ok && bytes < 1024 * 1048576) {  // Compress 1G
      ok = port::Snappy_Compress(input.data(), input.size(), &compressed);
      produced += compressed.size();
      bytes += input.size();
      thread->stats.FinishedSingleOp();
    }

    if (!ok) {
      thread->stats.AddMessage("(snappy failure)");
    } else {
      char buf[100];
      std::snprintf(buf, sizeof(buf), "(output: %.1f%%)",
                    (produced * 100.0) / bytes);
      thread->stats.AddMessage(buf);
      thread->stats.AddBytes(bytes);
    }
  }

  void SnappyUncompress(ThreadState* thread) {
    RandomGenerator gen;
    Slice input = gen.Generate(Options().block_size);
    std::string compressed;
    bool ok = port::Snappy_Compress(input.data(), input.size(), &compressed);
    int64_t bytes = 0;
    char* uncompressed = new char[input.size()];
    while (ok && bytes < 1024 * 1048576) {  // Compress 1G
      ok = port::Snappy_Uncompress(compressed.data(), compressed.size(),
                                   uncompressed);
      bytes += input.size();
      thread->stats.FinishedSingleOp();
    }
    delete[] uncompressed;

    if (!ok) {
      thread->stats.AddMessage("(snappy failure)");
    } else {
      thread->stats.AddBytes(bytes);
    }
  }

  void Open() {
    assert(db_ == nullptr);
    Options options;
    options.env = g_env;
    options.create_if_missing = !FLAGS_use_existing_db;
    options.block_cache = cache_;
    options.write_buffer_size = FLAGS_write_buffer_size;
    options.max_file_size = FLAGS_max_file_size;
    options.block_size = FLAGS_block_size;
    options.bloom_bits = FLAGS_bloom_bits;
    options.block_restart_interval = FLAGS_block_restart_interval;
    if (FLAGS_comparisons) {
      options.comparator = &count_comparator_;
    }
#if TABLE_STRATEGY==2
//    options.max_open_files = FLAGS_open_files;

#else
    options.max_open_files = FLAGS_open_files;

#endif
    options.filter_policy = filter_policy_;
    options.reuse_logs = FLAGS_reuse_logs;
    //
    rdma_mg = Env::Default()->rdma_mg.get();
    //TODO: Keep every compute node have 100 million key range
        number_of_key_total = FLAGS_num*FLAGS_threads*rdma_mg->compute_nodes.size(); // whole range.
        number_of_key_per_compute = FLAGS_num*FLAGS_threads;

//    number_of_key_total = FLAGS_num*FLAGS_threads; // whole range.
//    number_of_key_per_compute =
//        number_of_key_total /rdma_mg->compute_nodes.size();

    if (FLAGS_fixed_compute_shards_num > 0){
      options.ShardInfo = new std::vector<std::pair<Slice,Slice>>();
      number_of_key_per_shard = number_of_key_per_compute
                                /FLAGS_fixed_compute_shards_num;
      for (int i = 0; i < FLAGS_fixed_compute_shards_num; ++i) {
        char* data_low = new char[FLAGS_key_size];
        char* data_up = new char[FLAGS_key_size];
        Slice key_low  = Slice(data_low, FLAGS_key_size);
        Slice key_up  = Slice(data_up, FLAGS_key_size);
        uint64_t lower_bound = number_of_key_per_compute*(rdma_mg->node_id -1)/2
                               + i*number_of_key_per_shard;
        uint64_t upper_bound = number_of_key_per_compute*(rdma_mg->node_id -1)/2
                               + (i+1)*number_of_key_per_shard;
        //in case that the number_of_key_per_shard is rounded down.
        if (i == FLAGS_fixed_compute_shards_num-1){
          upper_bound = number_of_key_per_compute*(rdma_mg->node_id + 1)/2;
        }
        GenerateKeyFromInt(lower_bound, &key_low);
        GenerateKeyFromInt(upper_bound, &key_up);
        options.ShardInfo->emplace_back(key_low,key_up);
      }
    }else if (rdma_mg->memory_nodes.size()> 1){
      options.ShardInfo = new std::vector<std::pair<Slice,Slice>>();
      number_of_key_per_shard = number_of_key_per_compute
                                /rdma_mg->memory_nodes.size();
      for (int i = 0; i < rdma_mg->memory_nodes.size(); ++i) {
        char* data_low = new char[FLAGS_key_size];
        char* data_up = new char[FLAGS_key_size];
        Slice key_low  = Slice(data_low, FLAGS_key_size);
        Slice key_up  = Slice(data_up, FLAGS_key_size);
        uint64_t lower_bound = number_of_key_per_compute*(rdma_mg->node_id -1)/2
                               + i*number_of_key_per_shard;
        uint64_t upper_bound = number_of_key_per_compute*(rdma_mg->node_id -1)/2
                               + (i+1)*number_of_key_per_shard;
        if (i == rdma_mg->memory_nodes.size()-1){
          // in case that the number_of_key_pershard round down.
          upper_bound = number_of_key_per_compute*(rdma_mg->node_id + 1)/2;
        }
        GenerateKeyFromInt(lower_bound, &key_low);
        GenerateKeyFromInt(upper_bound, &key_up);
        options.ShardInfo->emplace_back(key_low,key_up);
      }




    }

    Status s = DB::Open(options, FLAGS_db, &db_);
    if (!s.ok()) {
      std::fprintf(stderr, "open error: %s\n", s.ToString().c_str());
      std::exit(1);
    }
  }

  void OpenBench(ThreadState* thread) {
    for (int i = 0; i < num_; i++) {
      delete db_;
      Open();
      thread->stats.FinishedSingleOp();
    }
  }

  void WriteSeq(ThreadState* thread) { DoWrite(thread, true); }

  void WriteRandom(ThreadState* thread) { DoWrite(thread, false); }
  void WriteRandomSharded(ThreadState* thread) { DoWrite_Sharded(thread, false); }
  void Validation_Write() {
    Random64 rand(123);
    RandomGenerator gen;
    Status s;
    std::unique_ptr<const char[]> key_guard;
    WriteBatch batch;
    Slice key = AllocateKey(&key_guard, FLAGS_key_size+1);
    for (int i = 0; i < 1000; i++) {
      batch.Clear();
//      //The key range should be adjustable.
////        const int k = seq ? i + j : thread->rand.Uniform(FLAGS_num*FLAGS_threads);
//      const int k = rand.Next()%(FLAGS_num*FLAGS_threads);
      GenerateKeyFromInt(i, &key);
      key.Reset(key.data(), key.size()-1);
      char to_be_append = 'v';// add an extra char to make key different from write bench.
      assert(key.size() == FLAGS_key_size);
      key.append(&to_be_append, 1);
////      batch.Put(key, gen.Generate(value_size_));
//      batch.Put(key, key);

      s = db_->Put(write_options_, key, key);
      validation_keys.push_back(key.ToString());
    }
    printf("validation write finished\n");
  }
  void Validation_Read() {
    ReadOptions options;
    //TODO(ruihong): specify the table_cache option.
    std::string value;
    int not_found = 0;
//    KeyBuffer key;
    std::unique_ptr<const char[]> key_guard;
    Slice key = AllocateKey(&key_guard);
    for (int i = 0; i < 1000; i++) {
      key = validation_keys[i];
      if (db_->Get(options, key, &value).ok()) {
        if (value != validation_keys[i]){
          printf("The fetched value is not correct");
        }
      }else{
//        printf("Validation failed\n");
        not_found++;
//        assert(false);
      }
    }
    printf("validation read finished, not found num %d\n", not_found);
  }
  void DoWrite(ThreadState* thread, bool seq) {
    if (num_ != FLAGS_num) {
      char msg[100];
      std::snprintf(msg, sizeof(msg), "(%d ops)", num_);
      thread->stats.AddMessage(msg);
    }

    RandomGenerator gen;
    WriteBatch batch;
    Status s;
    int64_t bytes = 0;
//    KeyBuffer key;
    std::unique_ptr<const char[]> key_guard;
    Slice key = AllocateKey(&key_guard);
    for (int i = 0; i < num_; i += entries_per_batch_) {
      batch.Clear();
      for (int j = 0; j < entries_per_batch_; j++) {
        //The key range should be adjustable.
//        const int k = seq ? i + j : thread->rand.Uniform(FLAGS_num*FLAGS_threads);
        const int k = seq ? i + j : thread->rand.Next()%(FLAGS_num*FLAGS_threads);

//        key.Set(k);
        GenerateKeyFromInt(k, &key);
//        batch.Put(key.slice(), gen.Generate(value_size_));
        batch.Put(key, gen.Generate(value_size_));
//        bytes += value_size_ + key.slice().size();
        bytes += value_size_ + key.size();
        thread->stats.FinishedSingleOp();
      }
      s = db_->Write(write_options_, &batch);
      if (!s.ok()) {
        std::fprintf(stderr, "put error: %s\n", s.ToString().c_str());
        std::exit(1);
      }
    }
    thread->stats.AddBytes(bytes);
  }
  void DoWrite_Sharded(ThreadState* thread, bool seq) {
    if (num_ != FLAGS_num) {
      char msg[100];
      std::snprintf(msg, sizeof(msg), "(%d ops)", num_);
      thread->stats.AddMessage(msg);
    }

    RandomGenerator gen;
    WriteBatch batch;
    Status s;
    int64_t bytes = 0;
    //    KeyBuffer key;
    std::unique_ptr<const char[]> key_guard;
    Slice key = AllocateKey(&key_guard);
//    int total_number_of_inserted_key = FLAGS_num*FLAGS_threads;
    uint64_t shard_number_among_computes = (RDMA_Manager::node_id - 1)/2;
    for (int i = 0; i < num_*FLAGS_load_vs_num; i += entries_per_batch_) {
      batch.Clear();
      for (int j = 0; j < entries_per_batch_; j++) {
        //The key range should be adjustable.
        //        const int k = seq ? i + j : thread->rand.Uniform(FLAGS_num*FLAGS_threads);
//        const int k = seq ? i + j : thread->rand.Next()%(number_of_key_per_compute);
        const int k = seq ? i + j : thread->rand.Uniform(number_of_key_per_compute);


        //        key.Set(k);
        GenerateKeyFromInt(
            k + shard_number_among_computes * number_of_key_per_compute, &key);
        //        batch.Put(key.slice(), gen.Generate(value_size_));
        batch.Put(key, gen.Generate(value_size_));
        //        bytes += value_size_ + key.slice().size();
        bytes += value_size_ + key.size();
        thread->stats.FinishedSingleOp();
      }
      s = db_->Write(write_options_, &batch);
      if (!s.ok()) {
        std::fprintf(stderr, "put error: %s\n", s.ToString().c_str());
        std::exit(1);
      }
    }
    thread->stats.AddBytes(bytes);
  }
  void ReadSequential(ThreadState* thread) {
//#ifdef BYTEADDRESSABLE
//    Iterator* iter = db_->NewSEQIterator(ReadOptions());
//#endif
//#ifndef BYTEADDRESSABLE
    Iterator* iter = db_->NewIterator(ReadOptions());
//#endif
    int i = 0;
    int64_t bytes = 0;
    for (iter->SeekToFirst(); i < reads_ && iter->Valid(); iter->Next()) {
      bytes += iter->key().size() + iter->value().size();
      thread->stats.FinishedSingleOp();
      ++i;
    }
    delete iter;
    thread->stats.AddBytes(bytes);
  }

  void ReadReverse(ThreadState* thread) {
    Iterator* iter = db_->NewIterator(ReadOptions());
    int i = 0;
    int64_t bytes = 0;
    for (iter->SeekToLast(); i < reads_ && iter->Valid(); iter->Prev()) {
      bytes += iter->key().size() + iter->value().size();
      thread->stats.FinishedSingleOp();
      ++i;
    }
    delete iter;
    thread->stats.AddBytes(bytes);
  }
  void RangeReadRandom(ThreadState* thread) {
    ReadOptions options;
    //TODO(ruihong): specify the table_cache option.
    std::string value;
    int found = 0;
    //    KeyBuffer key;
    std::unique_ptr<const char[]> key_guard1;
    std::unique_ptr<const char[]> key_guard2;
    Slice key_start = AllocateKey(&key_guard1);
    Slice key_end = AllocateKey(&key_guard2);
    int i = 0;
    int range_length = 1000*1000;
    char value_buff[FLAGS_value_size];
//#ifdef BYTEADDRESSABLE
//    Iterator* iter = db_->NewSEQIterator(options);
//#else
    Iterator* iter = db_->NewIterator(options);
//#endif
    while(i < reads_){
      //      const int k = thread->rand.Uniform(FLAGS_num*FLAGS_threads);// make it uniform as write.
      int k_start = thread->rand.Next()%(FLAGS_num*FLAGS_threads - range_length); //do not go out of bound
//      int k_end = thread->rand.Next()%(FLAGS_num*FLAGS_threads);
      int k_end = k_start + range_length;
      //TODO: directly use k_start + some value as k_end;
//      if (k_end < k_start){
//        int temp = k_start;
//        k_start = k_end;
//        k_end = temp;
//      }
      //
      //            key.Set(k);
      GenerateKeyFromInt(k_start, &key_start);
      GenerateKeyFromInt(k_end, &key_end);
      //      if (db_->Get(options, key.slice(), &value).ok()) {
      //        found++;
      //      }

      iter->Seek(key_start);
      int move_forward_counter = 0;
      // iter not valid after seek, why?
      while(iter->key().compare(key_end) <= 0 ){
        memcpy(value_buff, iter->value().data(), FLAGS_value_size);

        found++;
        move_forward_counter++;
        thread->stats.FinishedSingleOp();
        iter->Next();
      }


      i = i+ range_length;

    }
    char msg[100];
    std::snprintf(msg, sizeof(msg), "(%d of %d found)", found, num_);
    thread->stats.AddMessage(msg);
  }
  void ReadRandom(ThreadState* thread) {
    ReadOptions options;
    //TODO(ruihong): specify the table_cache option.
    std::string value;
    int found = 0;
//    KeyBuffer key;
    std::unique_ptr<const char[]> key_guard;
    Slice key = AllocateKey(&key_guard);
    for (int i = 0; i < reads_; i++) {
//      const int k = thread->rand.Uniform(FLAGS_num*FLAGS_threads);// make it uniform as write.
      const int k = thread->rand.Next()%(FLAGS_num*FLAGS_threads);
//
//            key.Set(k);
      GenerateKeyFromInt(k, &key);
//      if (db_->Get(options, key.slice(), &value).ok()) {
//        found++;
//      }
      if (db_->Get(options, key, &value).ok()) {
        found++;
      }
      thread->stats.FinishedSingleOp();
    }
    char msg[100];
    std::snprintf(msg, sizeof(msg), "(%d of %d found)", found, num_);
    thread->stats.AddMessage(msg);
  }
  void ReadRandom_Sharded(ThreadState* thread) {
    ReadOptions options;
    //TODO(ruihong): specify the cache option.
    std::string value;
    int found = 0;
    //    KeyBuffer key;
    std::unique_ptr<const char[]> key_guard;
    Slice key = AllocateKey(&key_guard);
//    int total_number_of_inserted_key = FLAGS_num*FLAGS_threads;
    uint64_t shard_number_among_computes = (RDMA_Manager::node_id - 1)/2;
    for (int i = 0; i < reads_; i++) {
      //      const int k = thread->rand.Uniform(FLAGS_num*FLAGS_threads);// make it uniform as write.
//      const int k = thread->rand.Next()%(number_of_key_per_compute);
      const int k = thread->rand.Uniform(number_of_key_per_compute);
      //
      //            key.Set(k);
      GenerateKeyFromInt(k + shard_number_among_computes * number_of_key_per_compute,
                         &key);
      //      if (db_->Get(options, key.slice(), &value).ok()) {
      //        found++;
      //      }
      if (db_->Get(options, key, &value).ok()) {
        found++;
      }
      thread->stats.FinishedSingleOp();
    }
    char msg[100];
    std::snprintf(msg, sizeof(msg), "(%d of %d found)", found, reads_);
    thread->stats.AddMessage(msg);
  }
  // This is different from ReadWhileWriting because it does not use
  // an extra thread.
  void ReadRandomWriteRandom(ThreadState* thread) {
    ReadOptions options;
    RandomGenerator gen;
    std::string value;
    int64_t found = 0;
    int get_weight = 0;
    int put_weight = 0;
    int64_t reads_done = 0;
    int64_t writes_done = 0;
    Duration duration(FLAGS_duration, FLAGS_num);

    std::unique_ptr<const char[]> key_guard;
    Slice key = AllocateKey(&key_guard);
    printf("Read percentage is %%%d\n", FLAGS_readwritepercent);
    uint64_t time_elapse;
    // the number of iterations is the larger of read_ or write_
    while (!duration.Done(1)) {
//      DB* db = SelectDB(thread);
GenerateKeyFromInt(thread->rand.Next() % (FLAGS_num * FLAGS_threads), &key);
      if (get_weight == 0 && put_weight == 0) {
        // one batch completed, reinitialize for next batch
        get_weight = FLAGS_readwritepercent;
        put_weight = 100 - get_weight;
      }
      if (get_weight > 0) {
        // do all the gets first
        //TODO: remove the time print.
//        auto start = std::chrono::high_resolution_clock::now();
        Status s = db_->Get(options, key, &value);
//        auto stop = std::chrono::high_resolution_clock::now();
//        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
//        time_elapse+=duration.count();

        if (!s.ok() && !s.IsNotFound()) {
          fprintf(stderr, "get error: %s\n", s.ToString().c_str());
          // we continue after error rather than exiting so that we can
          // find more errors if any
        } else if (!s.IsNotFound()) {
          found++;
        }
        get_weight--;
        reads_done++;
        thread->stats.FinishedSingleOp();
//        thread->stats.FinishedOps(nullptr, db, 1, kRead);
      } else  if (put_weight > 0) {
        // then do all the corresponding number of puts
        // for all the gets we have done earlier
        Status s = db_->Put(write_options_, key, gen.Generate(value_size_));
        if (!s.ok()) {
          fprintf(stderr, "put error: %s\n", s.ToString().c_str());
          exit(1);
        }
        put_weight--;
        writes_done++;
        thread->stats.FinishedSingleOp();
//        thread->stats.FinishedOps(nullptr, db, 1, kWrite);
      }
    }
    char msg[100];
    snprintf(msg, sizeof(msg), "( reads:%" PRIu64 " writes:%" PRIu64 \
                               " total:%" PRIu64 " found:%" PRIu64 ")",
             reads_done, writes_done, FLAGS_num, found);
//    printf("Read average latency is %lu\n", time_elapse/reads_done);
    thread->stats.AddMessage(msg);
  }

  void MixGraph(ThreadState* thread) { DoMixGraph(thread, false); }

  void MixGraphSharded(ThreadState* thread) { DoMixGraph(thread, true); }

  void DoMixGraph(ThreadState* thread, bool use_compute_local_keyspace) {
    const uint64_t key_count = static_cast<uint64_t>(FLAGS_num) *
                               static_cast<uint64_t>(FLAGS_threads);
    uint64_t key_base = 0;
    if (use_compute_local_keyspace) {
      const uint64_t compute_index =
          static_cast<uint64_t>((RDMA_Manager::node_id - 1) / 2);
      key_base = compute_index * key_count;
    }

    const bool use_keyrange_model =
        FLAGS_keyrange_dist_a != 0.0 || FLAGS_keyrange_dist_b != 0.0 ||
        FLAGS_keyrange_dist_c != 0.0 || FLAGS_keyrange_dist_d != 0.0;
    const bool use_key_distribution =
        FLAGS_key_dist_a != 0.0 && FLAGS_key_dist_b != 0.0;

    GenerateTwoTermExpKeys keyrange_generator;
    if (use_keyrange_model &&
        !keyrange_generator.Initiate(
            key_count, FLAGS_keyrange_num, FLAGS_keyrange_dist_a,
            FLAGS_keyrange_dist_b, FLAGS_keyrange_dist_c,
            FLAGS_keyrange_dist_d)) {
      std::fprintf(stderr,
                   "Unable to initialize the MixGraph key-range model\n");
      std::exit(1);
    }

    QueryDecider query_decider;
    query_decider.Initiate({FLAGS_mix_get_ratio, FLAGS_mix_put_ratio,
                            FLAGS_mix_seek_ratio});

    ReadOptions read_options;
    RandomGenerator value_generator;
    std::string value;
    std::unique_ptr<const char[]> key_guard;
    Slice key = AllocateKey(&key_guard);
    Duration duration(FLAGS_duration, reads_);

    uint64_t gets = 0;
    uint64_t puts = 0;
    uint64_t seeks = 0;
    uint64_t get_found = 0;
    uint64_t seek_found = 0;
    uint64_t total_value_bytes = 0;
    uint64_t total_scanned_keys = 0;
    int64_t bytes = 0;
    MixGraphLatencyHistogram latency;

    while (!duration.Done(1)) {
      const uint64_t initial_random = thread->rand.Next();
      const double distribution_u =
          SafeUniformUnit(initial_random, key_count);

      uint64_t local_key_id;
      if (use_keyrange_model) {
        local_key_id = keyrange_generator.GetKeyID(
            initial_random, FLAGS_key_dist_a, FLAGS_key_dist_b);
      } else if (use_key_distribution) {
        const uint64_t key_seed = PowerCdfInversion(
            distribution_u, FLAGS_key_dist_a, FLAGS_key_dist_b);
        Random64 key_random(key_seed);
        local_key_id = key_random.Next() % key_count;
      } else {
        local_key_id = initial_random % key_count;
      }
      GenerateKeyFromInt(key_base + local_key_id, &key);

      const int query_type = query_decider.GetType(initial_random);
      ThrottleMixGraph(thread);

      if (query_type == 0) {
        ++gets;
        const auto request_start = std::chrono::steady_clock::now();
        const Status status = db_->Get(read_options, key, &value);
        const auto request_finish = std::chrono::steady_clock::now();
        const auto latency_ns = std::chrono::duration_cast<
            std::chrono::nanoseconds>(request_finish - request_start).count();
        latency.Add(static_cast<uint64_t>(latency_ns));
        if (status.ok()) {
          ++get_found;
          bytes += static_cast<int64_t>(key.size() + value.size());
        } else if (!status.IsNotFound()) {
          std::fprintf(stderr, "MixGraph get error: %s\n",
                       status.ToString().c_str());
        }
      } else if (query_type == 1) {
        ++puts;
        int64_t value_size = ParetoCdfInversion(
            distribution_u, FLAGS_value_theta, FLAGS_value_k,
            FLAGS_value_sigma);
        value_size = std::max<int64_t>(10, value_size);
        value_size =
            std::min<int64_t>(value_size, FLAGS_mix_max_value_size);
        const Slice generated_value =
            value_generator.Generate(static_cast<size_t>(value_size));
        const auto request_start = std::chrono::steady_clock::now();
        const Status status = db_->Put(write_options_, key, generated_value);
        const auto request_finish = std::chrono::steady_clock::now();
        const auto latency_ns = std::chrono::duration_cast<
            std::chrono::nanoseconds>(request_finish - request_start).count();
        latency.Add(static_cast<uint64_t>(latency_ns));
        if (!status.ok()) {
          std::fprintf(stderr, "MixGraph put error: %s\n",
                       status.ToString().c_str());
          std::exit(1);
        }
        total_value_bytes += static_cast<uint64_t>(value_size);
        bytes += static_cast<int64_t>(key.size()) + value_size;
      } else {
        ++seeks;
        int64_t scan_length = ParetoCdfInversion(
            distribution_u, FLAGS_iter_theta, FLAGS_iter_k,
            FLAGS_iter_sigma);
        scan_length = std::max<int64_t>(0, scan_length);
        scan_length =
            std::min<int64_t>(scan_length, FLAGS_mix_max_scan_len);

        const auto request_start = std::chrono::steady_clock::now();
        Iterator* iterator = db_->NewIterator(read_options);
        if (iterator != nullptr) {
          iterator->Seek(key);
          if (iterator->Valid() && iterator->key().compare(key) == 0) {
            ++seek_found;
          }

          for (int64_t scanned = 0;
               scanned < scan_length && iterator->Valid(); ++scanned) {
            bytes += static_cast<int64_t>(iterator->key().size() +
                                          iterator->value().size());
            ++total_scanned_keys;
            iterator->Next();
          }
          if (!iterator->status().ok()) {
            std::fprintf(stderr, "MixGraph iterator error: %s\n",
                         iterator->status().ToString().c_str());
          }
          delete iterator;
        }
        const auto request_finish = std::chrono::steady_clock::now();
        const auto latency_ns = std::chrono::duration_cast<
            std::chrono::nanoseconds>(request_finish - request_start).count();
        latency.Add(static_cast<uint64_t>(latency_ns));
      }
      thread->stats.FinishedSingleOp();
    }

    thread->shared->mix_gets.fetch_add(gets);
    thread->shared->mix_puts.fetch_add(puts);
    thread->shared->mix_seeks.fetch_add(seeks);
    thread->shared->mix_get_found.fetch_add(get_found);
    thread->shared->mix_seek_found.fetch_add(seek_found);
    thread->shared->mix_value_bytes.fetch_add(total_value_bytes);
    thread->shared->mix_scanned_keys.fetch_add(total_scanned_keys);
    {
      MutexLock lock(&thread->shared->mix_latency_mu);
      thread->shared->mix_latency.Merge(latency);
    }
    thread->stats.AddBytes(bytes);
  }

  void ReadMissing(ThreadState* thread) {
    ReadOptions options;
    std::string value;
    KeyBuffer key;
    for (int i = 0; i < reads_; i++) {
      const int k = thread->rand.Uniform(FLAGS_num);
      key.Set(k);
      Slice s = Slice(key.slice().data(), key.slice().size() - 1);
      db_->Get(options, s, &value);
      thread->stats.FinishedSingleOp();
    }
  }

  void ReadHot(ThreadState* thread) {
    ReadOptions options;
    std::string value;
    const int range = (FLAGS_num + 99) / 100;
    KeyBuffer key;
    for (int i = 0; i < reads_; i++) {
      const int k = thread->rand.Uniform(range);
      key.Set(k);
      db_->Get(options, key.slice(), &value);
      thread->stats.FinishedSingleOp();
    }
  }

  void SeekRandom(ThreadState* thread) {
    ReadOptions options;
    int found = 0;
    KeyBuffer key;
    for (int i = 0; i < reads_; i++) {
      Iterator* iter = db_->NewIterator(options);
      const int k = thread->rand.Uniform(FLAGS_num);
      key.Set(k);
      iter->Seek(key.slice());
      if (iter->Valid() && iter->key() == key.slice()) found++;
      delete iter;
      thread->stats.FinishedSingleOp();
    }
    char msg[100];
    snprintf(msg, sizeof(msg), "(%d of %d found)", found, num_);
    thread->stats.AddMessage(msg);
  }

  void SeekOrdered(ThreadState* thread) {
    ReadOptions options;
    Iterator* iter = db_->NewIterator(options);
    int found = 0;
    int k = 0;
    KeyBuffer key;
    for (int i = 0; i < reads_; i++) {
      k = (k + (thread->rand.Uniform(100))) % FLAGS_num;
      key.Set(k);
      iter->Seek(key.slice());
      if (iter->Valid() && iter->key() == key.slice()) found++;
      thread->stats.FinishedSingleOp();
    }
    delete iter;
    char msg[100];
    std::snprintf(msg, sizeof(msg), "(%d of %d found)", found, num_);
    thread->stats.AddMessage(msg);
  }

  void DoDelete(ThreadState* thread, bool seq) {
    RandomGenerator gen;
    WriteBatch batch;
    Status s;
    KeyBuffer key;
    for (int i = 0; i < num_; i += entries_per_batch_) {
      batch.Clear();
      for (int j = 0; j < entries_per_batch_; j++) {
        const int k = seq ? i + j : (thread->rand.Uniform(FLAGS_num));
        key.Set(k);
        batch.Delete(key.slice());
        thread->stats.FinishedSingleOp();
      }
      s = db_->Write(write_options_, &batch);
      if (!s.ok()) {
        std::fprintf(stderr, "del error: %s\n", s.ToString().c_str());
        std::exit(1);
      }
    }
  }

  void DeleteSeq(ThreadState* thread) { DoDelete(thread, true); }

  void DeleteRandom(ThreadState* thread) { DoDelete(thread, false); }

  void ReadWhileWriting(ThreadState* thread) {
    if (thread->tid > 0) {
      ReadRandom(thread);
    } else {
      // Special thread that keeps writing until other threads are done.
      RandomGenerator gen;
//      KeyBuffer key;
      std::unique_ptr<const char[]> key_guard;

      Slice key = AllocateKey(&key_guard);
      while (true) {
        {
          MutexLock l(&thread->shared->mu);
          if (thread->shared->num_done + 1 >= thread->shared->num_initialized) {
            // Other threads have finished
            break;
          }
        }

        const int k = thread->rand.Uniform(FLAGS_num*FLAGS_threads);
//        key.Set(k);
        GenerateKeyFromInt(k, &key);
        Status s =
            db_->Put(write_options_, key, gen.Generate(value_size_));
        if (!s.ok()) {
          std::fprintf(stderr, "put error: %s\n", s.ToString().c_str());
          std::exit(1);
        }
      }

      // Do not count any of the preceding work/delay in stats.
      thread->stats.Start();
    }
  }

  void ReadWhileWriting_fixnum(ThreadState* thread) {
    static std::atomic<uint64_t> current_range = 0;
    if (thread->tid > 0) {
      ReadOptions options;
      //TODO(ruihong): specify the table_cache option.
      std::string value;
      int found = 0;
      //    KeyBuffer key;
      std::unique_ptr<const char[]> key_guard;
      Slice key = AllocateKey(&key_guard);
      while (thread->shared->num_done.load() == 0) {

        //      const int k = thread->rand.Uniform(FLAGS_num*FLAGS_threads);// make it uniform as write.
        const int k = thread->rand.Next()%(current_range.load(std::memory_order_relaxed) + PRINT_BATCH);
        //
        //            key.Set(k);
        GenerateKeyFromInt(k, &key);
        //      if (db_->Get(options, key.slice(), &value).ok()) {
        //        found++;
        //      }
        if (db_->Get(options, key, &value).ok()) {
          thread->stats.batch_found.fetch_add(1);
        }
        thread->stats.FinishedSingleOp();
      }
      char msg[100];
      std::snprintf(msg, sizeof(msg), "(%d of %d found)", found, num_);
      thread->stats.AddMessage(msg);
    } else {
      // Special thread that keeps writing until other threads are done.
      RandomGenerator gen;
      //      KeyBuffer key;
      std::unique_ptr<const char[]> key_guard;
      FILE * file = fopen("throughput_batch_print.txt", "a");

      Slice key = AllocateKey(&key_guard);
      for (int i = 0; i < num_ ; i++) {
//        {
//          MutexLock l(&thread->shared->mu);
//          if (thread->shared->num_done + 1 >= thread->shared->num_initialized) {
//            // Other threads have finished
//            break;
//          }
//        }

        const int k = thread->rand.Uniform(PRINT_BATCH) + current_range.load(std::memory_order_relaxed);
        //        key.Set(k);
        GenerateKeyFromInt(k, &key);
        Status s =
            db_->Put(write_options_, key, gen.Generate(value_size_));
        if (!s.ok()) {
          std::fprintf(stderr, "put error: %s\n", s.ToString().c_str());
          std::exit(1);
        }
        if (i%PRINT_BATCH == 0){
          MutexLock l(&thread->shared->mu_1);
          thread->shared->batch_ready= true;
          thread->shared->cv_1.Signal();
          current_range.fetch_add(PRINT_BATCH);
          printf("current finished put ops is %d\n", i);


        }
      }
      //TODO: pure deletion has bug because the pure deletion makes SSTable only contain keys
      // without any deltion. the index block will be extremely large.

      // Deletion state.
//      for (int i = 0; i < num_ ; i++) {
//        //        {
//        //          MutexLock l(&thread->shared->mu);
//        //          if (thread->shared->num_done + 1 >= thread->shared->num_initialized) {
//        //            // Other threads have finished
//        //            break;
//        //          }
//        //        }
//
//        const int k = thread->rand.Uniform(FLAGS_num);
//        //        key.Set(k);
//        GenerateKeyFromInt(k, &key);
//        Status s =
//            db_->Delete(write_options_, key);
//        if (!s.ok()) {
//          std::fprintf(stderr, "delete error: %s\n", s.ToString().c_str());
//          std::exit(1);
//        }
//        if (i%4000000 == 0){
//          MutexLock l(&thread->shared->mu_1);
//          thread->shared->batch_ready= true;
//          thread->shared->cv_1.Signal();
//          printf("current finished delete ops is %d\n", i);
//
//
//        }
//      }
      fclose(file);

      // Do not count any of the preceding work/delay in stats.
      thread->stats.Start();
    }
  }

  void Compact(ThreadState* thread) { db_->CompactRange(nullptr, nullptr); }

  void PrintStats(const char* key) {
    std::string stats;
    if (!db_->GetProperty(key, &stats)) {
      stats = "(failed)";
    }
    std::fprintf(stdout, "\n%s\n", stats.c_str());
  }

  static void WriteToFile(void* arg, const char* buf, int n) {
    reinterpret_cast<WritableFile*>(arg)->Append(Slice(buf, n));
  }

  void HeapProfile() {
    char fname[100];
    std::snprintf(fname, sizeof(fname), "%s/heap-%04d", FLAGS_db,
                  ++heap_counter_);
    WritableFile* file;
    Status s = g_env->NewWritableFile(fname, &file);
    if (!s.ok()) {
      std::fprintf(stderr, "%s\n", s.ToString().c_str());
      return;
    }
    bool ok = port::GetHeapProfile(WriteToFile, file);
    delete file;
    if (!ok) {
      std::fprintf(stderr, "heap profiling not supported\n");
      g_env->RemoveFile(fname);
    }
  }
};

}  // namespace TimberSaw

int main(int argc, char** argv) {

  for (int i = 1; i < argc; i++) {
    double d;
    int n;
    long long ll;
    char junk;
    if (TimberSaw::Slice(argv[i]).starts_with("--benchmarks=")) {
      FLAGS_benchmarks = argv[i] + strlen("--benchmarks=");
    } else if (sscanf(argv[i], "--compression_ratio=%lf%c", &d, &junk) == 1) {
      FLAGS_compression_ratio = d;
    } else if (sscanf(argv[i], "--compute_node_id=%d%c", &n, &junk) == 1) {
      //Set Node id to RDMA manager's static value directly.
      TimberSaw::RDMA_Manager::node_id = 2*n+1;
    } else if (sscanf(argv[i], "--histogram=%d%c", &n, &junk) == 1 &&
               (n == 0 || n == 1)) {
      FLAGS_histogram = n;
    } else if (sscanf(argv[i], "--batchprint=%d%c", &n, &junk) == 1 &&
               (n == 0 || n == 1)) {
      FLAGS_batchprint = n;
    } else if (sscanf(argv[i], "--comparisons=%d%c", &n, &junk) == 1 &&
               (n == 0 || n == 1)) {
      FLAGS_comparisons = n;
    } else if (sscanf(argv[i], "--use_existing_db=%d%c", &n, &junk) == 1 &&
               (n == 0 || n == 1)) {
      FLAGS_use_existing_db = n;
    } else if (sscanf(argv[i], "--fixed_compute_shards_num=%d%c", &n, &junk) == 1) {
      // if it is zero allocate shard number according to the memory node number
      // if larger than 0 this number should larger than meory node number
      FLAGS_fixed_compute_shards_num = n;
    } else if (sscanf(argv[i], "--reuse_logs=%d%c", &n, &junk) == 1 &&
               (n == 0 || n == 1)) {
      FLAGS_reuse_logs = n;
    } else if (sscanf(argv[i], "--num=%d%c", &n, &junk) == 1) {
      FLAGS_num = n;
    } else if (sscanf(argv[i], "--reads=%d%c", &n, &junk) == 1) {
      FLAGS_reads = n;
    } else if (sscanf(argv[i], "--loads=%d%c", &n, &junk) == 1) {
      FLAGS_loads = n;
    } else if (sscanf(argv[i], "--load_vs_num=%d%c", &n, &junk) == 1) {
      FLAGS_load_vs_num = n;
    } else if (sscanf(argv[i], "--threads=%d%c", &n, &junk) == 1) {
      FLAGS_threads = n;
    } else if (sscanf(argv[i], "--value_size=%d%c", &n, &junk) == 1) {
      FLAGS_value_size = n;
    } else if (sscanf(argv[i], "--key_size=%d%c", &n, &junk) == 1) {
      FLAGS_key_size = n;
    } else if (sscanf(argv[i], "--write_buffer_size=%d%c", &n, &junk) == 1) {
      FLAGS_write_buffer_size = n;
    } else if (sscanf(argv[i], "--max_file_size=%d%c", &n, &junk) == 1) {
      FLAGS_max_file_size = n;
    } else if (sscanf(argv[i], "--block_size=%d%c", &n, &junk) == 1) {
      FLAGS_block_size = n;
    } else if (sscanf(argv[i], "--key_prefix=%d%c", &n, &junk) == 1) {
      FLAGS_key_prefix = n;
    } else if (sscanf(argv[i], "--cache_size=%lld%c", &ll, &junk) == 1) {
      FLAGS_cache_size = static_cast<int64_t>(ll);
    } else if (sscanf(argv[i], "--bloom_bits=%d%c", &n, &junk) == 1) {
      FLAGS_bloom_bits = n;
    } else if (sscanf(argv[i], "--open_files=%d%c", &n, &junk) == 1) {
      FLAGS_open_files = n;
    } else if (sscanf(argv[i], "--numa_awared=%d%c", &n, &junk) == 1) {
      FLAGS_enable_numa = n;
    } else if (sscanf(argv[i], "--block_restart_interval=%d%c", &n, &junk) == 1) {
      FLAGS_block_restart_interval = n;
    } else if (sscanf(argv[i], "--readwritepercent=%d%c", &n, &junk) == 1) {
      FLAGS_readwritepercent = n;
    } else if (sscanf(argv[i], "--duration=%d%c", &n, &junk) == 1) {
      FLAGS_duration = n;
    } else if (sscanf(argv[i], "--keyrange_dist_a=%lf%c", &d, &junk) ==
               1) {
      FLAGS_keyrange_dist_a = d;
    } else if (sscanf(argv[i], "--keyrange_dist_b=%lf%c", &d, &junk) ==
               1) {
      FLAGS_keyrange_dist_b = d;
    } else if (sscanf(argv[i], "--keyrange_dist_c=%lf%c", &d, &junk) ==
               1) {
      FLAGS_keyrange_dist_c = d;
    } else if (sscanf(argv[i], "--keyrange_dist_d=%lf%c", &d, &junk) ==
               1) {
      FLAGS_keyrange_dist_d = d;
    } else if (sscanf(argv[i], "--keyrange_num=%lld%c", &ll, &junk) == 1) {
      FLAGS_keyrange_num = static_cast<int64_t>(ll);
    } else if (sscanf(argv[i], "--key_dist_a=%lf%c", &d, &junk) == 1) {
      FLAGS_key_dist_a = d;
    } else if (sscanf(argv[i], "--key_dist_b=%lf%c", &d, &junk) == 1) {
      FLAGS_key_dist_b = d;
    } else if (sscanf(argv[i], "--value_theta=%lf%c", &d, &junk) == 1) {
      FLAGS_value_theta = d;
    } else if (sscanf(argv[i], "--value_k=%lf%c", &d, &junk) == 1) {
      FLAGS_value_k = d;
    } else if (sscanf(argv[i], "--value_sigma=%lf%c", &d, &junk) == 1) {
      FLAGS_value_sigma = d;
    } else if (sscanf(argv[i], "--iter_theta=%lf%c", &d, &junk) == 1) {
      FLAGS_iter_theta = d;
    } else if (sscanf(argv[i], "--iter_k=%lf%c", &d, &junk) == 1) {
      FLAGS_iter_k = d;
    } else if (sscanf(argv[i], "--iter_sigma=%lf%c", &d, &junk) == 1) {
      FLAGS_iter_sigma = d;
    } else if (sscanf(argv[i], "--mix_get_ratio=%lf%c", &d, &junk) == 1) {
      FLAGS_mix_get_ratio = d;
    } else if (sscanf(argv[i], "--mix_put_ratio=%lf%c", &d, &junk) == 1) {
      FLAGS_mix_put_ratio = d;
    } else if (sscanf(argv[i], "--mix_seek_ratio=%lf%c", &d, &junk) == 1) {
      FLAGS_mix_seek_ratio = d;
    } else if (sscanf(argv[i], "--mix_max_scan_len=%lld%c", &ll, &junk) ==
               1) {
      FLAGS_mix_max_scan_len = static_cast<int64_t>(ll);
    } else if (sscanf(argv[i], "--mix_max_value_size=%lld%c", &ll, &junk) ==
               1) {
      FLAGS_mix_max_value_size = static_cast<int64_t>(ll);
    } else if (sscanf(argv[i], "--sine_mix_rate=%d%c", &n, &junk) == 1 &&
               (n == 0 || n == 1)) {
      FLAGS_sine_mix_rate = n;
    } else if (sscanf(argv[i],
                      "--sine_mix_rate_interval_milliseconds=%lld%c", &ll,
                      &junk) == 1) {
      FLAGS_sine_mix_rate_interval_milliseconds = static_cast<int64_t>(ll);
    } else if (sscanf(argv[i], "--sine_mix_rate_noise=%lf%c", &d, &junk) ==
               1) {
      FLAGS_sine_mix_rate_noise = d;
    } else if (sscanf(argv[i], "--sine_a=%lf%c", &d, &junk) == 1) {
      FLAGS_sine_a = d;
    } else if (sscanf(argv[i], "--sine_b=%lf%c", &d, &junk) == 1) {
      FLAGS_sine_b = d;
    } else if (sscanf(argv[i], "--sine_c=%lf%c", &d, &junk) == 1) {
      FLAGS_sine_c = d;
    } else if (sscanf(argv[i], "--sine_d=%lf%c", &d, &junk) == 1) {
      FLAGS_sine_d = d;
    } else if (strncmp(argv[i], "--db=", 5) == 0) {
      FLAGS_db = argv[i] + 5;
    } else {
      std::fprintf(stderr, "Invalid flag '%s'\n", argv[i]);
      std::exit(1);
    }
  }
  if (!ValidateMixGraphFlags()) {
    return 1;
  }
  FLAGS_write_buffer_size = TimberSaw::Options().write_buffer_size;
  FLAGS_max_file_size = TimberSaw::Options().max_file_size;
  FLAGS_block_size = TimberSaw::Options().block_size;
#if TABLE_STRATEGY==2
//  FLAGS_open_files = TimberSaw::Options().max_open_files;
#else
  FLAGS_open_files = TimberSaw::Options().max_open_files;
#endif
  std::string default_db_path;
  TimberSaw::g_env = TimberSaw::Env::Default();

  // Choose a location for the test database if none given with --db=<path>
  if (FLAGS_db == nullptr) {
    TimberSaw::g_env->GetTestDirectory(&default_db_path);
    default_db_path += "/dbbench";
    FLAGS_db = default_db_path.c_str();
  }

  TimberSaw::Benchmark benchmark;
  TimberSaw::FlexCompStats::Get().PrintSnapshot(TimberSaw::RDMA_Manager::node_id);
  benchmark.Run();
  TimberSaw::FlexCompStats::Get().PrintSnapshot(TimberSaw::RDMA_Manager::node_id);
  fflush(stdout);
  // _Exit(0);
  return 0;
}
