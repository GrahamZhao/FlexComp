#ifndef TIMBERSAW_UTIL_SCAN_RDMA_STATS_H_
#define TIMBERSAW_UTIL_SCAN_RDMA_STATS_H_

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <mutex>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

namespace TimberSaw {

enum class ScanRdmaPhase { Other = 0, Seek = 1, Next = 2, TableOpen = 3, Value = 4 };


// Only a foreground SCAN installs a Context. Background threads and LOAD/GET
// warmup have no context, so their reads are excluded without resetting counters.
// Inline-function statics are shared across translation units in one executable.
class ScanRdmaStats {
 public:
  struct PhaseCounters {
    uint64_t ops = 0, bytes = 0, completed_ops = 0, completed_bytes = 0;
    void Add(const PhaseCounters& other) {
      ops += other.ops; bytes += other.bytes;
      completed_ops += other.completed_ops; completed_bytes += other.completed_bytes;
    }
  };
  struct LayoutCounters {
    uint64_t l0_files = 0, logical_runs = 0;
    uint64_t root_child_count = 0, sst_child_count = 0;
    uint64_t effective_child_count = 0, effective_sst_child_count = 0;
    uint64_t layout_samples = 0, seek_child_samples = 0;
    void Add(const LayoutCounters& other) {
      l0_files += other.l0_files; logical_runs += other.logical_runs;
      root_child_count += other.root_child_count; sst_child_count += other.sst_child_count;
      effective_child_count += other.effective_child_count;
      effective_sst_child_count += other.effective_sst_child_count;
      layout_samples += other.layout_samples; seek_child_samples += other.seek_child_samples;
    }
  };
  struct ChildProbe {
    const void* pointer;
    bool (*valid)(const void*);
  };
  struct Context {
    uint64_t ops = 0, bytes = 0, min_bytes = 0, max_bytes = 0;
    uint64_t completed_ops = 0, completed_bytes = 0, unpolled_ops = 0, errors = 0;
    PhaseCounters phases[5];
    LayoutCounters layout;
    ScanRdmaPhase phase = ScanRdmaPhase::Other;
    std::vector<ChildProbe> root_children;
    size_t sst_begin = 0;
    bool root_registered = false;
  };
  struct Writer {
    uint64_t worker = 0, started = 0, scans = 0, rows_written = 0;
    uint64_t ops = 0, bytes = 0, completed_ops = 0, completed_bytes = 0;
    uint64_t unpolled_ops = 0, read_errors = 0, failed_scans = 0, zero_read_scans = 0;
    PhaseCounters phases[5];
    LayoutCounters layout_sums;
    FILE* file = nullptr;
  };

  static bool Initialize(uint64_t node) {
    State& state = Get();
    std::lock_guard<std::mutex> lock(state.mutex);
    if (state.initialized) return state.directory_ok;
    state.node = node;
    const char* configured = std::getenv("FLEXCOMP_SCAN_STATS_DIR");
    state.directory = configured && *configured ? configured :
        "scan-rdma-" + std::to_string(static_cast<unsigned long long>(getpid()));
    if (::mkdir(state.directory.c_str(), 0755) != 0 && errno != EEXIST) {
      LogError();
    } else {
      struct stat st;
      state.directory_ok = ::lstat(state.directory.c_str(), &st) == 0 && S_ISDIR(st.st_mode);
      if (!state.directory_ok) LogError();
    }
    state.initialized = true;
    return state.directory_ok;
  }

  // Called even for a worker assigned zero operations, to leave a header file.
  static void BeginThread(uint64_t worker) {
    if (ThreadWriter() && ThreadWriter()->worker == worker) return;
    State& state = Get();
    Writer* writer = new Writer;
    writer->worker = worker;
    {
      std::lock_guard<std::mutex> lock(state.mutex);
      state.writers.push_back(writer);
      if (state.directory_ok) {
        const std::string path = state.directory + "/scan-thread-" + std::to_string(worker) + ".csv";
        const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
        if (fd >= 0) {
          writer->file = ::fdopen(fd, "w");
          if (!writer->file) ::close(fd);
        }
      }
      if (!writer->file) LogError();
      else {
        ::setvbuf(writer->file, nullptr, _IOFBF, 64 * 1024);
        if (std::fputs(CsvHeader().c_str(), writer->file) == EOF) LogError();
      }
    }
    ThreadWriter() = writer;
  }

  static void RecordPostedRead(uint64_t bytes, bool unpolled) {
    Context* context = Active();
    if (!context) return;
    ++context->ops;
    context->bytes += bytes;
    PhaseCounters& phase = context->phases[static_cast<size_t>(context->phase)];
    ++phase.ops; phase.bytes += bytes;
    if (context->ops == 1 || bytes < context->min_bytes) context->min_bytes = bytes;
    if (bytes > context->max_bytes) context->max_bytes = bytes;
    if (unpolled) ++context->unpolled_ops;
  }
  static void RecordCompletedRead(uint64_t bytes) {
    if (Context* context = Active()) {
      ++context->completed_ops;
      context->completed_bytes += bytes;
      PhaseCounters& phase = context->phases[static_cast<size_t>(context->phase)];
      ++phase.completed_ops; phase.completed_bytes += bytes;
    }
  }
  static void RecordReadError() { if (Context* context = Active()) ++context->errors; }

  static bool HasActiveScan() { return Active() != nullptr; }

  // The caller defines logical_runs according to its Version layout. Multiple
  // calls in one scan accumulate; layout_samples exposes that multiplicity.
  static void RecordLayout(uint64_t l0_files, uint64_t logical_runs) {
    if (Context* context = Active()) {
      context->layout.l0_files += l0_files;
      context->layout.logical_runs += logical_runs;
      ++context->layout.layout_samples;
    }
  }

  // These children are owned by the root iterator, never by the statistics.
  // Register before returning NewInternalIterator; sample after user Seek and
  // before iterator destruction. Re-registration before sampling replaces the
  // previous root; after sampling it is ignored so each scan has one sample.
  template <typename Iter>
  static void RegisterRootChildren(Iter* const* children, size_t n, size_t sst_begin) {
    Context* context = Active();
    if (!context || context->layout.seek_child_samples != 0) return;
    context->root_children.clear();
    context->root_children.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      ChildProbe probe = {
          children[i],
          [](const void* value) -> bool { return static_cast<const Iter*>(value)->Valid(); }};
      context->root_children.push_back(probe);
    }
    context->sst_begin = sst_begin < n ? sst_begin : n;
    context->layout.root_child_count = n;
    context->layout.sst_child_count = n - context->sst_begin;
    context->root_registered = true;
  }

  static void CaptureSeekChildren() {
    Context* context = Active();
    if (!context || !context->root_registered || context->layout.seek_child_samples != 0) return;
    for (size_t i = 0; i < context->root_children.size(); ++i) {
      const ChildProbe& child = context->root_children[i];
      if (child.pointer && child.valid(child.pointer)) {
        ++context->layout.effective_child_count;
        if (i >= context->sst_begin) ++context->layout.effective_sst_child_count;
      }
    }
    ++context->layout.seek_child_samples;
    // Valid probes must never be used after the root iterator is destroyed.
    context->root_children.clear();
  }

  static void FlushThread() {
    Writer* writer = ThreadWriter();
    if (writer && writer->file && std::fflush(writer->file) != 0) LogError();
  }

  // Call after every RUN future has joined. No writer counters are read while
  // their owner threads are active. Files stay open until process teardown.
  static void PrintSummary() {
    State& state = Get();
    std::lock_guard<std::mutex> lock(state.mutex);
    Writer totals;
    for (Writer* writer : state.writers) {
      if (writer->file && std::fflush(writer->file) != 0) LogError();
      totals.started += writer->started; totals.scans += writer->scans;
      totals.rows_written += writer->rows_written;
      totals.ops += writer->ops; totals.bytes += writer->bytes;
      totals.completed_ops += writer->completed_ops; totals.completed_bytes += writer->completed_bytes;
      totals.unpolled_ops += writer->unpolled_ops; totals.read_errors += writer->read_errors;
      totals.failed_scans += writer->failed_scans; totals.zero_read_scans += writer->zero_read_scans;
      for (size_t i = 0; i < 5; ++i) totals.phases[i].Add(writer->phases[i]);
      totals.layout_sums.Add(writer->layout_sums);
    }
    std::string summary = "{\"schema_version\":3";
    JsonField(summary, "node_id", state.node);
    JsonField(summary, "workers", state.writers.size());
    JsonField(summary, "scans_started", totals.started);
    JsonField(summary, "scans_completed", totals.scans);
    JsonField(summary, "rows_written", totals.rows_written);
    JsonField(summary, "rdma_read_ops", totals.ops);
    JsonField(summary, "rdma_read_bytes", totals.bytes);
    JsonField(summary, "rdma_read_completed_ops", totals.completed_ops);
    JsonField(summary, "rdma_read_completed_bytes", totals.completed_bytes);
    JsonField(summary, "rdma_read_unpolled_ops", totals.unpolled_ops);
    JsonField(summary, "rdma_read_errors", totals.read_errors);
    JsonField(summary, "failed_scans", totals.failed_scans);
    JsonField(summary, "zero_read_scans", totals.zero_read_scans);
    JsonField(summary, "log_errors", state.log_errors.load());
    for (ScanRdmaPhase phase : OutputPhases()) {
      const PhaseCounters& counters = totals.phases[static_cast<size_t>(phase)];
      const std::string prefix = std::string(PhaseName(phase)) + "_rdma_read_";
      JsonField(summary, prefix + "ops", counters.ops);
      JsonField(summary, prefix + "bytes", counters.bytes);
      JsonField(summary, prefix + "completed_ops", counters.completed_ops);
      JsonField(summary, prefix + "completed_bytes", counters.completed_bytes);
    }
    const LayoutCounters& layout = totals.layout_sums;
    JsonField(summary, "sum_l0_files", layout.l0_files);
    JsonField(summary, "sum_logical_runs", layout.logical_runs);
    JsonField(summary, "sum_root_child_count", layout.root_child_count);
    JsonField(summary, "sum_sst_child_count", layout.sst_child_count);
    JsonField(summary, "sum_effective_child_count", layout.effective_child_count);
    JsonField(summary, "sum_effective_sst_child_count", layout.effective_sst_child_count);
    JsonField(summary, "layout_samples", layout.layout_samples);
    JsonField(summary, "seek_child_samples", layout.seek_child_samples);
    summary += "}";
    const std::string path = state.directory + "/run-summary.json";
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0) LogError();
    else {
      std::string record = std::string(summary) + "\n";
      size_t offset = 0;
      while (offset < record.size()) {
        const ssize_t count = ::write(fd, record.data() + offset, record.size() - offset);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) { LogError(); break; }
        offset += static_cast<size_t>(count);
      }
      ::close(fd);
    }
    std::fprintf(stdout, "[FlexCompScanRdma] %s\n", summary.c_str());
    std::fflush(stdout);
  }

 private:
  static const std::vector<ScanRdmaPhase>& OutputPhases() {
    static const std::vector<ScanRdmaPhase> phases = {
        ScanRdmaPhase::Seek, ScanRdmaPhase::Next, ScanRdmaPhase::Value, ScanRdmaPhase::TableOpen, ScanRdmaPhase::Other};
    return phases;
  }
  static const char* PhaseName(ScanRdmaPhase phase) {
    switch (phase) {
      case ScanRdmaPhase::Seek: return "seek";
      case ScanRdmaPhase::Next: return "next";
      case ScanRdmaPhase::Value: return "value";
      case ScanRdmaPhase::TableOpen: return "table_open";
      default: return "other";
    }
  }
  static const std::string& CsvHeader() {
    static const std::string header = [] {
      std::string value = "node_id,worker_id,scan_id,requested_entries,returned_entries,scan_ok,rdma_read_ops,rdma_read_bytes,rdma_read_min_bytes,rdma_read_max_bytes,rdma_read_completed_ops,rdma_read_completed_bytes,rdma_read_unpolled_ops,rdma_read_errors";
      for (ScanRdmaPhase phase : OutputPhases()) {
        const std::string prefix = std::string(",") + PhaseName(phase) + "_rdma_read_";
        value += prefix + "ops" + prefix + "bytes" + prefix + "completed_ops" + prefix + "completed_bytes";
      }
      value += ",l0_files,logical_runs,root_child_count,sst_child_count,effective_child_count,effective_sst_child_count,layout_samples,seek_child_samples\n";
      return value;
    }();
    return header;
  }
  static void JsonField(std::string& object, const std::string& key, uint64_t value) {
    object += ",\"" + key + "\":" + std::to_string(value);
  }
  struct State {
    std::mutex mutex;
    std::vector<Writer*> writers;
    std::string directory;
    std::atomic<uint64_t> log_errors{0};
    std::atomic<bool> warned{false};
    uint64_t node = 0;
    bool initialized = false, directory_ok = false;
  };
  static State& Get() { static State* state = new State; return *state; }
  static Writer*& ThreadWriter() { static thread_local Writer* writer = nullptr; return writer; }
  static Context*& Active() { static thread_local Context* context = nullptr; return context; }
  static unsigned long long U(uint64_t value) { return static_cast<unsigned long long>(value); }
  static void LogError() {
    State& state = Get();
    ++state.log_errors;
    if (!state.warned.exchange(true))
      std::fprintf(stderr, "[ScanRdmaStats] Cannot write complete scan metrics; inspect scan-rdma files and summary.\n");
  }
  friend class ScanRdmaScope;
  friend class ScanRdmaPhaseScope;
};

// Table-open attribution has priority over any nested Seek/Next/Value scope. On
// exit restore the surrounding phase. A scope outside a scan is inert.
class ScanRdmaPhaseScope {
 public:
  explicit ScanRdmaPhaseScope(ScanRdmaPhase phase)
      : context_(ScanRdmaStats::Active()) {
    if (context_) {
      previous_ = context_->phase;
      if (previous_ != ScanRdmaPhase::TableOpen) context_->phase = phase;
    }
  }
  ~ScanRdmaPhaseScope() {
    if (context_ && ScanRdmaStats::Active() == context_) context_->phase = previous_;
  }
  ScanRdmaPhaseScope(const ScanRdmaPhaseScope&) = delete;
  ScanRdmaPhaseScope& operator=(const ScanRdmaPhaseScope&) = delete;
 private:
  ScanRdmaStats::Context* context_;
  ScanRdmaPhase previous_ = ScanRdmaPhase::Other;
};

class ScanRdmaScope {
 public:
  ScanRdmaScope(uint64_t worker, uint64_t requested) : requested_(requested) {
    ScanRdmaStats::BeginThread(worker);
    writer_ = ScanRdmaStats::ThreadWriter();
    id_ = ++writer_->started;
    previous_ = ScanRdmaStats::Active();
    ScanRdmaStats::Active() = &context_;
  }
  ~ScanRdmaScope() { if (!finished_) Finish(0, false); }
  ScanRdmaScope(const ScanRdmaScope&) = delete;
  ScanRdmaScope& operator=(const ScanRdmaScope&) = delete;

  void Finish(uint64_t returned, bool ok) {
    if (finished_) return;
    finished_ = true;
    ScanRdmaStats::Active() = previous_;
    ok = ok && context_.errors == 0;
    ++writer_->scans;
    writer_->ops += context_.ops; writer_->bytes += context_.bytes;
    writer_->completed_ops += context_.completed_ops; writer_->completed_bytes += context_.completed_bytes;
    writer_->unpolled_ops += context_.unpolled_ops; writer_->read_errors += context_.errors;
    for (size_t i = 0; i < 5; ++i) writer_->phases[i].Add(context_.phases[i]);
    writer_->layout_sums.Add(context_.layout);
    if (!ok) ++writer_->failed_scans;
    if (context_.ops == 0) ++writer_->zero_read_scans;
    if (writer_->file) {
      // 42 unsigned numeric columns fit comfortably even at UINT64_MAX.
      char row[2048];
      size_t used = 0;
      bool row_ok = true;
      auto append = [&](int written) {
        if (written < 0 || static_cast<size_t>(written) >= sizeof(row) - used) row_ok = false;
        else used += static_cast<size_t>(written);
      };
      append(std::snprintf(row, sizeof(row),
          "%llu,%llu,%llu,%llu,%llu,%u,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu",
          U(ScanRdmaStats::Get().node), U(writer_->worker), U(id_), U(requested_), U(returned),
          static_cast<unsigned>(ok), U(context_.ops), U(context_.bytes), U(context_.min_bytes), U(context_.max_bytes),
          U(context_.completed_ops), U(context_.completed_bytes), U(context_.unpolled_ops), U(context_.errors)));
      for (ScanRdmaPhase phase : ScanRdmaStats::OutputPhases()) {
        if (!row_ok) break;
        const ScanRdmaStats::PhaseCounters& counters = context_.phases[static_cast<size_t>(phase)];
        append(std::snprintf(row + used, sizeof(row) - used, ",%llu,%llu,%llu,%llu",
            U(counters.ops), U(counters.bytes), U(counters.completed_ops), U(counters.completed_bytes)));
      }
      const ScanRdmaStats::LayoutCounters& layout = context_.layout;
      if (row_ok) append(std::snprintf(row + used, sizeof(row) - used,
          ",%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
          U(layout.l0_files), U(layout.logical_runs), U(layout.root_child_count), U(layout.sst_child_count),
          U(layout.effective_child_count), U(layout.effective_sst_child_count),
          U(layout.layout_samples), U(layout.seek_child_samples)));
      if (!row_ok || std::fwrite(row, 1, used, writer_->file) != used) ScanRdmaStats::LogError();
      else ++writer_->rows_written;
      // Bound buffered loss on an abnormal process exit without flushing per scan.
      if (writer_->scans % 256 == 0 && std::fflush(writer_->file) != 0) ScanRdmaStats::LogError();
    }
  }

 private:
  static unsigned long long U(uint64_t value) { return static_cast<unsigned long long>(value); }
  ScanRdmaStats::Context context_;
  ScanRdmaStats::Context* previous_ = nullptr;
  ScanRdmaStats::Writer* writer_ = nullptr;
  uint64_t requested_ = 0, id_ = 0;
  bool finished_ = false;
};

}  // namespace TimberSaw
#endif
