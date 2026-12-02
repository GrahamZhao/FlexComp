#ifndef TIMBERSAW_UTIL_FLEXCOMP_STATS_H_
#define TIMBERSAW_UTIL_FLEXCOMP_STATS_H_

// Process-wide counters shared by every DB shard and every translation unit.
// No counters are reset at benchmark phase boundaries. A snapshot may include
// outstanding background work; started/completed/failed expose that explicitly.
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <fcntl.h>
#include <initializer_list>
#include <mutex>
#include <sstream>
#include <string>
#include <unistd.h>
#include <utility>

namespace TimberSaw {

class FlexCompStats {
 public:
  // Off by default: consolidation/jump diagnostics are opt-in.
  static bool LoggingEnabled() {
    static const bool enabled = [] {
      const char* value = std::getenv("FLEXCOMP_LOG_CONSOLIDATION");
      return value != nullptr && std::string(value) == "1";
    }();
    return enabled;
  }

  using Fields = std::initializer_list<std::pair<const char*, uint64_t>>;
  enum class Operation { MetadataMerge, Consolidation };

  // Deliberately process-lifetime: background threads must not access a mutex
  // or log descriptor destroyed during static teardown.
  static FlexCompStats& Get() {
    static FlexCompStats* stats = new FlexCompStats;
    return *stats;
  }

  uint64_t Start(Operation kind, uint64_t node, uint64_t source_table,
                 uint64_t level) {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool merge = kind == Operation::MetadataMerge;
    const uint64_t id = merge ? ++totals_.metadata_merges_started
                              : ++totals_.consolidations_started;
    EmitLocked(merge ? "metadata_merge_started" : "consolidation_started", node,
               {{"operation_id", id}, {"source_table", source_table}, {"level", level}});
    return id;
  }

  void Finish(Operation kind, uint64_t node, uint64_t id, bool success) {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool merge = kind == Operation::MetadataMerge;
    if (merge) {
      if (success) ++totals_.metadata_merges_completed;
      else ++totals_.metadata_merges_failed;
    } else {
      if (success) ++totals_.consolidations_completed;
      else ++totals_.consolidations_failed;
    }
    EmitLocked(merge ? (success ? "metadata_merge_completed" : "metadata_merge_failed")
                     : (success ? "consolidation_completed" : "consolidation_failed"),
               node, {{"operation_id", id}});
  }

  // One actual scheduling decision, even if a group contains multiple tables.
  void Trigger(uint64_t node, uint64_t level, uint64_t table_count, bool group) {
    std::lock_guard<std::mutex> lock(mutex_);
    ++totals_.consolidation_triggers;
    totals_.consolidation_triggered_tables += table_count;
    EmitLocked("consolidation_trigger", node,
               {{"level", level}, {"table_count", table_count}, {"group", group ? 1u : 0u}});
  }

  // Called once per emitted SplitTaskHeader, before sending its RPC. A KV here
  // is one retained internal-key/index entry, not necessarily a unique user key.
  void SglPrepared(uint64_t node, uint64_t mn, uint64_t operation_id,
                   uint64_t source_table, uint64_t output_table,
                   uint64_t kv, uint64_t regions, uint64_t bytes) {
    std::lock_guard<std::mutex> lock(mutex_);
    ++totals_.sgl_tables_prepared;
    totals_.kv_entries_prepared += kv;
    totals_.sgl_entries_prepared += regions;
    EmitLocked("sgl_preprocess", node,
               {{"memory_node_id", mn}, {"consolidation_id", operation_id},
                {"source_table", source_table}, {"output_table", output_table},
                {"kv_entries", kv}, {"sgl_entries", regions},
                {"saved_memcpy_calls", kv >= regions ? kv - regions : 0},
                {"data_bytes", bytes}});
  }

  // Physical copy acknowledged by MN; independent of later VersionEdit commit.
  void SglAcknowledged(uint64_t node, uint64_t operation_id,
                       uint64_t output_table, uint64_t kv,
                       uint64_t regions, uint64_t bytes) {
    std::lock_guard<std::mutex> lock(mutex_);
    ++totals_.sgl_tables_acknowledged;
    totals_.kv_entries_acknowledged += kv;
    totals_.sgl_entries_acknowledged += regions;
    EmitLocked("sgl_acknowledged", node,
               {{"consolidation_id", operation_id}, {"output_table", output_table},
                {"kv_entries", kv}, {"sgl_entries", regions}, {"data_bytes", bytes}});
  }

  // Counts only completed payload-data memcpy calls, excluding index/filter
  // copies and RPC serialization. Local counters are accumulated in the loop.
  void MnSglCopied(uint64_t node, uint64_t cn, uint64_t output_table,
                   uint64_t regions, uint64_t calls, uint64_t bytes) {
    std::lock_guard<std::mutex> lock(mutex_);
    ++totals_.mn_sgl_tables;
    totals_.mn_data_memcpy_calls += calls;
    totals_.mn_data_bytes += bytes;
    EmitLocked("mn_sgl_copied", node,
               {{"compute_node_id", cn}, {"output_table", output_table},
                {"sgl_entries", regions}, {"data_memcpy_calls", calls},
                {"data_bytes", bytes}});
  }

  // Periodic observability event; payload is a pre-built JSON object string.
  // File-only: never falls back to stderr, so 1 Hz sampling stays quiet.
  void RecordPayload(uint64_t node, const char* event, const std::string& payload) {
    if (!LoggingEnabled()) return;
    std::lock_guard<std::mutex> lock(mutex_);
    EmitLocked(event, node, {}, &payload);
  }

  std::string Snapshot(uint64_t node) {
    std::lock_guard<std::mutex> lock(mutex_);
    return JsonLocked("snapshot", node, {});
  }

  void PrintSnapshot(uint64_t node) {
    if (!LoggingEnabled()) return;
    std::string line;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      line = EmitLocked("snapshot", node, {});
    }
    std::fprintf(stdout, "[FlexCompStats] %s\n", line.c_str());
    std::fflush(stdout);
  }

 private:
  struct Totals {
    uint64_t metadata_merges_started = 0;
    uint64_t metadata_merges_completed = 0;
    uint64_t metadata_merges_failed = 0;
    uint64_t consolidation_triggers = 0;
    uint64_t consolidation_triggered_tables = 0;
    uint64_t consolidations_started = 0;
    uint64_t consolidations_completed = 0;
    uint64_t consolidations_failed = 0;
    uint64_t sgl_tables_prepared = 0;
    uint64_t kv_entries_prepared = 0;
    uint64_t sgl_entries_prepared = 0;
    uint64_t sgl_tables_acknowledged = 0;
    uint64_t kv_entries_acknowledged = 0;
    uint64_t sgl_entries_acknowledged = 0;
    uint64_t mn_sgl_tables = 0;
    uint64_t mn_data_memcpy_calls = 0;
    uint64_t mn_data_bytes = 0;
    uint64_t stats_log_errors = 0;
  } totals_;
  std::mutex mutex_;
  uint64_t event_sequence_ = 0;
  int log_fd_ = -1;
  bool log_initialized_ = false;
  bool warned_ = false;

  FlexCompStats() = default;

  std::string JsonLocked(const char* event, uint64_t node, Fields fields,
                         const std::string* payload = nullptr) const {
    std::ostringstream out;
    out << "{\"schema_version\":1,\"event\":\"" << event
        << "\",\"scope\":\"process_cumulative_snapshot\",\"node_id\":" << node
        << ",\"pid\":" << static_cast<uint64_t>(getpid())
        << ",\"event_sequence\":" << event_sequence_;
    struct timespec wall_ts;
    clock_gettime(CLOCK_REALTIME, &wall_ts);
    out << ",\"unix_ms\":"
        << (static_cast<uint64_t>(wall_ts.tv_sec) * 1000ull + wall_ts.tv_nsec / 1000000);
    for (const auto& field : fields) out << ",\"" << field.first << "\":" << field.second;
    if (payload != nullptr) out << ",\"payload\":" << *payload;
    out << ",\"totals\":{";
    bool first = true;
    auto add = [&](const char* name, uint64_t value) {
      if (!first) out << ',';
      first = false;
      out << '\"' << name << "\":" << value;
    };
#define FLEXCOMP_STAT_FIELD(name) add(#name, totals_.name)
    FLEXCOMP_STAT_FIELD(metadata_merges_started);
    FLEXCOMP_STAT_FIELD(metadata_merges_completed);
    FLEXCOMP_STAT_FIELD(metadata_merges_failed);
    FLEXCOMP_STAT_FIELD(consolidation_triggers);
    FLEXCOMP_STAT_FIELD(consolidation_triggered_tables);
    FLEXCOMP_STAT_FIELD(consolidations_started);
    FLEXCOMP_STAT_FIELD(consolidations_completed);
    FLEXCOMP_STAT_FIELD(consolidations_failed);
    FLEXCOMP_STAT_FIELD(sgl_tables_prepared);
    FLEXCOMP_STAT_FIELD(kv_entries_prepared);
    FLEXCOMP_STAT_FIELD(sgl_entries_prepared);
    FLEXCOMP_STAT_FIELD(sgl_tables_acknowledged);
    FLEXCOMP_STAT_FIELD(kv_entries_acknowledged);
    FLEXCOMP_STAT_FIELD(sgl_entries_acknowledged);
    FLEXCOMP_STAT_FIELD(mn_sgl_tables);
    FLEXCOMP_STAT_FIELD(mn_data_memcpy_calls);
    FLEXCOMP_STAT_FIELD(mn_data_bytes);
    FLEXCOMP_STAT_FIELD(stats_log_errors);
#undef FLEXCOMP_STAT_FIELD
    add("metadata_merges_inflight", totals_.metadata_merges_started -
        totals_.metadata_merges_completed - totals_.metadata_merges_failed);
    add("consolidations_inflight", totals_.consolidations_started -
        totals_.consolidations_completed - totals_.consolidations_failed);
    out << "}}";
    return out.str();
  }

  void WarnLogError() {
    ++totals_.stats_log_errors;
    if (!warned_) {
      std::fprintf(stderr, "[FlexCompStats] Cannot write FLEXCOMP_STATS_FILE; counters remain available via GetProperty.\n");
      warned_ = true;
    }
  }

  std::string EmitLocked(const char* event, uint64_t node, Fields fields,
                         const std::string* payload = nullptr) {
    if (!LoggingEnabled()) return std::string();
    ++event_sequence_;
    if (!log_initialized_) {
      log_initialized_ = true;
      const char* path = std::getenv("FLEXCOMP_STATS_FILE");
      if (path != nullptr && path[0] != '\0') {
        log_fd_ = ::open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (log_fd_ < 0) WarnLogError();
      }
    }
    const std::string line = JsonLocked(event, node, fields, payload);
    if (log_fd_ >= 0) {
      const std::string record = line + '\n';
      size_t position = 0;
      while (position < record.size()) {
        const ssize_t n = ::write(log_fd_, record.data() + position, record.size() - position);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) { WarnLogError(); break; }
        position += static_cast<size_t>(n);
      }
    } else if (payload == nullptr && std::string(event) != "snapshot") {
      // Manual runs without the launcher still expose per-SGL measurements.
      std::fprintf(stderr, "[FlexCompStats] %s\n", line.c_str());
    }
    return line;
  }
};

// Counts the parent job once, including early error returns. Declare before
// engine locks so completion logging runs after those locks are destroyed.
class FlexCompStatsOperation {
 public:
  FlexCompStatsOperation(FlexCompStats::Operation kind, uint64_t node,
                         uint64_t source_table, uint64_t level)
      : kind_(kind), node_(node),
        id_(FlexCompStats::Get().Start(kind, node, source_table, level)) {}
  ~FlexCompStatsOperation() { FlexCompStats::Get().Finish(kind_, node_, id_, success_); }
  FlexCompStatsOperation(const FlexCompStatsOperation&) = delete;
  FlexCompStatsOperation& operator=(const FlexCompStatsOperation&) = delete;
  uint64_t id() const { return id_; }
  void SetResult(bool success) { success_ = success; }
 private:
  FlexCompStats::Operation kind_;
  uint64_t node_;
  uint64_t id_;
  bool success_ = false;
};

}  // namespace TimberSaw
#endif  // TIMBERSAW_UTIL_FLEXCOMP_STATS_H_
