/**
 * @file server_types.h
 * @brief Common server type definitions
 */

#pragma once

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/synonym_dictionary.h"
#include "server/readiness.h"
#include "server/replication_pause_counter.h"
#include "server/server_stats.h"
#include "storage/document_store.h"
#include "utils/constants.h"
#include "utils/network_utils.h"
#include "utils/writer_turn_mutex.h"

namespace mygramdb::mysql {
class IBinlogReader;
#ifdef USE_MYSQL
class BinlogReader;
#endif
}  // namespace mygramdb::mysql

namespace mygramdb::cache {
class CacheManager;
}  // namespace mygramdb::cache

namespace mygramdb::config {
class RuntimeVariableManager;
}  // namespace mygramdb::config

namespace mygramdb::server {

// Forward declarations
class TableCatalog;
class SyncOperationManager;
class OperationCoordinator;
class RateLimiter;

// Default constants
constexpr uint16_t kDefaultPort = static_cast<uint16_t>(config::defaults::kTcpPort);  // MygramDB TCP port
constexpr int kDefaultMaxConnections = 10000;                                         // Maximum concurrent connections
constexpr int kDefaultRecvBufferSize = 0;      // 0 = let the kernel size/autotune SO_RCVBUF (do not pin the window)
constexpr int kDefaultSendBufferSize = 65536;  // Send buffer size (0 = kernel default/autotune)

/**
 * @brief TCP server configuration
 */
struct ServerConfig {
  std::string host = "127.0.0.1";
  uint16_t port = kDefaultPort;
  int max_connections = kDefaultMaxConnections;
  int worker_threads = 0;  // Number of worker threads (0 = CPU count)
  int recv_buffer_size = kDefaultRecvBufferSize;
  int send_buffer_size = kDefaultSendBufferSize;
  int default_limit = config::defaults::kDefaultLimit;  // Default LIMIT for SEARCH queries (range: 5-1000)
  int max_query_length = config::defaults::kDefaultQueryLengthLimit;  // Max characters for query expressions

  // Connection I/O tunables.
  int recv_timeout_sec = 60;          ///< Initial first-frame timeout seconds (0 = disabled)
  int idle_timeout_sec = 300;         ///< General idle timeout seconds (0 = disabled)
  int reaper_interval_sec = 5;        ///< Idle reaper sweep interval seconds
  int thread_pool_queue_size = 1000;  ///< ThreadPool task queue bound; 0 = unbounded
  int64_t max_write_queue_bytes =
      16LL *
      static_cast<int64_t>(mygram::constants::kBytesPerMegabyte);  ///< Per-connection slow-reader cap; see config.h
  int64_t max_total_buffered_bytes =
      256LL * static_cast<int64_t>(mygram::constants::kBytesPerMegabyte);  ///< Shared reactor request/write budget
  int max_pending_frames = 1024;                                           ///< Completed request-frame queue hard cap
  int64_t max_pending_frame_bytes =
      4LL * static_cast<int64_t>(mygram::constants::kBytesPerMegabyte);  ///< Completed frame byte hard cap

  // TCP keepalive applied per-accepted client socket. See
  // config.h ApiConfig::tcp::keepalive for rationale.
  struct {
    bool enabled = true;
    int idle_sec = 60;
    int interval_sec = 20;
    int probe_count = 3;
  } keepalive;

  std::vector<std::string> allow_cidrs;
  std::vector<mygram::utils::CIDR> parsed_allow_cidrs;
  std::string unix_socket_path;  // Empty = TCP mode, non-empty = UDS mode
  std::string admin_token;

  /**
   * @brief Create ServerConfig from application Config
   *
   * Copies TCP server settings, API defaults, network ACLs, and unix socket path
   * from the unified config::Config structure.
   *
   * @param cfg Application configuration
   * @return Populated ServerConfig
   */
  static ServerConfig FromConfig(const config::Config& cfg) {
    ServerConfig sc;
    sc.host = cfg.api.tcp.bind;
    sc.port = cfg.api.tcp.port;
    sc.max_connections = cfg.api.tcp.max_connections;
    sc.worker_threads = cfg.api.tcp.worker_threads;
    sc.recv_timeout_sec = cfg.api.tcp.recv_timeout_sec;
    sc.idle_timeout_sec = cfg.api.tcp.idle_timeout_sec;
    sc.reaper_interval_sec = cfg.api.tcp.reaper_interval_sec;
    sc.thread_pool_queue_size = cfg.api.tcp.thread_pool_queue_size;
    sc.keepalive.enabled = cfg.api.tcp.keepalive.enabled;
    sc.keepalive.idle_sec = cfg.api.tcp.keepalive.idle_sec;
    sc.keepalive.interval_sec = cfg.api.tcp.keepalive.interval_sec;
    sc.keepalive.probe_count = cfg.api.tcp.keepalive.probe_count;
    sc.max_write_queue_bytes = cfg.api.tcp.max_write_queue_bytes;
    sc.max_total_buffered_bytes = cfg.api.tcp.max_total_buffered_bytes;
    sc.max_pending_frames = cfg.api.tcp.max_pending_frames;
    sc.max_pending_frame_bytes = cfg.api.tcp.max_pending_frame_bytes;
    sc.default_limit = cfg.api.default_limit;
    sc.max_query_length = cfg.api.max_query_length;
    sc.allow_cidrs = cfg.network.allow_cidrs;
    sc.unix_socket_path = cfg.api.unix_socket.path;
    sc.admin_token = cfg.api.admin_token;
    return sc;
  }
};

/**
 * @brief Per-connection context
 */
struct ConnectionContext {
  int client_fd = -1;
  std::string client_ip;
  // Atomic because the event-loop thread reads this flag while the drain-task
  // thread (command handler) may write it concurrently (see ReactorConnection).
  std::atomic<bool> debug_mode{false};
  std::atomic<bool> admin_authenticated{false};
};

/**
 * @brief BM25 corpus statistics for a single table
 *
 * Maintains running totals for average document length computation.
 * Uses relaxed atomics since slight inconsistency is acceptable for BM25 quality.
 * Removals are saturated so duplicate/out-of-order remove observations cannot
 * underflow corpus totals into extremely large average lengths.
 */
struct BM25Stats {
  std::atomic<uint64_t> total_doc_length{0};  ///< Sum of all doc lengths (code points)
  std::atomic<uint64_t> doc_count{0};         ///< Number of documents with text

  BM25Stats() = default;
  ~BM25Stats() = default;

  // Delete copy
  BM25Stats(const BM25Stats&) = delete;
  BM25Stats& operator=(const BM25Stats&) = delete;

  // Custom move (atomics have no move ctor)
  BM25Stats(BM25Stats&& other) noexcept {
    total_doc_length.store(other.total_doc_length.load(std::memory_order_relaxed), std::memory_order_relaxed);
    doc_count.store(other.doc_count.load(std::memory_order_relaxed), std::memory_order_relaxed);
  }
  BM25Stats& operator=(BM25Stats&& other) noexcept {
    if (this != &other) {
      total_doc_length.store(other.total_doc_length.load(std::memory_order_relaxed), std::memory_order_relaxed);
      doc_count.store(other.doc_count.load(std::memory_order_relaxed), std::memory_order_relaxed);
    }
    return *this;
  }

  /// Get average document length (code points)
  [[nodiscard]] double avg_doc_length() const {
    auto count = doc_count.load(std::memory_order_relaxed);
    return count > 0
               ? static_cast<double>(total_doc_length.load(std::memory_order_relaxed)) / static_cast<double>(count)
               : 0.0;
  }

  /// Add a document with given length
  void AddDocument(uint32_t doc_length) {
    total_doc_length.fetch_add(doc_length, std::memory_order_relaxed);
    doc_count.fetch_add(1, std::memory_order_relaxed);
  }

  /// Replace the complete corpus statistics with a recomputed snapshot.
  void SetCorpusStats(uint64_t total_length, uint64_t count) {
    total_doc_length.store(total_length, std::memory_order_relaxed);
    doc_count.store(count, std::memory_order_relaxed);
  }

  /// Reset the corpus to an empty state.
  void Reset() { SetCorpusStats(0, 0); }

  /// Remove a document with given length
  void RemoveDocument(uint32_t doc_length) {
    SaturatingSubtract(total_doc_length, doc_length);
    SaturatingSubtract(doc_count, 1);
  }

 private:
  static void SaturatingSubtract(std::atomic<uint64_t>& value, uint64_t amount) {
    auto current = value.load(std::memory_order_relaxed);
    while (current != 0) {
      const auto next = current > amount ? current - amount : 0;
      if (value.compare_exchange_weak(current, next, std::memory_order_relaxed, std::memory_order_relaxed)) {
        return;
      }
    }
  }
};

/**
 * @brief Per-table replay fence used after an isolated SYNC snapshot.
 *
 * A table snapshot already contains every transaction through snapshot_gtid.
 * When the shared reader restarts from an older drained position to preserve
 * other tables, events for this table through that position must be consumed
 * for GTID progress but not applied to the newly published snapshot.
 */
struct TableReplayWatermark {
  mutable std::mutex mutex;
  std::string snapshot_gtid;
};

/**
 * @brief How long searches may hold off a change of a table, and a change the searches
 */
inline constexpr mygram::utils::WriterTurnMutex::Limits kTableGenerationLimits{
    // 1,000 rows/s under 16 searching connections: 1 ms costs a third of the searches of 5 ms,
    // 20 ms gains none that can be told from noise and doubles the longest wait of a row to 23 ms.
    std::chrono::milliseconds(5),
    // Shares of 1/4, 1/2 and 1 all keep up with 4,000 rows/s; at 20,000 rows/s the larger ones
    // cost 30% and 45% more of the searches.
    0.25,
    // The longest pause a search may see for a turn. With slow searches at 1,000 rows/s, 5 and
    // 20 ms could be told from it neither by the searches answered nor by the wait of a row.
    std::chrono::milliseconds(10),
    // Ends a turn when no further row is queued. At 1,000 rows/s, 1 ms costs a tenth of the
    // searches and 50 us gains none.
    std::chrono::microseconds(200),
};

/**
 * @brief Table context managing resources for a single table
 */
struct TableContext {
  std::string name;
  config::TableConfig config;
  // Serializes a complete table generation (index, documents, BM25 stats,
  // replay fence, and cache generation) against request-side reads.  Normal
  // requests take a shared lock; binlog mutations and SYNC/DUMP publication
  // take the unique lock so a request can never observe a mixed generation.
  // A waiting writer gets its turn, so searches cannot hold replication off. A
  // thread locks one table once; several only through LockTableGenerations().
  std::shared_ptr<mygram::utils::WriterTurnMutex> generation_mutex =
      std::make_shared<mygram::utils::WriterTurnMutex>(kTableGenerationLimits);
  std::unique_ptr<index::Index> index;
  std::unique_ptr<storage::DocumentStore> doc_store;
  BM25Stats bm25_stats;
  std::unique_ptr<query::SynonymDictionary> synonym_dict;  ///< Synonym dictionary (Step 1B)
  std::shared_ptr<TableReplayWatermark> replay_watermark = std::make_shared<TableReplayWatermark>();
  // Note: BinlogReader is shared across all tables (single GTID stream)
};

/**
 * @brief Dump operation status
 */
enum class DumpStatus : uint8_t {
  IDLE,       // No dump operation in progress
  SAVING,     // DUMP SAVE in progress
  LOADING,    // DUMP LOAD in progress
  COMPLETED,  // Last dump operation completed successfully
  FAILED      // Last dump operation failed
};

/**
 * @brief Progress tracking for async dump operations
 */
struct DumpProgress {
  using WorkerThreadFactory = std::function<std::thread(std::function<void()>)>;

  struct Snapshot {
    DumpStatus status = DumpStatus::IDLE;
    std::string filepath;
    std::string current_table;
    size_t tables_processed = 0;
    size_t tables_total = 0;
    std::chrono::steady_clock::time_point start_time;
    std::chrono::steady_clock::time_point end_time;
    std::string error_message;
    std::string last_result_filepath;
    double elapsed_seconds = 0.0;

    [[nodiscard]] bool IsInProgress() const { return status == DumpStatus::SAVING || status == DumpStatus::LOADING; }
  };

  mutable std::mutex mutex;
  DumpStatus status = DumpStatus::IDLE;
  std::string filepath;                              // Target/source file path
  std::string current_table;                         // Currently processing table
  size_t tables_processed = 0;                       // Number of tables completed
  size_t tables_total = 0;                           // Total number of tables
  std::chrono::steady_clock::time_point start_time;  // Operation start time
  std::chrono::steady_clock::time_point end_time;    // Operation end time (if completed/failed)
  std::string error_message;                         // Error message (if failed)
  std::string last_result_filepath;                  // Last completed dump filepath
  std::unique_ptr<std::thread> worker_thread;        // Background worker thread
  WorkerThreadFactory worker_thread_factory;         // Optional worker-thread factory, for tests

  /**
   * @brief Destructor - joins worker thread to prevent std::terminate
   *
   * If JoinWorker() was not called before destruction, this ensures the
   * worker thread is properly joined. JoinWorker() is idempotent, so
   * calling it in the destructor is safe even if it was already called.
   */
  ~DumpProgress() { JoinWorker(); }

  // Non-copyable (has mutex and unique_ptr<thread>)
  DumpProgress(const DumpProgress&) = delete;
  DumpProgress& operator=(const DumpProgress&) = delete;

  // Default constructor
  DumpProgress() = default;

  /**
   * @brief Reset progress for a new operation
   *
   * Reset(), Complete() and Fail() take their string by value: a copy that runs
   * out of memory fails at the call, before the status changes.
   */
  void Reset(DumpStatus new_status, std::string path, size_t total_tables) {
    std::lock_guard<std::mutex> lock(mutex);
    status = new_status;
    filepath = std::move(path);
    current_table.clear();
    tables_processed = 0;
    tables_total = total_tables;
    start_time = std::chrono::steady_clock::now();
    end_time = {};
    error_message.clear();
  }

  /**
   * @brief Update progress for current table
   */
  void UpdateTable(const std::string& table_name, size_t processed) {
    std::lock_guard<std::mutex> lock(mutex);
    current_table = table_name;
    tables_processed = processed;
  }

  /**
   * @brief Mark operation as completed
   * @param free_slots Frees what kept other dump operations out, before the outcome is
   *        visible and before a later operation can Reset(). Optional.
   *        Runs under DumpProgress::mutex; lock order is that mutex, then OperationCoordinator's.
   */
  void Complete(std::string result_path, const std::function<void()>& free_slots = {}) {
    std::lock_guard<std::mutex> lock(mutex);
    if (free_slots) {
      free_slots();
    }
    status = DumpStatus::COMPLETED;
    tables_processed = tables_total;
    end_time = std::chrono::steady_clock::now();
    last_result_filepath = std::move(result_path);
    error_message.clear();
  }

  /**
   * @brief Mark operation as failed
   * @param free_slots As for Complete()
   */
  void Fail(std::string error, const std::function<void()>& free_slots = {}) {
    std::lock_guard<std::mutex> lock(mutex);
    if (free_slots) {
      free_slots();
    }
    status = DumpStatus::FAILED;
    end_time = std::chrono::steady_clock::now();
    error_message = std::move(error);
  }

  /**
   * @brief Return a consistent copy of all progress fields.
   */
  Snapshot GetSnapshot() const {
    std::lock_guard<std::mutex> lock(mutex);
    Snapshot snapshot;
    snapshot.status = status;
    snapshot.filepath = filepath;
    snapshot.current_table = current_table;
    snapshot.tables_processed = tables_processed;
    snapshot.tables_total = tables_total;
    snapshot.start_time = start_time;
    snapshot.end_time = end_time;
    snapshot.error_message = error_message;
    snapshot.last_result_filepath = last_result_filepath;

    auto end = snapshot.IsInProgress() ? std::chrono::steady_clock::now() : snapshot.end_time;
    snapshot.elapsed_seconds = std::chrono::duration<double>(end - snapshot.start_time).count();
    return snapshot;
  }

  /**
   * @brief Get elapsed time in seconds
   */
  double GetElapsedSeconds() const {
    auto snapshot = GetSnapshot();
    return snapshot.elapsed_seconds;
  }

  /**
   * @brief Check if a dump operation is currently in progress
   */
  bool IsInProgress() const {
    auto snapshot = GetSnapshot();
    return snapshot.IsInProgress();
  }

  /**
   * @brief Spawn a new worker thread under DumpProgress::mutex.
   *
   * Assigning worker_thread under mutex keeps it consistent with JoinWorker(),
   * which reads it under the same mutex (TcpServer::Stop() may race with the
   * handler thread).
   *
   * Pre-condition: caller has already drained any prior worker via
   * JoinWorker(). This method asserts worker_thread is empty so a misuse
   * (forgetting the JoinWorker drain) cannot silently leak a thread.
   */
  void StartWorker(std::function<void()> work) {
    std::lock_guard<std::mutex> lock(mutex);
    // Pre-condition: caller drained prior worker. Misuse should be loud.
    assert(!worker_thread || !worker_thread->joinable());
    // Allocated first: a running thread without its holder would end the process.
    auto holder = std::make_unique<std::thread>();
    *holder = worker_thread_factory ? worker_thread_factory(std::move(work)) : std::thread(std::move(work));
    worker_thread = std::move(holder);
  }

  /**
   * @brief Join worker thread if exists
   */
  void JoinWorker() {
    std::unique_ptr<std::thread> thread_to_join;
    {
      std::lock_guard<std::mutex> lock(mutex);
      if (worker_thread && worker_thread->joinable()) {
        thread_to_join = std::move(worker_thread);
      }
    }
    // Join outside the lock to avoid blocking other mutex users
    if (thread_to_join) {
      thread_to_join->join();
    }
  }
};

/**
 * @brief Initial-data state shared by both surfaces, the SYNC manager and the dump paths.
 *
 * An empty member means "initialized" (or kNotStarted for the phase), so
 * fixtures that seed data in memory need not set any of them.
 */
struct InitialDataHooks {
  std::function<void(const std::string& table)> mark_table_initialized;
  std::function<bool()> is_ready;  ///< Every configured table is initialized
  /// False only for a configured table that is not initialized yet; unknown names are true.
  std::function<bool(const std::string& table)> is_table_initialized;
  std::function<InitialLoadPhase()> load_phase;

  void MarkTableInitialized(const std::string& table) const {
    if (mark_table_initialized) {
      mark_table_initialized(table);
    }
  }
  [[nodiscard]] bool IsReady() const { return !is_ready || is_ready(); }
  [[nodiscard]] bool IsTableInitialized(const std::string& table) const {
    return !is_table_initialized || is_table_initialized(table);
  }
  [[nodiscard]] InitialLoadPhase LoadPhase() const { return load_phase ? load_phase() : InitialLoadPhase::kNotStarted; }
};

/**
 * @brief Context passed to command handlers
 *
 * Contains all necessary dependencies and state for command execution.
 * Reference members are intentional: this struct does not own the data,
 * it provides access to objects managed by TCPServer.
 */
struct HandlerContext {
  // NOLINTBEGIN(cppcoreguidelines-avoid-const-or-ref-data-members) - Intentional design: context references external
  // state

  // Service-based access
  TableCatalog* table_catalog = nullptr;

  ServerStats& stats;
  const config::Config* full_config;
  std::string dump_dir;
  std::atomic<bool>& dump_load_in_progress;  // True when DUMP LOAD operation is in progress
  std::atomic<bool>& dump_save_in_progress;  // True when DUMP SAVE operation is in progress
  std::atomic<bool>& optimization_in_progress;
  std::atomic<bool>& replication_paused_for_dump;  // True when replication is paused for DUMP SAVE/LOAD
  replication_pause::Counter* replication_pause_counter = nullptr;  // Shared DUMP/Snapshot pause counter
  // NOLINTEND(cppcoreguidelines-avoid-const-or-ref-data-members)
  mysql::IBinlogReader* binlog_reader = nullptr;
#ifdef USE_MYSQL
  SyncOperationManager* sync_manager = nullptr;  // Manages sync operations and state
#endif
  cache::CacheManager* cache_manager = nullptr;
  config::RuntimeVariableManager* variable_manager = nullptr;
  RateLimiter* rate_limiter = nullptr;
  DumpProgress* dump_progress = nullptr;  // Progress tracking for async dump operations

  /// Optional pointer to the server's shutdown flag. When non-null and true,
  /// long-running workers (DumpSaveWorker / DumpLoadWorker) skip
  /// auto-restarting replication after their in-flight operation completes,
  /// because the binlog_reader is about to be torn down by TcpServer::Stop()
  /// Tests may leave this null; in that
  /// case the worker behaves as before (always attempts auto-restart).
  std::atomic<bool>* shutdown_flag = nullptr;

  /// Optional diagnostic/test hook invoked by DumpHandler after DUMP SAVE has
  /// acquired dump_save_in_progress and before it re-checks competing flags.
  std::function<void()> after_dump_save_flag_acquired{};

  // Single atomic admission point for long-running store/replication
  // operations. Production wires this to SyncOperationManager ownership;
  // legacy/unit contexts may leave it null and use the existing flags.
  OperationCoordinator* operation_coordinator = nullptr;

  /// Initial-data state: DUMP LOAD marks restored tables, INFO and the table gate read it.
  InitialDataHooks initial_data{};

  /// Token the dispatcher gates administrative commands on (ServerConfig::admin_token);
  /// empty means open. INFO reads the same value to decide what to withhold.
  std::string admin_token{};
};

}  // namespace mygramdb::server
