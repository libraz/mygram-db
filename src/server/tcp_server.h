/**
 * @file tcp_server.h
 * @brief Simple TCP server for text protocol
 */

#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/connection_acceptor.h"
#include "server/io_reactor.h"
#include "server/operation_coordinator.h"
#include "server/rate_limiter.h"
#include "server/request_dispatcher.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/snapshot_scheduler.h"
#include "server/sync_outcome.h"
#include "server/table_catalog.h"
#include "server/thread_pool.h"
#include "storage/document_store.h"
#include "utils/error.h"
#include "utils/expected.h"

#ifdef USE_MYSQL
#include "server/sync_operation_manager.h"
#endif

namespace mygramdb::mysql {
class IBinlogReader;
#ifdef USE_MYSQL
class BinlogReader;
#endif
}  // namespace mygramdb::mysql

namespace mygramdb::server {

// Forward declaration
class CommandHandler;
class HttpServer;
class SyncOperationManager;

}  // namespace mygramdb::server

namespace mygramdb::cache {
class CacheManager;
}  // namespace mygramdb::cache

namespace mygramdb::config {
class RuntimeVariableManager;
}  // namespace mygramdb::config

namespace mygramdb::server {

using BeforeAcceptCallback = std::function<mygram::utils::Expected<void, mygram::utils::Error>(cache::CacheManager*)>;

/**
 * @brief Simple TCP server for text protocol
 *
 * Text protocol format:
 * Request: <COMMAND> <args...>\r\n
 * Response: <STATUS> <data>\r\n
 */
class TcpServer {
 public:
  /**
   * @brief Construct TCP server
   * @param config Server configuration
   * @param table_contexts Map of table name to TableContext pointer
   * @param dump_dir Dump directory path
   * @param full_config Full application configuration (for CONFIG command)
   * @param binlog_reader Optional BinlogReader for replication status
   * @param initial_data Initial-load hooks shared with handlers, HTTP and SYNC
   */
  TcpServer(ServerConfig config, std::unordered_map<std::string, TableContext*> table_contexts,
            std::string dump_dir = "./dumps", const config::Config* full_config = nullptr,
            mysql::IBinlogReader* binlog_reader = nullptr, InitialDataHooks initial_data = {});

  ~TcpServer();

  // Non-copyable and non-movable
  TcpServer(const TcpServer&) = delete;
  TcpServer& operator=(const TcpServer&) = delete;
  TcpServer(TcpServer&&) = delete;
  TcpServer& operator=(TcpServer&&) = delete;

  /**
   * @brief Start server
   * @return Expected<void, Error> - Success or error details
   */
  mygram::utils::Expected<void, mygram::utils::Error> Start();

  /**
   * @brief Start after giving the embedder access to initialized shared cache
   *        components, before scheduled work or network command dispatch begins.
   */
  mygram::utils::Expected<void, mygram::utils::Error> Start(BeforeAcceptCallback before_accept);

  /**
   * @brief Refuse new long-running operations and ask the running ones to end.
   *
   * Stop() does this itself. A caller that stops another surface first calls it
   * beforehand, because that surface waits for the operations it carries.
   */
  void BeginShutdown();

  /**
   * @brief Stop server
   */
  mygram::utils::Expected<void, mygram::utils::Error> Stop();

  /**
   * @brief Check if server is running
   */
  bool IsRunning() const { return acceptor_ && acceptor_->IsRunning(); }

  /**
   * @brief Get server port
   */
  uint16_t GetPort() const { return acceptor_ ? acceptor_->GetPort() : 0; }

  /**
   * @brief Get active connection count
   */
  size_t GetConnectionCount() const { return stats_.GetActiveConnections(); }

  /**
   * @brief Get total requests handled
   */
  uint64_t GetTotalRequests() const { return stats_.GetTotalRequests(); }

  /**
   * @brief Get server start time (Unix timestamp)
   */
  uint64_t GetStartTime() const { return stats_.GetStartTime(); }

  /**
   * @brief Get server statistics
   */
  const ServerStats& GetStats() const { return stats_; }

  /**
   * @brief Get mutable server statistics pointer (for binlog reader)
   */
  ServerStats* GetMutableStats() { return &stats_; }

  /**
   * @brief Get dump load in progress flag pointer (for HttpServer)
   *
   * NOTE: These raw-pointer accessors are an architectural shortcut for injecting
   * shared state into HttpServer and handlers. Ideally these dependencies should be
   * injected at construction time. Retained for now to avoid a large-scale refactor
   * of the server initialization order.
   */
  std::atomic<bool>* GetDumpLoadInProgressFlag() { return &dump_load_in_progress_; }

  /**
   * @brief Get replication paused-for-dump flag pointer (for HttpServer readiness)
   */
  std::atomic<bool>* GetReplicationPausedForDumpFlag() { return &replication_paused_for_dump_; }

  OperationCoordinator* GetOperationCoordinator() { return &operation_coordinator_; }

  /**
   * @brief Keep the operation slot of a startup restore until the restore runs.
   *
   * Called from the before-accept callback. Stop(), which a failed Start() runs
   * too, releases a slot nobody took; do not call TakeStartupSlot() during it.
   */
  void KeepStartupSlot(OperationCoordinator::Token slot) { startup_slot_ = std::move(slot); }

  /// Hands over the kept slot, disengaged when there is none.
  [[nodiscard]] OperationCoordinator::Token TakeStartupSlot() { return std::move(startup_slot_); }

  /** Test hook for holding a DUMP SAVE after admission and before worker publication. */
  void SetAfterDumpSaveFlagAcquiredHookForTest(std::function<void()> hook) {
    if (handler_context_ != nullptr) {
      handler_context_->after_dump_save_flag_acquired = std::move(hook);
    }
  }

  /**
   * @brief Hand every component this server owns to the HTTP surface.
   *
   * Must be called after Start(): the rate limiter, thread pool, cache manager
   * and SYNC manager are created while starting, which is later than the HTTP
   * server is constructed. This is the single crossing point between the two
   * surfaces — anything they share is a field of HttpServer::SharedComponents
   * and is wired here, so a new component cannot reach the HTTP surface as a
   * permanently null pointer or as a privately constructed substitute.
   *
   * @param http_server The HTTP surface of this server, not yet started.
   */
  void AttachTo(HttpServer& http_server);

  /// Receives every SYNC outcome; set before Start().
  void SetSyncOutcomeObserver(SyncOutcomeObserver observer) { sync_outcome_observer_ = std::move(observer); }

  /**
   * @brief Get cache manager pointer (for HttpServer)
   */
  cache::CacheManager* GetCacheManager() { return cache_manager_.get(); }
  ThreadPool* GetThreadPool() { return thread_pool_.get(); }

  /**
   * @brief Get runtime variable manager pointer (for ServerOrchestrator to set callbacks)
   */
  config::RuntimeVariableManager* GetVariableManager() { return variable_manager_.get(); }

  /**
   * @brief Get request dispatcher pointer (for runtime API config callback)
   */
  RequestDispatcher* GetDispatcher() { return dispatcher_.get(); }

  /**
   * @brief Execute OPTIMIZE through the same handler used by the TCP protocol.
   *
   * This is the transport-neutral entry point used by HttpServer. Request and
   * command accounting remain the responsibility of the calling transport.
   */
  std::string HandleOptimizeRequest(const std::string& table);

  /**
   * @brief Get rate limiter pointer (for ServerOrchestrator to set callbacks)
   */
  RateLimiter* GetRateLimiter() { return rate_limiter_.get(); }

#ifdef USE_MYSQL
  /**
   * @brief Get SYNC operation manager pointer for cross-protocol guards.
   */
  SyncOperationManager* GetSyncManager() { return sync_manager_.get(); }

  /** TEST-ONLY: overrides the bounded SYNC-drain result. */
  void SetSyncShutdownWaitHookForTest(std::function<bool(int)> hook) {
    sync_shutdown_wait_hook_for_test_ = std::move(hook);
  }
#endif

 private:
  mygram::utils::Expected<void, mygram::utils::Error> StartInternal(BeforeAcceptCallback before_accept);

  // Configuration
  ServerConfig config_;
  const config::Config* full_config_;
  std::string dump_dir_;

  // State
  ServerStats stats_;
  std::atomic<bool> dump_save_in_progress_{false};  // DUMP SAVE operation in progress
  std::atomic<bool> dump_load_in_progress_{false};  // DUMP LOAD operation in progress
  std::atomic<bool> optimization_in_progress_{false};
  std::atomic<bool> replication_paused_for_dump_{false};  // Replication paused for DUMP SAVE/LOAD
  replication_pause::Counter replication_pause_counter_;
  // Set by Stop() before joining the dump worker so DumpSaveWorker / DumpLoadWorker
  // can skip the post-operation binlog Start() when the server is tearing down
  // Without this, a worker that observes
  // replication_was_running=true at entry will call binlog_reader_->Start()
  // during shutdown — racing the binlog_reader's destructor.
  std::atomic<bool> shutdown_in_progress_{false};
  // Owns admission for all long operations, including no-MySQL builds.
  // Declared before SyncOperationManager so it outlives the manager.
  OperationCoordinator operation_coordinator_;
  OperationCoordinator::Token startup_slot_;
  DumpProgress dump_progress_;  // Progress tracking for async dump operations

  // Services (composition) - NEW
  std::unique_ptr<TableCatalog> table_catalog_;
  std::unique_ptr<ThreadPool> thread_pool_;
  std::unique_ptr<ConnectionAcceptor> acceptor_;
  std::unique_ptr<RequestDispatcher> dispatcher_;
  std::unique_ptr<IoReactor> reactor_;  ///< Owns the event loop. Non-null after a successful Start().
  std::unique_ptr<SnapshotScheduler> scheduler_;
  std::unique_ptr<cache::CacheManager> cache_manager_;
  std::unique_ptr<config::RuntimeVariableManager> variable_manager_;
  // shared_ptr so the same instance can be co-owned with HttpServer.
  // ServerLifecycleManager constructs both servers and hands the same shared
  // RateLimiter to each so a client's quota applies across protocols.
  std::shared_ptr<RateLimiter> rate_limiter_;
#ifdef USE_MYSQL
  std::unique_ptr<SyncOperationManager> sync_manager_;
  std::function<bool(int)> sync_shutdown_wait_hook_for_test_;
#endif
  InitialDataHooks initial_data_;
  SyncOutcomeObserver sync_outcome_observer_;

  // Legacy fields (for backward compatibility during migration)
  std::unordered_map<std::string, TableContext*> table_contexts_;

  mysql::IBinlogReader* binlog_reader_;

  // Command handler context (must outlive handlers)
  std::unique_ptr<HandlerContext> handler_context_;

  // Command handlers
  std::unique_ptr<CommandHandler> search_handler_;
  std::unique_ptr<CommandHandler> document_handler_;
  std::unique_ptr<CommandHandler> dump_handler_;
  std::unique_ptr<CommandHandler> admin_handler_;
  std::unique_ptr<CommandHandler> replication_handler_;
  std::unique_ptr<CommandHandler> debug_handler_;
  std::unique_ptr<CommandHandler> cache_handler_;
  std::unique_ptr<CommandHandler> variable_handler_;
  std::unique_ptr<CommandHandler> facet_handler_;
#ifdef USE_MYSQL
  std::unique_ptr<CommandHandler> sync_handler_;
#endif
};

}  // namespace mygramdb::server
