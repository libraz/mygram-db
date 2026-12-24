/**
 * @file server_orchestrator.cpp
 * @brief Server component lifecycle orchestration implementation
 */

#include "app/server_orchestrator.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <filesystem>
#include <functional>
#include <mutex>
#include <new>
#include <thread>
#include <type_traits>
#include <unordered_map>

#include "app/signal_manager.h"
#ifdef USE_MYSQL
#include "app/source_interrupter.h"
#endif
#include "app/startup_restore.h"
#include "cache/cache_manager.h"
#include "config/runtime_variable_manager.h"
#include "mysql/connection_validator.h"
#include "mysql/gtid_waiter.h"
#include "mysql/source_requirements.h"
#include "query/synonym_dictionary.h"
#include "server/dump_config_validator.h"
#include "server/dump_path.h"
#include "server/http_server.h"
#include "server/operation_coordinator.h"
#include "server/request_dispatcher.h"
#include "server/table_generation_lock.h"
#include "server/tcp_server.h"
#include "storage/dump_format_v2.h"
#include "storage/dump_source_identity.h"
#include "utils/constants.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/log_or_drop.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::app {

namespace {
constexpr auto kSnapshotCatchupTimeout = std::chrono::seconds(60);

void LogReplicationStarted(const mysql::IBinlogReader& binlog_reader) {
  mygram::utils::StructuredLog()
      .Event("binlog_replication_started")
      .Field("gtid", binlog_reader.GetCurrentGTID())
      .Info();
}

#ifdef USE_MYSQL
/// Connects with @p interrupter watching the socket from the handshake on.
Expected<void, Error> ConnectInterruptibly(mysql::Connection& connection, const std::string& context,
                                           SourceInterrupter& interrupter) {
  return connection.Connect(context,
                            [&](mygram::utils::FDGuard transport) { interrupter.Watch(std::move(transport)); });
}
#endif
}  // namespace

mygram::utils::Expected<std::unique_ptr<ServerOrchestrator>, mygram::utils::Error> ServerOrchestrator::Create(
    Dependencies deps) {
  auto orchestrator = std::unique_ptr<ServerOrchestrator>(new ServerOrchestrator(deps));
  return orchestrator;
}

ServerOrchestrator::ServerOrchestrator(Dependencies deps) : deps_(deps), initial_data_readiness_(deps.config.tables) {}

InitialDataReadinessTracker::InitialDataReadinessTracker(const std::vector<config::TableConfig>& tables) {
  for (const auto& table : tables) {
    required_tables_.insert(config::QualifiedTableName(table));
  }
}

void InitialDataReadinessTracker::MarkTableInitialized(const std::string& table_name) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (required_tables_.find(table_name) != required_tables_.end()) {
    initialized_tables_.insert(table_name);
  }
}

bool InitialDataReadinessTracker::IsReady() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return initialized_tables_.size() == required_tables_.size();
}

bool InitialDataReadinessTracker::IsTableInitialized(const std::string& table_name) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return required_tables_.find(table_name) == required_tables_.end() ||
         initialized_tables_.find(table_name) != initialized_tables_.end();
}

ServerOrchestrator::~ServerOrchestrator() {
  if (started_) {
    (void)Stop();
  }
  // ~TcpServer drains operations that still reach the HTTP server and the
  // readiness tracker, even after a timed-out Stop(), so it runs before both.
  if (http_server_) {
    http_server_->Stop();
  }
  tcp_server_.reset();
  http_server_.reset();
  startup_loader_.reset();
}

namespace {

/// Logs a step of the stop, which goes on without memory for the line.
void LogStopStep(const char* action) noexcept {
  if (mygram::utils::IsDebugLogEnabled()) {
    mygram::utils::LogOrDrop(
        [action]() { mygram::utils::StructuredLog().Event("server_debug").Field("action", action).Debug(); });
  }
}

}  // namespace

std::function<void()> MakeBinlogReaderStopAction(mysql::IBinlogReader* binlog_reader) {
  if (binlog_reader == nullptr) {
    return {};
  }
  return [binlog_reader]() {
    LogStopStep("stopping_binlog_reader");
    binlog_reader->Stop();
  };
}

Expected<void, ShutdownFailure> StopServerComponentsBestEffort(const ServerShutdownActions& actions) {
  Expected<void, ShutdownFailure> first_failure;
  const auto run = [&first_failure](const char* component, const auto& action) {
    if (!action) {
      return;
    }
    // Without a message until there is memory for one; the code alone names the failure.
    mygram::utils::Error error(mygram::utils::ErrorCode::kInternalError, std::string());
    try {
      if constexpr (std::is_void_v<decltype(action())>) {
        action();
        return;
      } else {
        auto stopped = action();
        if (stopped) {
          return;
        }
        error = std::move(stopped.error());
      }
    } catch (const std::exception& e) {
      try {
        error = mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError,
                                         std::string("A shutdown step failed: ") + e.what());
      } catch (const std::bad_alloc&) {
      }
    } catch (...) {
      // Goes on with the error as it is.
    }
    if (first_failure) {
      first_failure = mygram::utils::MakeUnexpected(ShutdownFailure{component, std::move(error)});
    }
  };
  run("tcp_server", actions.begin_shutdown);
  run("http_server", actions.stop_http_server);
  run("tcp_server", actions.stop_tcp_server);
  run("binlog_reader", actions.stop_binlog_reader);
  run("mysql_connection", actions.close_mysql_connection);
  return first_failure;
}

bool ShouldStartBinlogReaderOnServerStart(const mysql::IBinlogReader* binlog_reader, bool restores_dump) {
  return binlog_reader != nullptr && !restores_dump;
}

bool StartBinlogReaderAfterRestore(mysql::IBinlogReader& binlog_reader, bool restored) {
  auto start_result = binlog_reader.Start();
  if (start_result) {
    LogReplicationStarted(binlog_reader);
    return true;
  }
  mygram::utils::StructuredLog()
      .Event("binlog_replication_start_failed")
      .Field("after", "startup_dump_restore")
      .Field("action", restored ? "serving_restored_data_with_replication_stopped"
                                : "loading_from_mysql_with_replication_stopped")
      .FieldError(start_result.error())
      .Error();
  return false;
}

Expected<void, mygram::utils::Error> FinishStartupCatchup(mysql::IBinlogReader& binlog_reader,
                                                          std::string_view target_gtid,
                                                          const Expected<void, mygram::utils::Error>& catchup_result) {
  if (catchup_result) {
    return {};
  }
  binlog_reader.Stop();
  if (catchup_result.error().code() != mygram::utils::ErrorCode::kCancelled) {
    mygram::utils::StructuredLog()
        .Event("startup_replication_catchup_failed")
        .Field("target_gtid", target_gtid)
        .FieldError(catchup_result.error())
        .Field("action", "serving_restored_data_with_replication_stopped")
        .Error();
  }
  return mygram::utils::MakeUnexpected(catchup_result.error());
}

#ifdef USE_MYSQL
Expected<std::string, mygram::utils::Error> ReadCatchupTarget(const config::MysqlConfig& mysql_config,
                                                              std::chrono::seconds max_wait,
                                                              const std::function<bool()>& stopping) {
  auto connection_config = mysql::BuildConnectionConfig(mysql_config);
  connection_config.read_timeout = std::min(connection_config.read_timeout, static_cast<uint32_t>(max_wait.count()));
  mysql::Connection connection(connection_config);
  SourceInterrupter interrupter(stopping);
  auto connected = ConnectInterruptibly(connection, "startup catch-up", interrupter);
  if (!connected) {
    return mygram::utils::MakeUnexpected(interrupter.Explain(connected.error()));
  }
  auto target = connection.GetLatestGTID();
  if (!target) {
    return mygram::utils::MakeUnexpected(interrupter.Explain(target.error()));
  }
  return target;
}
#endif

Expected<std::string, mygram::utils::Error> ResolveReplicationStartGtid(std::string_view start_from,
                                                                        const LatestGtidProvider& latest_provider) {
  if (start_from == "snapshot" || start_from == "latest") {
    if (!latest_provider) {
      return mygram::utils::MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLQueryFailed,
                                                                    "latest GTID provider is not configured"));
    }
    return latest_provider();
  }

  if (const auto explicit_position = config::ExplicitStartPosition(start_from); explicit_position.has_value()) {
    std::string position(*explicit_position);
#ifdef USE_MYSQL
    return mysql::BinlogReader::ConvertSingleGtidToRange(position);
#else
    return position;
#endif
  }

  return std::string{};
}

bool RequiresMysqlConnectionForStartup(const config::Config& config) {
  return config.replication.enable || config.replication.auto_initial_snapshot || config.dump.load_on_startup;
}

Expected<void, StartupFailure> ServerOrchestrator::Initialize() {
  if (initialized_) {
    return MakeStartupFailure(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "ServerOrchestrator already initialized"),
        StartupFailureKind::kRuntime);
  }

  // Step 1: Initialize tables
  auto tables_result = InitializeTables();
  if (!tables_result) {
    return MakeStartupFailure(tables_result.error(), StartupFailureKind::kConfiguration);
  }

#ifdef USE_MYSQL
  {
    // Covers every statement of both steps: the main loop that would see a shutdown signal is not running yet.
    SourceInterrupter interrupter(&SignalManager::IsShutdownRequested);

    // Step 2: Initialize MySQL connection
    auto mysql_result = InitializeMySQL(interrupter);
    if (!mysql_result) {
      return MakeStartupFailure(interrupter.Explain(mysql_result.error().error), mysql_result.error().kind);
    }

    // Step 3: Initialize BinlogReader
    auto binlog_result = InitializeBinlogReader();
    if (!binlog_result) {
      return MakeStartupFailure(interrupter.Explain(binlog_result.error()), StartupFailureKind::kRuntime);
    }
  }
#endif

  // Step 4: Build the startup loader before the servers that report SYNC outcomes to it
  std::vector<std::string> startup_tables;
  StartupLoaderDeps loader_deps;
#ifdef USE_MYSQL
  if (StartupLoadRuns()) {
    for (const auto& table_config : deps_.config.tables) {
      startup_tables.push_back(config::QualifiedTableName(table_config));
    }
  }
  loader_deps.start_sync = [this](const std::string& table) -> Expected<void, mygram::utils::Error> {
    // The loader thread runs only between a successful Start() and Stop(), while the manager exists.
    auto started = tcp_server_->GetSyncManager()->StartSync(table, server::SyncOrigin::kStartupLoader);
    if (!started) {
      return mygram::utils::MakeUnexpected(started.error());
    }
    return {};
  };
  if (deps_.config.dump.load_on_startup) {
    loader_deps.restore_dump = [this](const std::function<bool()>& cancelled) { return RestoreStartupDump(cancelled); };
  }
#endif
  loader_deps.is_table_initialized = [this](const std::string& table) {
    return initial_data_readiness_.IsTableInitialized(table);
  };
  startup_loader_ = std::make_unique<StartupLoader>(std::move(startup_tables), std::move(loader_deps));

  // Step 5: Initialize servers
  auto servers_result = InitializeServers();
  if (!servers_result) {
    return MakeStartupFailure(servers_result.error(), StartupFailureKind::kRuntime);
  }

  initialized_ = true;
  return {};
}

Expected<void, StartupFailure> ServerOrchestrator::Start() {
  try {
    auto result = StartInternal();
    if (!result) {
      return MakeStartupFailure(result.error(), StartupFailureKind::kRuntime);
    }
    return {};
  } catch (const std::exception& e) {
    RollbackPartialStartup();
    return MakeStartupFailure(mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError,
                                                       std::string("Server startup failed: ") + e.what()),
                              StartupFailureKind::kRuntime);
  } catch (...) {
    RollbackPartialStartup();
    return MakeStartupFailure(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Server startup failed"),
        StartupFailureKind::kRuntime);
  }
}

mygram::utils::Expected<void, mygram::utils::Error> ServerOrchestrator::StartInternal() {
  if (!initialized_) {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Cannot start: not initialized"));
  }

  if (started_) {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Already started"));
  }

  auto tcp_start = tcp_server_->Start([this](cache::CacheManager* cache_manager) -> Expected<void, Error> {
#ifdef USE_MYSQL
    if (binlog_reader_) {
      binlog_reader_->SetCacheManager(cache_manager);
    }
#else
    (void)cache_manager;
#endif
    RegisterRuntimeCallbacks();

#ifdef USE_MYSQL
    if (deps_.config.dump.load_on_startup) {
      // Taken before any client is accepted, so no command can start replication or fill a table first.
      auto slot = tcp_server_->GetOperationCoordinator()->Acquire(
          server::LongOperation::kDumpLoad, "restore the startup dump", deps_.config.dump.default_filename);
      if (!slot) {
        return mygram::utils::MakeUnexpected(slot.error());
      }
      tcp_server_->KeepStartupSlot(std::move(*slot));
    }

    // Start only after the query cache and runtime callbacks are wired. This
    // closes the window where row events could be applied before invalidation
    // reached the cache, while TCP dispatch is still gated.
    if (ShouldStartBinlogReaderOnServerStart(binlog_reader_.get(), deps_.config.dump.load_on_startup)) {
      auto start_result = binlog_reader_->Start();
      if (!start_result) {
        return mygram::utils::MakeUnexpected(start_result.error());
      }
      LogReplicationStarted(*binlog_reader_);
    }
#endif
    return {};
  });
  if (!tcp_start) {
    RollbackPartialStartup();
    return mygram::utils::MakeUnexpected(tcp_start.error());
  }

  // Start HTTP server (if enabled)
  if (http_server_) {
    // The TCP server creates the query cache, the rate limiter and the thread
    // pool while starting, so none of them existed when the HTTP server was
    // constructed. Binding them here is what makes one client's quota span both
    // protocols and what lets /metrics report live thread-pool state.
    tcp_server_->AttachTo(*http_server_);

    auto http_start = http_server_->Start();
    if (!http_start) {
      // Cleanup in reverse start order. Start() must be transactional: callers
      // either get a fully-running orchestrator or no background workers left
      // behind after a partial startup failure.
      RollbackPartialStartup();
      return mygram::utils::MakeUnexpected(http_start.error());
    }
    mygram::utils::StructuredLog()
        .Event("http_server_started")
        .Field("bind", deps_.config.api.http.bind)
        .Field("port", static_cast<uint64_t>(deps_.config.api.http.port))
        .Info();
  }

  mygram::utils::StructuredLog()
      .Event("server_listening")
      .Field("tables", static_cast<uint64_t>(table_contexts_.size()))
      .Field("tcp_port", static_cast<uint64_t>(deps_.config.api.tcp.port))
      .Info();
  listening_ = true;
  LogServerReadyOnce();
  startup_loader_->Start();
  started_ = true;
  return {};
}

void ServerOrchestrator::LogServerReadyOnce() {
  if (!listening_ || !initial_data_readiness_.IsReady() || server_ready_logged_.exchange(true)) {
    return;
  }
  mygram::utils::StructuredLog()
      .Event("server_ready")
      .Field("tables", static_cast<uint64_t>(table_contexts_.size()))
      .Field("tcp_port", static_cast<uint64_t>(deps_.config.api.tcp.port))
      .Info();
}

ServerShutdownActions ServerOrchestrator::BuildShutdownActions() {
  ServerShutdownActions actions;
  if (http_server_ && http_server_->IsRunning()) {
    actions.stop_http_server = [this]() {
      LogStopStep("stopping_http_server");
      http_server_->Stop();
    };
  }
  if (tcp_server_) {
    actions.begin_shutdown = [this]() { tcp_server_->BeginShutdown(); };
    actions.stop_tcp_server = [this]() { return tcp_server_->Stop(); };
  }
#ifdef USE_MYSQL
  actions.stop_binlog_reader = MakeBinlogReaderStopAction(binlog_reader_.get());
  if (mysql_connection_) {
    actions.close_mysql_connection = [this]() { mysql_connection_->Close(); };
  }
#endif
  return actions;
}

void ServerOrchestrator::RollbackPartialStartup() noexcept {
  (void)StopServerComponentsBestEffort(BuildShutdownActions());
  started_ = false;
}

Expected<void, mygram::utils::Error> ServerOrchestrator::Stop() {
  LogStopStep("stopping_components");

  // After Join the loader starts no SYNC; operator SYNCs are refused only once the TCP server stops.
  if (startup_loader_) {
    startup_loader_->RequestStop();
    startup_loader_->Join();
  }

  auto stop_result = StopServerComponentsBestEffort(BuildShutdownActions());

  // Table contexts will be automatically destroyed
  started_ = false;
  if (!stop_result) {
    mygram::utils::LogOrDrop([&stop_result]() {
      mygram::utils::StructuredLog()
          .Event("server_stop_incomplete")
          .Field("component", stop_result.error().component)
          .FieldError(stop_result.error().error)
          .Error();
    });
    return mygram::utils::MakeUnexpected(std::move(stop_result.error().error));
  }

  LogStopStep("all_components_stopped");
  return {};
}

bool ServerOrchestrator::IsRunning() const {
  return started_;
}

namespace {

/// Loads the synonym file of @p ctx and warns about each term that no search can reach.
Expected<void, mygram::utils::Error> LoadSynonyms(server::TableContext& ctx) {
  const auto& table_config = ctx.config;
  ctx.synonym_dict = std::make_unique<query::SynonymDictionary>();
  const auto normalizer = [&ctx](std::string_view text) { return ctx.index->NormalizeText(text); };
  auto load_result = ctx.synonym_dict->LoadFromFile(table_config.synonyms.file, normalizer);
  if (!load_result) {
    mygram::utils::StructuredLog()
        .Event("synonym_load_error")
        .Field("table", table_config.name)
        .Field("file", table_config.synonyms.file)
        .Field("error", load_result.error().message())
        .Error();
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        load_result.error().code(), "Failed to load synonyms for table '" + table_config.name + "' from '" +
                                        table_config.synonyms.file + "': " + load_result.error().message()));
  }
  mygram::utils::StructuredLog()
      .Event("synonym_dictionary_loaded")
      .Field("table", table_config.name)
      .Field("groups", static_cast<uint64_t>(ctx.synonym_dict->GroupCount()))
      .Field("terms", static_cast<uint64_t>(ctx.synonym_dict->TermCount()))
      .Info();

  // A term shorter than the n-gram sizes yields no n-grams, so it never matches.
  const int kanji_ngram_size = ctx.index->GetKanjiNgramSize();
  ctx.synonym_dict->ForEachTerm([&](const std::string& term) {
    if (mygram::utils::GenerateQueryNgrams(term, table_config.ngram_size, kanji_ngram_size,
                                           table_config.cross_boundary_ngrams)
            .empty()) {
      mygram::utils::StructuredLog()
          .Event("synonym_variant_unreachable")
          .Field("table", table_config.name)
          .Field("term", term)
          .Field("ngram_size", static_cast<int64_t>(table_config.ngram_size))
          .Field("kanji_ngram_size", static_cast<int64_t>(kanji_ngram_size))
          .Field("reason", "term_too_short_for_configured_ngram_sizes")
          .Warn();
    }
  });
  return {};
}

}  // namespace

mygram::utils::Expected<void, mygram::utils::Error> ServerOrchestrator::InitializeTables() {
  mygram::utils::StructuredLog()
      .Event("server_debug")
      .Field("action", "initializing_tables")
      .Field("count", static_cast<uint64_t>(deps_.config.tables.size()))
      .Debug();

  for (const auto& table_config : deps_.config.tables) {
    mygram::utils::StructuredLog()
        .Event("server_debug")
        .Field("action", "initializing_table")
        .Field("table", table_config.name)
        .Debug();

    auto ctx = std::make_unique<server::TableContext>();
    ctx->name = table_config.name;
    ctx->config = table_config;

    // Create index and document store for this table
    ctx->index = std::make_unique<index::Index>(
        table_config.ngram_size, table_config.kanji_ngram_size, deps_.config.memory.roaring_threshold,
        table_config.cross_boundary_ngrams, deps_.config.memory.normalize.nfkc, deps_.config.memory.normalize.width,
        deps_.config.memory.normalize.lower);
    ctx->doc_store = std::make_unique<storage::DocumentStore>();

    if (table_config.synonyms.enable) {
      if (auto loaded = LoadSynonyms(*ctx); !loaded) {
        return loaded;
      }
    }

    table_contexts_[config::QualifiedTableName(table_config)] = std::move(ctx);
    mygram::utils::StructuredLog()
        .Event("server_debug")
        .Field("action", "table_initialized")
        .Field("table", table_config.name)
        .Debug();
  }

  mygram::utils::StructuredLog()
      .Event("server_debug")
      .Field("action", "all_tables_initialized")
      .Field("count", static_cast<uint64_t>(table_contexts_.size()))
      .Debug();
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> ConnectWithStartupRetry(
    const std::function<mygram::utils::Expected<void, mygram::utils::Error>()>& attempt,
    const StartupConnectRetryPolicy& policy, const std::function<void(int)>& sleep_ms,
    const std::function<bool()>& shutdown_requested) {
  const auto cancelled = [&shutdown_requested]() { return shutdown_requested && shutdown_requested(); };
  const auto cancellation = []() {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kCancelled, "Startup cancelled while connecting to MySQL"));
  };
  const int max_attempts = std::max(1, policy.max_attempts);
  auto result = attempt();
  int delay_ms = policy.initial_delay_ms;
  const auto retryable = [&result]() {
    return !result && result.error().code() != mygram::utils::ErrorCode::kMySQLAuthFailed;
  };
  for (int attempt_number = 2; retryable() && attempt_number <= max_attempts; ++attempt_number) {
    if (cancelled()) {
      return cancellation();
    }
    mygram::utils::StructuredLog()
        .Event("mysql_connection_retry")
        .Field("attempt", static_cast<int64_t>(attempt_number))
        .Field("max_attempts", static_cast<int64_t>(max_attempts))
        .Field("delay_ms", static_cast<int64_t>(delay_ms))
        .Field("error", result.error().message())
        .Warn();
    sleep_ms(delay_ms);
    if (cancelled()) {
      return cancellation();
    }
    result = attempt();
    delay_ms = std::min(delay_ms * 2, policy.max_delay_ms);
  }
  return result;
}

mygram::utils::Error DescribeStartupConnectFailure(const mygram::utils::Error& error) {
  return mygram::utils::MakeError(error.code(), "Failed to connect to MySQL: " + error.message());
}

#ifdef USE_MYSQL
Expected<void, StartupFailure> ServerOrchestrator::InitializeMySQL(SourceInterrupter& interrupter) {
  if (!RequiresMysqlConnectionForStartup(deps_.config)) {
    mygram::utils::StructuredLog()
        .Event("server_debug")
        .Field("action", "mysql_connection_skipped")
        .Field("reason", "replication_and_auto_snapshot_disabled")
        .Debug();
    return {};
  }

  mygram::utils::StructuredLog().Event("server_debug").Field("action", "initializing_mysql").Debug();

  mysql_connection_ = std::make_unique<mysql::Connection>(mysql::BuildConnectionConfig(deps_.config.mysql));

  // Bounded retry to absorb the two-phase-startup timing gap where MySQL reports
  // healthy but is not yet accepting new connections. Exponential backoff of
  // 500ms .. 5s over up to 10 attempts yields a total budget on the order of ~30s.
  constexpr int kStartupConnectMaxAttempts = 10;
  constexpr int kStartupConnectInitialDelayMs = 500;
  constexpr int kStartupConnectMaxDelayMs = 5000;
  const StartupConnectRetryPolicy kStartupRetryPolicy{kStartupConnectMaxAttempts, kStartupConnectInitialDelayMs,
                                                      kStartupConnectMaxDelayMs};
  // The backoff sleeps in short slices so a shutdown signal ends the wait promptly.
  static constexpr int kShutdownPollMs = 100;
  auto connect_result = ConnectWithStartupRetry(
      [&]() { return ConnectInterruptibly(*mysql_connection_, "snapshot builder", interrupter); }, kStartupRetryPolicy,
      [](int delay_ms) {
        for (int slept = 0; slept < delay_ms && !SignalManager::IsShutdownRequested(); slept += kShutdownPollMs) {
          std::this_thread::sleep_for(std::chrono::milliseconds(std::min(kShutdownPollMs, delay_ms - slept)));
        }
      },
      &SignalManager::IsShutdownRequested);
  if (!connect_result && connect_result.error().code() == mygram::utils::ErrorCode::kCancelled) {
    return MakeStartupFailure(connect_result.error(), StartupFailureKind::kRuntime);
  }
  if (!connect_result) {
    return MakeStartupFailure(DescribeStartupConnectFailure(connect_result.error()),
                              ClassifyConnectFailure(connect_result.error()));
  }

  mygram::utils::StructuredLog().Event("server_debug").Field("action", "mysql_connected").Debug();

  // A source that cannot be replicated from must fail before any snapshot is
  // paid for. The reader repeats this check on every (re)connect.
  if (deps_.config.replication.enable) {
    auto refusals = mysql::CheckSourceRequirements(*mysql_connection_, deps_.config);
    if (!refusals.empty()) {
      const auto kind = ClassifySourceCheckFailure(refusals.front());
      return MakeStartupFailure(std::move(refusals.front()), kind);
    }
  }
  return {};
}
#endif

Expected<StartupDump, mygram::utils::Error> ReadStartupDump(
    const config::Config& config, const std::string& dump_dir, const std::string& expected_source_server_uuid,
    std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>>& tables,
    const std::function<void()>& before_install, const std::function<bool()>& cancelled) {
  auto filepath = server::ResolveDumpFilepath(config.dump.default_filename, dump_dir);
  if (!filepath) {
    return mygram::utils::MakeUnexpected(filepath.error());
  }
  StartupDump dump;
  dump.filepath = std::move(*filepath);

  storage::DumpSourceIdentity loaded_source_identity;
  config::Config loaded_config;
  storage::dump_format::IntegrityError integrity_error;
  auto restored = storage::dump_v2::ReadDump(
      dump.filepath, dump.gtid, loaded_config, tables, nullptr, nullptr, &integrity_error,
      [&](const config::Config& dump_config,
          const std::string& dump_gtid) -> mygram::utils::Expected<void, mygram::utils::Error> {
        if (auto mismatch = server::FindDumpConfigMismatch(dump_config, config); mismatch.has_value()) {
          return mygram::utils::MakeUnexpected(
              mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageVersionMismatch, *mismatch));
        }
        if (dump_config.mysql.host != config.mysql.host || dump_config.mysql.port != config.mysql.port ||
            dump_config.mysql.database != config.mysql.database) {
          return mygram::utils::MakeUnexpected(
              mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageVersionMismatch,
                                       "dump MySQL source does not match the configured host/port/database"));
        }
        if (auto source_mismatch =
                storage::FindDumpSourceIdentityMismatch(loaded_source_identity, expected_source_server_uuid);
            source_mismatch.has_value()) {
          return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
              mygram::utils::ErrorCode::kStorageVersionMismatch, std::string(source_mismatch->detail)));
        }
        if (config.replication.enable && dump_gtid.empty()) {
          return mygram::utils::MakeUnexpected(
              mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageDumpReadError,
                                       "startup dump has no GTID from which replication can resume"));
        }
        return {};
      },
      storage::dump_v2::RestoreLimits{
          static_cast<uint64_t>(config.dump.restore_memory_budget_mb) * mygram::constants::kBytesPerMegabyte,
          static_cast<uint64_t>(config.dump.restore_max_section_mb) * mygram::constants::kBytesPerMegabyte},
      &loaded_source_identity, cancelled, before_install);
  if (!restored) {
    return mygram::utils::MakeUnexpected(restored.error());
  }
  return dump;
}

#ifdef USE_MYSQL
bool ServerOrchestrator::RestoreStartupDump(const std::function<bool()>& cancelled) {
  const auto stopping = [&cancelled]() { return cancelled() || SignalManager::IsShutdownRequested(); };

  // Released on return, so the load from MySQL that may follow can take the slot.
  const server::OperationCoordinator::Token slot = tcp_server_->TakeStartupSlot();

  bool restored = false;
  StartupRestoreSteps steps;
  steps.read_dump = [this, &restored, &stopping]() {
    auto dump = InstallStartupDump(stopping);
    restored = dump.has_value();
    return dump;
  };
  if (binlog_reader_) {
    steps.set_position = [this](const std::string& gtid) { binlog_reader_->SetCurrentGTID(gtid); };
    steps.start_reader = [this, &restored]() { return StartBinlogReaderAfterRestore(*binlog_reader_, restored); };
    steps.catch_up = [this, &stopping]() -> Expected<void, Error> {
      const auto target = ReadCatchupTarget(deps_.config.mysql, kSnapshotCatchupTimeout, stopping);
      if (!target) {
        return FinishStartupCatchup(*binlog_reader_, "", mygram::utils::MakeUnexpected(target.error()));
      }
      return FinishStartupCatchup(*binlog_reader_, *target,
                                  mysql::WaitForAppliedPosition(*binlog_reader_, *target, kSnapshotCatchupTimeout,
                                                                std::chrono::milliseconds(10), stopping));
    };
  }
  steps.mark_initialized = [this]() {
    for (const auto& [table_name, table_ctx] : table_contexts_) {
      (void)table_ctx;
      initial_data_readiness_.MarkTableInitialized(table_name);
    }
    LogServerReadyOnce();
  };
  return RunStartupRestore(steps);
}

Expected<std::string, mygram::utils::Error> ServerOrchestrator::InstallStartupDump(
    const std::function<bool()>& cancelled) {
  const std::string configured_path =
      (std::filesystem::path(deps_.dump_dir) / deps_.config.dump.default_filename).string();
  mygram::utils::StructuredLog().Event("startup_dump_load_starting").Field("filepath", configured_path).Info();

  const auto install = [this, &cancelled]() -> Expected<StartupDump, Error> {
    auto source_uuid = [&]() -> Expected<std::string, Error> {
      SourceInterrupter interrupter(cancelled);
      interrupter.Watch(mysql_connection_->DuplicateTransport());
      auto uuid = mysql_connection_->GetServerUUID();
      if (!uuid) {
        return mygram::utils::MakeUnexpected(interrupter.Explain(uuid.error()));
      }
      return uuid;
    }();
    if (!source_uuid) {
      return mygram::utils::MakeUnexpected(source_uuid.error());
    }
    std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>> dump_contexts;
    dump_contexts.reserve(table_contexts_.size());
    for (const auto& [table_name, table_ctx] : table_contexts_) {
      dump_contexts.emplace(table_name, std::make_pair(table_ctx->index.get(), table_ctx->doc_store.get()));
    }
    // Held only while the tables are replaced: INFO and /metrics wait on these locks.
    server::TableGenerationLocks generation_locks;
    auto dump = ReadStartupDump(
        deps_.config, deps_.dump_dir, *source_uuid, dump_contexts,
        [&]() { generation_locks = server::LockTableGenerations(table_contexts_); }, cancelled);
    generation_locks.clear();
    if (!dump) {
      return dump;
    }
    for (const auto& [table_name, table_ctx] : table_contexts_) {
      (void)table_name;
      // No writer here: the dump-load slot refuses SYNC and DUMP LOAD, and replication starts after this.
      const auto totals = table_ctx->doc_store->CountNormalizedTexts();
      table_ctx->bm25_stats.SetCorpusStats(totals.code_points, totals.documents);
    }
    return dump;
  };

  // An exception must not leave the loader thread; the load from MySQL replaces whatever was installed.
  Expected<StartupDump, Error> dump = mygram::utils::MakeUnexpected(Error{});
  try {
    dump = install();
  } catch (const std::exception& e) {
    dump = mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageDumpReadError, e.what()));
  }

  if (dump) {
    mygram::utils::StructuredLog()
        .Event("startup_dump_load_completed")
        .Field("filepath", dump->filepath)
        .Field("gtid", dump->gtid)
        .Info();
    return dump->gtid;
  }
  if (dump.error().code() == mygram::utils::ErrorCode::kCancelled) {
    mygram::utils::StructuredLog().Event("startup_dump_load_cancelled").Field("filepath", configured_path).Info();
  } else {
    mygram::utils::StructuredLog()
        .Event("startup_dump_load_failed")
        .Field("filepath", configured_path)
        .FieldError(dump.error())
        .Field("action", "fallback_to_mysql_snapshot")
        .Warn();
  }
  return mygram::utils::MakeUnexpected(dump.error());
}
#endif

bool ServerOrchestrator::StartupLoadRuns() const {
  return deps_.config.replication.auto_initial_snapshot || deps_.config.dump.load_on_startup;
}

mygram::utils::Expected<void, mygram::utils::Error> ServerOrchestrator::InitializeBinlogReader() {
#ifdef USE_MYSQL
  if (!deps_.config.replication.enable) {
    mygram::utils::StructuredLog().Event("binlog_replication_disabled").Info();
    return {};
  }

  if (table_contexts_.empty()) {
    mygram::utils::StructuredLog().Event("binlog_reader_skipped").Field("reason", "no_tables_configured").Warn();
    return {};
  }

  const std::string& start_from = deps_.config.replication.start_from;
  auto start_gtid_result =
      ResolveReplicationStartGtid(start_from, [this]() { return mysql_connection_->GetLatestGTID(); });
  if (!start_gtid_result) {
    mygram::utils::StructuredLog()
        .Event("latest_gtid_failed")
        .Field("error", start_gtid_result.error().message())
        .Error();
    return mygram::utils::MakeUnexpected(start_gtid_result.error());
  }
  const std::string& start_gtid = *start_gtid_result;

  if (start_from == "snapshot") {
    if (!StartupLoadRuns()) {
      mygram::utils::StructuredLog()
          .Event("snapshot_gtid_unavailable")
          .Field("action", "replication_from_latest_gtid")
          .Field("gtid", start_gtid)
          .Field("warning", "no snapshot position is available; initial data remains unready until SYNC completes")
          .Warn();
    } else {
      mygram::utils::StructuredLog()
          .Event("replication_starting_before_initial_load")
          .Field("action", "replication_from_latest_gtid")
          .Field("gtid", start_gtid)
          .Field("detail", "each table's initial load sets its own position after the server listens")
          .Info();
    }
  } else if (start_from == "latest") {
    mygram::utils::StructuredLog()
        .Event("server_debug")
        .Field("action", "replication_from_latest_gtid")
        .Field("gtid", start_gtid)
        .Debug();
  } else if (config::ExplicitStartPosition(start_from).has_value()) {
    mygram::utils::StructuredLog()
        .Event("server_debug")
        .Field("action", "replication_from_specified_gtid")
        .Field("gtid", start_gtid)
        .Debug();
  }

  // Prepare table_contexts map for BinlogReader
  auto table_contexts_ptrs = BuildTableContextPointerMap();

  // TABLE_MAP carries lowercase names whenever the server folds case, so the
  // reader must match table names case-insensitively in that case.
  auto lower_case_table_names = mysql_connection_->GetLowerCaseTableNames();
  if (!lower_case_table_names) {
    return mygram::utils::MakeUnexpected(lower_case_table_names.error());
  }

  // Create binlog reader
  mysql::BinlogReader::Config binlog_config;
  binlog_config.start_gtid = start_gtid;
  binlog_config.queue_size = deps_.config.replication.queue_size;
  binlog_config.server_id = deps_.config.replication.server_id;
  binlog_config.table_names_case_insensitive = *lower_case_table_names != 0;

  binlog_reader_ =
      std::make_unique<mysql::BinlogReader>(*mysql_connection_, table_contexts_ptrs, deps_.config.mysql, binlog_config);

  if (start_gtid.empty()) {
    mygram::utils::StructuredLog().Event("server_debug").Field("action", "binlog_initialized_waiting_gtid").Debug();
  } else {
    mygram::utils::StructuredLog().Event("server_debug").Field("action", "binlog_initialized").Debug();
  }
#endif
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> ServerOrchestrator::InitializeServers() {
  // Validate network ACL configuration
  if (deps_.config.network.allow_cidrs.empty()) {
    mygram::utils::StructuredLog()
        .Event("network_acl_empty")
        .Field("action", "all connections will be DENIED by default")
        .Field("hint", "Configure network.allow_cidrs to allow specific IP ranges")
        .Warn();
  }

  // Prepare table_contexts map for servers
  auto table_contexts_ptrs = BuildTableContextPointerMap();

  // Initialize TCP server
  auto server_config = server::ServerConfig::FromConfig(deps_.config);

  server::InitialDataHooks initial_data;
  initial_data.mark_table_initialized = [this](const std::string& table_name) {
    initial_data_readiness_.MarkTableInitialized(table_name);
    LogServerReadyOnce();
  };
  initial_data.is_ready = [this]() { return initial_data_readiness_.IsReady(); };
  initial_data.is_table_initialized = [this](const std::string& table_name) {
    return initial_data_readiness_.IsTableInitialized(table_name);
  };
  initial_data.load_phase = [this]() { return startup_loader_->Phase(); };

#ifdef USE_MYSQL
  tcp_server_ = std::make_unique<server::TcpServer>(server_config, table_contexts_ptrs, deps_.dump_dir, &deps_.config,
                                                    binlog_reader_.get(), std::move(initial_data));

  // Set server statistics for binlog reader
  if (binlog_reader_) {
    binlog_reader_->SetServerStats(tcp_server_->GetMutableStats());
  }
#else
  tcp_server_ = std::make_unique<server::TcpServer>(server_config, table_contexts_ptrs, deps_.dump_dir, &deps_.config,
                                                    nullptr, std::move(initial_data));
#endif
  tcp_server_->SetSyncOutcomeObserver(
      [loader = startup_loader_.get()](const server::SyncOutcome& outcome) { loader->OnSyncOutcome(outcome); });

  mygram::utils::StructuredLog().Event("server_debug").Field("action", "tcp_server_initialized").Debug();

  // Initialize HTTP server (if enabled)
  if (deps_.config.api.http.enable) {
    auto http_config = server::HttpServerConfig::FromConfig(deps_.config);

    // Only the arguments this class owns are passed here. Everything the TCP
    // server owns arrives through TcpServer::AttachTo() in Start(), because it
    // does not exist yet: reading it now would bind null pointers and a rate
    // limiter of the HTTP surface's own.
#ifdef USE_MYSQL
    http_server_ =
        std::make_unique<server::HttpServer>(http_config, table_contexts_ptrs, &deps_.config, binlog_reader_.get());
#else
    http_server_ = std::make_unique<server::HttpServer>(http_config, table_contexts_ptrs, &deps_.config, nullptr);
#endif

    mygram::utils::StructuredLog()
        .Event("http_server_initialized")
        .Field("bind", http_config.bind)
        .Field("port", static_cast<uint64_t>(http_config.port))
        .Info();
  }

  return {};
}

std::unordered_map<std::string, server::TableContext*> ServerOrchestrator::BuildTableContextPointerMap() {
  std::unordered_map<std::string, server::TableContext*> result;
  for (auto& [key, ctx] : table_contexts_) {
    if (ctx == nullptr) {
      continue;
    }
    result[key] = ctx.get();
  }
  return result;
}

void ServerOrchestrator::RegisterRuntimeCallbacks() {
  if (!tcp_server_) {
    return;
  }

  auto* variable_manager = tcp_server_->GetVariableManager();
  if (variable_manager == nullptr) {
    return;
  }

  if (auto* rate_limiter = tcp_server_->GetRateLimiter(); rate_limiter != nullptr) {
    variable_manager->SetRateLimiterCallback([rate_limiter](bool enabled, size_t capacity, size_t refill_rate) {
      rate_limiter->UpdateParameters(capacity, refill_rate);
      rate_limiter->SetEnabled(enabled);
    });
    mygram::utils::StructuredLog().Event("rate_limiter_callback_registered").Info();
  }

  // SET cache.enabled reaches the cache through the CacheManager the server
  // lifecycle already handed the variable manager; a second toggle path here
  // would answer the same failure with a different error code.

  auto* http_server = http_server_.get();
  variable_manager->AddApiConfigCallback([http_server](int default_limit, int max_query_length) {
    if (http_server != nullptr) {
      http_server->UpdateApiConfig(default_limit, max_query_length);
    }
  });
  mygram::utils::StructuredLog().Event("api_config_callback_registered").Info();
}

}  // namespace mygramdb::app
