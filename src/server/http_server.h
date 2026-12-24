/**
 * @file http_server.h
 * @brief HTTP server for JSON API
 */

#pragma once

// Fix for httplib missing NI_MAXHOST on some platforms
#ifndef NI_MAXHOST
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage) - Required for compatibility with httplib C API
#define NI_MAXHOST 1025
#endif

#include <httplib.h>

#include <array>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/denial_log_limiter.h"
#include "server/rate_limiter.h"
#include "server/readiness.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/statistics_service.h"
#include "storage/document_store.h"
#include "utils/constants.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/network_utils.h"

namespace mygramdb::mysql {
class IBinlogReader;
}  // namespace mygramdb::mysql

namespace mygramdb::cache {
class CacheManager;
}  // namespace mygramdb::cache

namespace mygramdb::server {

// HTTP server configuration defaults
namespace defaults {
constexpr size_t kHttpDefaultMaxBodyBytes = 16 * mygram::constants::kBytesPerMegabyte;  // 16 MiB
}  // namespace defaults

/**
 * @brief HTTP server configuration
 */
struct HttpServerConfig {
  std::string bind = "127.0.0.1";
  int port = config::defaults::kHttpPort;
  int max_connections = config::ApiConfig::kDefaultMaxConnections;
  std::vector<std::string> trusted_proxies;
  int read_timeout_sec = config::defaults::kHttpTimeoutSec;
  int write_timeout_sec = config::defaults::kHttpTimeoutSec;
  bool enable_cors = false;
  std::string cors_allow_origin;
  std::vector<std::string> allow_cidrs;

  /**
   * @brief Maximum HTTP request body size in bytes.
   *
   * cpp-httplib rejects bodies larger than this with HTTP 413 (Payload Too
   * Large) before invoking any handler. Default: 16 MiB. Source of truth is
   * `config::ApiConfig::http::max_body_bytes`.
   *
   * 0 means no limit. That sentinel has to survive `FromConfig`: the config
   * layer already substitutes the 16 MiB default for an absent key, so an
   * explicit 0 arriving here is a deliberate choice and not "unset".
   */
  size_t max_body_bytes = defaults::kHttpDefaultMaxBodyBytes;

  /**
   * @brief Create HttpServerConfig from application Config
   *
   * @param cfg Application configuration
   * @return Populated HttpServerConfig
   */
  static HttpServerConfig FromConfig(const config::Config& cfg) {
    HttpServerConfig hc;
    hc.bind = cfg.api.http.bind;
    hc.port = cfg.api.http.port;
    hc.max_connections = cfg.api.http.max_connections;
    hc.trusted_proxies = cfg.api.http.trusted_proxies;
    hc.enable_cors = cfg.api.http.enable_cors;
    hc.cors_allow_origin = cfg.api.http.cors_allow_origin;
    hc.allow_cidrs = cfg.network.allow_cidrs;
    // Carried through as-is, 0 included: the configuration layer has already
    // applied the 16 MiB default for an absent key, so treating 0 as "unset"
    // here would make the documented no-limit sentinel unreachable. A negative
    // value cannot pass schema validation; keep the struct default rather than
    // wrapping it into an enormous size_t.
    if (cfg.api.http.max_body_bytes >= 0) {
      hc.max_body_bytes = static_cast<size_t>(cfg.api.http.max_body_bytes);
    }
    // 0 / negative timeouts are nonsensical (cpp-httplib would never time out
    // or behave undefined). Treat them as "not configured" and keep the
    // struct default so an operator can opt out by simply omitting the key.
    if (cfg.api.http.read_timeout_sec > 0) {
      hc.read_timeout_sec = cfg.api.http.read_timeout_sec;
    }
    if (cfg.api.http.write_timeout_sec > 0) {
      hc.write_timeout_sec = cfg.api.http.write_timeout_sec;
    }
    return hc;
  }
};

// Forward declaration for TableContext
struct TableContext;
class SyncOperationManager;
class ThreadPool;

/**
 * @brief HTTP server for JSON API
 *
 * Provides RESTful JSON API (the route table is `Routes()`; `spec/http-routes.md` is the authority):
 * - POST /tables/{identity}/search - Full-text search
 * - POST /tables/{identity}/count - Match count
 * - POST /tables/{identity}/facet - Facet counts
 * - GET /tables/{identity}/{primary_key} - Get document by primary key
 * - GET /info - Server information
 * - GET /config - Configuration summary
 * - GET /metrics - Prometheus metrics
 * - GET /replication/status - Replication status
 * - GET /health, /health/live, /health/ready, /health/detail - Health probes
 * - POST /optimize - Run index optimization
 */
class HttpServer {
 public:
  using OptimizeCallback = std::function<std::string(const std::string& table)>;

  /**
   * @brief Construct HTTP server
   * @param config Server configuration
   * @param table_contexts Map of table name to TableContext pointer
   * @param full_config Full application configuration
   * @param binlog_reader Optional BinlogReader for replication status
   * @param cache_manager Optional CacheManager for cache statistics
   * @param loading Reference to loading flag (shared with TcpServer)
   * @param tcp_stats Optional pointer to TCP server's ServerStats (for /info and /metrics)
   * @param rate_limiter Optional shared rate limiter. When non-null, this
   *                     instance MUST be the same one used by TcpServer so a
   *                     single client's quota applies across protocols. When
   *                     null, HttpServer creates its own from `full_config`
   *                     for backward compatibility with tests.
   */
  HttpServer(HttpServerConfig config, std::unordered_map<std::string, TableContext*> table_contexts,
             const config::Config* full_config = nullptr, mysql::IBinlogReader* binlog_reader = nullptr,
             cache::CacheManager* cache_manager = nullptr, std::atomic<bool>* loading = nullptr,
             ServerStats* tcp_stats = nullptr, std::shared_ptr<RateLimiter> rate_limiter = nullptr,
             std::atomic<bool>* replication_paused_for_dump = nullptr, SyncOperationManager* sync_manager = nullptr,
             std::function<bool(const std::string&)> table_syncing_checker = {},
             std::function<bool()> any_syncing_checker = {}, InitialDataHooks initial_data = {},
             ThreadPool* thread_pool = nullptr);

  ~HttpServer();

  // Non-copyable and non-movable (manages server thread)
  HttpServer(const HttpServer&) = delete;
  HttpServer& operator=(const HttpServer&) = delete;
  HttpServer(HttpServer&&) = delete;
  HttpServer& operator=(HttpServer&&) = delete;

  /**
   * @brief Start server (non-blocking)
   * @return Expected<void, Error> - Success or error details
   */
  mygram::utils::Expected<void, mygram::utils::Error> Start();

  /**
   * @brief Stop server
   */
  void Stop();

  /// Shorten the total time a request body may take. Call before Start().
  void SetBodyReadLimitForTesting(std::chrono::milliseconds limit) { body_read_limit_ = limit; }

  void ForceRunningFalseForTesting() { running_.store(false, std::memory_order_release); }
  void ForceListenerExitForTesting() {
    if (server_) {
      server_->stop();
    }
  }
  void SetAfterStartingHookForTesting(std::function<void()> hook) {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    after_starting_hook_for_testing_ = std::move(hook);
  }

  /**
   * @brief Check if server is running
   */
  bool IsRunning() const { return running_; }

  /**
   * @brief Get server port
   */
  int GetPort() const { return config_.port; }

  /**
   * @brief Update API query limits after runtime SET.
   */
  void UpdateApiConfig(int default_limit, int max_query_length);

  /**
   * @brief Wire the shared TCP maintenance handler used by POST /optimize.
   *
   * Must be set before Start(). The callback receives an empty table name to
   * optimize every configured table.
   */
  void SetOptimizeCallback(OptimizeCallback callback) { optimize_callback_ = std::move(callback); }

  /**
   * @brief Every piece of state the TCP server owns and this surface shares.
   *
   * All of it is created or populated while the TCP server starts, which is
   * later than this server is constructed. Grouping it means there is exactly
   * one crossing point between the two surfaces: a component that both must
   * share is added as a field here and wired in TcpServer::AttachTo(), instead
   * of a new setter that every embedder has to remember to call.
   */
  struct SharedComponents {
    ServerStats* stats = nullptr;
    cache::CacheManager* cache_manager = nullptr;
    ThreadPool* thread_pool = nullptr;
    std::shared_ptr<RateLimiter> rate_limiter;
    std::atomic<bool>* dump_load_in_progress = nullptr;
    std::atomic<bool>* replication_paused_for_dump = nullptr;
    SyncOperationManager* sync_manager = nullptr;
    std::function<bool(const std::string&)> table_syncing_checker;
    std::function<bool()> any_syncing_checker;
    InitialDataHooks initial_data;
    OptimizeCallback optimize_callback;
  };

  /**
   * @brief Adopt the components their owner created while starting.
   *
   * Called by TcpServer::AttachTo() before Start(). Every field is assigned
   * unconditionally, so a shared component can never degrade into a privately
   * constructed substitute because the pointer happened to be null when this
   * server was built — a second rate limiter would give one client twice the
   * configured quota, and a null thread pool would pin the /metrics thread-pool
   * gauges to zero.
   */
  void AdoptSharedComponents(SharedComponents components);

  const cache::CacheManager* GetCacheManagerForTesting() const { return cache_manager_; }

  /**
   * @brief Render an `Error` into a response exactly as a rejected request does.
   *
   * Exposed so the two surfaces can be compared for the same `Error` object
   * without needing a route whose failure happens to carry a context string.
   */
  static void SendErrorForTesting(httplib::Response& res, int status_code, const mygram::utils::Error& error) {
    SendError(res, status_code, error);
  }
  /// The same, with the status chosen from the error code.
  static void SendErrorForTesting(httplib::Response& res, const mygram::utils::Error& error) { SendError(res, error); }

  /**
   * @brief Get total requests handled.
   *
   * Reads through the *effective* stats source: when a `tcp_stats` pointer was
   * supplied at construction (the embedded-server case driven by
   * ServerLifecycleManager), the count reflects unified TCP+HTTP traffic on
   * that shared instance. Otherwise the local `stats_` is used (the
   * standalone HttpServer mode used by unit tests).
   *
   * This prevents the embedded server from querying the inactive local
   * counter after `RecordRequest()` has routed increments to shared TCP
   * statistics.
   */
  uint64_t GetTotalRequests() const { return GetEffectiveStats().GetTotalRequests(); }

  /**
   * @brief Get server statistics (effective source).
   *
   * Returns the same instance that `RecordRequest()` increments — the
   * injected `tcp_stats_` when present, otherwise the local `stats_`.
   * Callers that need to assert on the standalone HTTP-only counters can
   * still inject a private ServerStats and inspect it directly; this
   * accessor never returns the dead local instance when a shared one is
   * configured.
   */
  const ServerStats& GetStats() const { return GetEffectiveStats(); }

  /// Number of HTTP sockets admitted to the server, including requests queued
  /// for cpp-httplib workers.
  size_t GetActiveConnectionCount() const { return active_connections_.load(std::memory_order_acquire); }

  /**
   * @brief HTTP verb a route is registered under.
   */
  enum class RouteMethod : uint8_t { kGet, kPost };

  /**
   * @brief One registered HTTP route.
   *
   * `pattern` is passed verbatim to cpp-httplib, which treats it as a regular
   * expression when it contains capture groups.
   */
  struct RouteDescriptor {
    RouteMethod method;        ///< Verb the route is registered under.
    std::string_view pattern;  ///< Path or path regex, as registered.
    /// True when `SetupRoutes`' shared wrapper requires api.admin_token before
    /// dispatching the handler. The gate lives only in that wrapper; no handler
    /// enforces it. `HandleHealthReady` and `HandleHealthDetail` do read the
    /// credential, but to decide which replication fields to expose, not to
    /// admit the request.
    bool requires_admin_token;
    /**
     * @brief True when a request on this route belongs in `total_requests`.
     *
     * The orchestrator probes are excluded: they are polled at a frequency that
     * has nothing to do with application traffic and would distort the QPS view.
     * The pre-routing denial branches read this so a probe is accounted the same
     * way whether it is served or rejected.
     */
    bool counts_requests;
    /**
     * @brief True when a request on this route consumes a rate-limit token.
     *
     * The constant-cost probes opt out: a `429` on a liveness or readiness probe
     * reads as a dead process to whatever is polling it, so unrelated traffic
     * sharing the bucket could take a healthy server out of rotation. They stay
     * bounded by `network.allow_cidrs`, by `api.http.max_connections`, and by
     * doing no index or document work per request.
     */
    bool rate_limited;
    /**
     * @brief True when this route is dispatched by hand from
     * SetupAccessControl's pre-routing handler instead of via `pattern`
     * registered with cpp-httplib.
     *
     * Only the trailing `/tables/{identity}/{primary_key}` GET route sets
     * this: its primary-key segment must stay greedy (it may itself contain
     * `/`, for URL-like or hierarchical keys), which neither of cpp-httplib's
     * matchers can express without falling back to `std::regex`, and
     * `std::regex`-backed routes refuse any request whose decoded path
     * exceeds `CPPHTTPLIB_REGEX_ROUTE_PATH_MAX_LENGTH` (256 bytes) --
     * well inside the 8192-byte URI limit this route must honor. `pattern`
     * is kept as the same shape this route has always matched, purely for
     * `SetupRoutes()`'s admin-token gate and for surface description; it is
     * never handed to cpp-httplib for this entry.
     */
    bool manually_routed;
    void (HttpServer::*handler)(const httplib::Request&, httplib::Response&);  ///< Member handler.
  };

  /// Number of routes the server registers.
  static constexpr size_t kRouteCount = 13;

  /**
   * @brief The route table, in registration order.
   *
   * cpp-httplib matches routes in registration order, so the order here is
   * behavioural: the trailing `/tables/{identity}/{primary_key}` pattern would
   * shadow the more specific `/tables/{identity}/search` style routes if it
   * came first. SetupRoutes() and any surface description both read this
   * table, so neither can describe a route the server does not register --
   * except the one entry marked `manually_routed`, which SetupRoutes() skips
   * registering with cpp-httplib and SetupAccessControl() dispatches by hand
   * instead (see `RouteDescriptor::manually_routed`).
   */
  static const std::array<RouteDescriptor, kRouteCount>& Routes();

 private:
  /**
   * @brief Find the descriptor for a fixed-path route, before cpp-httplib matches.
   *
   * Only exact-literal patterns can be resolved this way, which is enough for
   * the pre-routing handler: every route that opts out of request accounting or
   * of the rate limiter is registered under a literal path. Returns nullptr for
   * a regex route or an unrecognised path.
   */
  static const RouteDescriptor* FindLiteralRoute(const std::string& method, const std::string& path);

  /**
   * @brief Find the one route entry marked `manually_routed`.
   *
   * Used by SetupAccessControl() to dispatch the trailing GET route after
   * hand-parsing its shape out of the request path.
   */
  static const RouteDescriptor* FindManuallyRoutedGetRoute();

  /**
   * @brief Collect the state the readiness verdict is computed from.
   *
   * The single point at which this surface reads its replication, sync, dump
   * and initial-data handles; every health route classifies the result rather
   * than re-reading them.
   */
  ReadinessInputs CurrentReadinessInputs() const;

  HttpServerConfig config_;
  // Uses std::unordered_map (not absl::flat_hash_map) to match the
  // std::unordered_map<> parameter type used by ResponseFormatter and
  // StatisticsService. The HTTP handler's table lookup frequency is low
  // enough that the difference is negligible.
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::atomic<int> default_limit_{config::defaults::kDefaultLimit};
  std::atomic<size_t> max_query_length_{0};  // Configured max query length limit

  enum class LifecycleState : uint8_t { kStopped, kStarting, kRunning, kStopping };

  // lifecycle_state_ is canonical and is only accessed under lifecycle_mutex_.
  // running_ is an observer-only mirror for lock-free health checks.
  std::atomic<bool> running_{false};
  std::mutex lifecycle_mutex_;
  std::condition_variable lifecycle_cv_;
  LifecycleState lifecycle_state_{LifecycleState::kStopped};
  // Unlike !running_, false while the server starts and already accepts.
  std::atomic<bool> stopping_{false};
  // Total time for one request body; the TCP surface gives a first request the same.
  std::chrono::milliseconds body_read_limit_{std::chrono::seconds(60)};
  uint64_t stop_completion_epoch_{0};  ///< Monotonic ticket; waiters must not depend on transient kStopped state
  std::function<void()> after_starting_hook_for_testing_;
  std::chrono::steady_clock::time_point start_time_{std::chrono::steady_clock::now()};

  // Statistics
  ServerStats stats_;
  std::atomic<size_t> active_connections_{0};

  std::unique_ptr<httplib::Server> server_;
  std::unique_ptr<std::thread> server_thread_;
  // Progress of server_thread_. It serves once its workers exist, which is later than httplib's is_running().
  enum class ListenerState : uint8_t { kStarting, kServing, kEnded };
  std::atomic<ListenerState> listener_state_{ListenerState::kEnded};

  const config::Config* full_config_;

  mysql::IBinlogReader* binlog_reader_;

  cache::CacheManager* cache_manager_;
  // Rate limiter is held as shared_ptr so the same instance can be co-owned
  // by TcpServer and HttpServer. A single client's quota MUST apply across
  // protocols; two independent limiters give the client effectively 2x the
  // configured limit. An embedded server receives the TCP server's instance
  // through AdoptSharedComponents(); a standalone one builds its own in
  // Start() from `full_config_->api.rate_limiting`.
  std::shared_ptr<RateLimiter> rate_limiter_;
  /// True once AdoptSharedComponents() has run, i.e. this surface belongs to a
  /// TcpServer. Start() only builds a private rate limiter when it is false.
  bool components_adopted_ = false;
  std::vector<mygram::utils::CIDR> parsed_allow_cidrs_;
  DenialLogLimiter denial_log_limiter_;
  DenialLogLimiter connection_limit_log_limiter_;
  std::atomic<bool>* loading_;  // Shared loading flag (owned by TcpServer)
  ServerStats* tcp_stats_;      // Pointer to TCP server's statistics (for /info and /metrics)
  std::atomic<bool>* replication_paused_for_dump_ = nullptr;
  ThreadPool* thread_pool_ = nullptr;
  SyncOperationManager* sync_manager_ = nullptr;
  std::function<bool(const std::string&)> table_syncing_checker_;
  std::function<bool()> any_syncing_checker_;
  InitialDataHooks initial_data_;
  OptimizeCallback optimize_callback_;

  /**
   * @brief Give a standalone server its own rate limiter.
   *
   * Only reached when no TcpServer attached one: an HttpServer constructed on
   * its own still has to enforce `api.rate_limiting`. Deciding this at Start()
   * rather than at construction keeps the embedded path free of a throwaway
   * limiter and makes the standalone case visible in the startup log.
   */
  void EnsureStandaloneRateLimiter();

  /**
   * @brief Setup routes
   */
  void SetupRoutes();

  /**
   * @brief Read a request body, bounded in total time and by Stop().
   *
   * The read timeout only bounds the gap between two reads.
   *
   * @return false when the body was not read whole; cpp-httplib has then set the
   *         status of @p reader's response (400, or 413 for an oversize body).
   */
  bool ReadRequestBody(const httplib::Request& req, const httplib::ContentReader& reader, std::string& body) const;

  /**
   * @brief Run a route's admin-token gate, then dispatch to its handler.
   *
   * Shared by `SetupRoutes()`'s per-pattern cpp-httplib wrapper and
   * `SetupAccessControl()`'s manual dispatch of the `manually_routed` GET
   * route, so both paths enforce the same gate the same way.
   */
  void InvokeRoute(const RouteDescriptor& route, const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Setup CIDR-based access control
   */
  void SetupAccessControl();

  /**
   * @brief Count and log one request refused by `network.allow_cidrs`.
   *
   * Shared by the accepted-socket gate and the pre-routing handler so both
   * refusal points are observable the same way.
   */
  void RecordAclDenial(const std::string& client_ip);

  /** Count one connection refused at `api.http.max_connections` and log it at a bounded rate. */
  void RecordConnectionLimitDenial(size_t active_connections, size_t max_connections);

  /** True when `api.admin_token` is set and therefore has to be presented. */
  bool AdminTokenConfigured() const;

  /**
   * @brief Decide whether a request may see administrative state.
   *
   * True when no token is configured (the surface is open by configuration) or
   * when the request carries a matching `Authorization: Bearer` value. The
   * token is compared in constant time.
   */
  bool AdminCredentialsAccepted(const httplib::Request& req) const;

  /** @brief A parsed query bound to its table, ready for the search pipeline. */
  struct PreparedHttpQuery {
    std::shared_lock<mygram::utils::WriterTurnMutex> generation_lock;
    TableContext* table_ctx = nullptr;
    query::Query query;
  };

  /** @brief An available table, read-locked for the rest of the request. */
  struct LockedHttpTable {
    std::shared_lock<mygram::utils::WriterTurnMutex> generation_lock;
    TableContext* table_ctx = nullptr;
    std::string table_key;
  };

  /**
   * @brief Resolution result for a request-bound table context.
   *
   * On success `table_ctx` is non-null and `error` is empty; on failure
   * `table_ctx` is null and `error` says why.
   */
  struct TableContextLookup {
    TableContext* table_ctx = nullptr;          ///< Non-null on success.
    std::string table_key;                      ///< Canonical table key on success.
    std::optional<mygram::utils::Error> error;  ///< Failure rendered through the shared HTTP status mapper.
  };

  /**
   * @brief Validate a URL-bound table name and resolve its TableContext.
   *
   * The single place HandleSearch, HandleCount and HandleGet resolve a table,
   * so under one configuration all three answer a given name the same way. The
   * answer is configuration-dependent: step 1 rejects a bare name that step 2
   * would otherwise resolve. No character set is imposed on the name, as on TCP. In order:
   *   1. `config::RequiresQualifiedTableReferences` — reject a bare name when
   *      the configuration spans two or more databases.
   *   2. `ResolveTableKey` — resolve a possibly bare identity to its canonical
   *      qualified key.
   *   3. `table_contexts_.find` — ensure the table exists.
   *   4. Non-null `index` and `doc_store` — defensive against partially
   *      initialised contexts.
   *
   * @param table_name URL-extracted table identity (qualified or bare).
   * @return The table context and canonical key, or the error to answer with.
   */
  TableContextLookup ResolveHttpTableContext(const std::string& table_name);

  /**
   * @brief Send HTTP 503 when the resolved table is synchronizing or has no initial data yet.
   *
   * Runs after the loading check and ResolveHttpTableContext(), matching the TCP
   * order: loading, table resolution, synchronization, initial data.
   *
   * @param table_key Key returned by ResolveHttpTableContext().
   * @param res Response that receives the error.
   * @return True when a response was sent.
   */
  bool RejectIfTableUnavailable(const std::string& table_key, httplib::Response& res) const;

  /** Check the Content-Type and parse the JSON body, sending the error on failure. */
  static std::optional<nlohmann::json> ParseHttpJsonRequest(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Resolve and lock the table a read names.
   *
   * Refuses in the TCP order: loading, table resolution, synchronizing, initial data.
   *
   * @param table_name Qualified or bare name as the client sent it.
   * @param res Response that receives the error.
   * @return The locked table, or std::nullopt when a response was sent.
   */
  std::optional<LockedHttpTable> AcquireHttpTable(const std::string& table_name, httplib::Response& res);

  /** Count a parsed query, then bind it to the table it names. The error is sent on failure. */
  std::optional<PreparedHttpQuery> BindHttpQuery(query::Query parsed_query, httplib::Response& res);

  /** Apply shared pagination, filter, ranked-option, and length validation. */
  bool ApplyHttpQueryOptions(const nlohmann::json& body, httplib::Response& res, query::Query& parsed_query,
                             bool apply_pagination, bool apply_ranked_options);

  /** Reject a present q that holds control characters or nothing but whitespace. */
  bool ValidateHttpQueryText(const std::string& query_text, httplib::Response& res) const;

  /**
   * @brief Run the shared HandleSearch/HandleCount preamble.
   *
   * Parses and validates the JSON body into a query, counts the command, then
   * resolves the table through BindHttpQuery(). On failure, sends an
   * appropriately-coded HTTP error response and returns std::nullopt; the
   * caller should return immediately.
   *
   * @param req         HTTP request (path matches and JSON body).
   * @param res         HTTP response (populated on error).
   * @param command     Parser command verb ("SEARCH" or "COUNT").
   * @param apply_pagination If true, propagate `limit`/`offset` from the JSON
   *                    body into the parser query string and apply the
   *                    configured default limit when none was supplied.
   * @return Prepared query on success, std::nullopt on failure (response
   *         already populated).
   */
  std::optional<PreparedHttpQuery> PrepareHttpSearchQuery(const httplib::Request& req, httplib::Response& res,
                                                          const std::string& command, bool apply_pagination);

  /**
   * @brief Run the shared preamble for POST /{table}/facet.
   */
  std::optional<PreparedHttpQuery> PrepareHttpFacetQuery(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle POST /{table}/search
   */
  void HandleSearch(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle POST /{table}/count
   */
  void HandleCount(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle POST /{table}/facet
   */
  void HandleFacet(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /{table}/:primary_key
   *
   * The primary key is everything after the table segment, so a key containing
   * `/` is reachable: cpp-httplib decodes `%2F` before routing and the route's
   * key group is greedy.
   */
  void HandleGet(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /info
   */
  void HandleInfo(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /health (legacy endpoint)
   */
  void HandleHealth(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /health/live (liveness probe)
   */
  void HandleHealthLive(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /health/ready (readiness probe)
   */
  void HandleHealthReady(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /health/detail (detailed health status)
   */
  void HandleHealthDetail(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /config
   */
  void HandleConfig(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /replication/status
   */
  void HandleReplicationStatus(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle POST /optimize.
   */
  void HandleOptimize(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Handle GET /metrics (Prometheus format)
   */
  void HandleMetrics(const httplib::Request& req, httplib::Response& res);

  /**
   * @brief Increment the request counter on the effective stats instance.
   *
   * When a TCP server's ServerStats has been provided (`tcp_stats_`), the
   * counter is incremented there so /info and /metrics report unified
   * cross-protocol totals. Otherwise the HTTP-only `stats_` is used.
   */
  void RecordRequest() { (tcp_stats_ != nullptr ? tcp_stats_ : &stats_)->IncrementRequests(); }

  /**
   * @brief Increment a command counter on the effective stats instance.
   */
  void RecordCommand(query::QueryType type) { GetEffectiveStats().IncrementCommand(type); }

  /**
   * @brief Resolve the effective stats source (shared TCP stats or local).
   *
   * Centralises the "tcp_stats_ if non-null else stats_" choice that
   * RecordRequest() and the public GetStats()/GetTotalRequests() accessors
   * make. Keeps the three call sites in lockstep so an /info request never
   * observes a stats source different from the one RecordRequest() updated.
   */
  const ServerStats& GetEffectiveStats() const { return tcp_stats_ != nullptr ? *tcp_stats_ : stats_; }
  ServerStats& GetEffectiveStats() { return tcp_stats_ != nullptr ? *tcp_stats_ : stats_; }

  /**
   * @brief Send JSON response
   */
  static void SendJson(httplib::Response& res, int status_code, const nlohmann::json& body);

  /** Map an Error to its HTTP status and render it. */
  static void SendError(httplib::Response& res, const mygram::utils::Error& error);

  /**
   * @brief Send an error response built from an `Error` object.
   *
   * The body carries the message plus the error's context, rendered by
   * `ResponseFormatter::FormatErrorMessage` — the same helper the TCP frame
   * uses — so one `Error` names the same cause on both surfaces.
   */
  static void SendError(httplib::Response& res, int status_code, const mygram::utils::Error& error);

  /**
   * @brief CORS middleware
   */
  void SetupCors();
};

}  // namespace mygramdb::server
