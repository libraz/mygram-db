/**
 * @file http_server.cpp
 * @brief HTTP server implementation
 */

#include "server/http_server.h"

#include <arpa/inet.h>
#include <netinet/in.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <iterator>
#include <limits>
#include <nlohmann/json.hpp>
#include <string_view>

#include "cache/cache_manager.h"
#include "config/config.h"
#include "query/query_parser.h"
#include "server/http_request_utils.h"
#include "server/log_field_names.h"
#include "server/protocol_constants.h"
#include "server/readiness.h"
#include "server/response_formatter.h"
#include "server/socket_utils.h"
#include "server/statistics_service.h"
#include "server/tcp_server.h"  // For TableContext definition
#include "storage/document_store.h"
#include "utils/memory_utils.h"
#include "utils/network_utils.h"
#include "utils/numeric_parse.h"
#include "utils/roaring_bitmap_ptr.h"
#include "utils/secure_compare.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"
#include "version.h"

#ifdef USE_MYSQL
#include "server/sync_operation_manager.h"
#endif

// Fix for httplib missing NI_MAXHOST on some platforms
#ifndef NI_MAXHOST
#define NI_MAXHOST 1025
#endif

#include "mysql/binlog_reader_interface.h"

using json = nlohmann::json;

namespace mygramdb::server {

namespace {
constexpr auto kHttpServerReadyTimeout = std::chrono::seconds(5);

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

// cpp-httplib owns the accept loop and does not expose an accept callback. Its
// public TaskQueue seam is nevertheless exactly where a freshly accepted
// socket is handed off. Reserve a slot before enqueueing and release it only
// after process_and_close_socket() returns; this covers both queued and active
// sockets, including clients that never finish an HTTP request.
class CappedHttpTaskQueue final : public httplib::TaskQueue {
 public:
  CappedHttpTaskQueue(size_t max_connections, std::atomic<size_t>* active_connections)
      : max_connections_(max_connections),
        active_connections_(active_connections),
        delegate_(
            std::make_unique<httplib::ThreadPool>(CPPHTTPLIB_THREAD_POOL_COUNT, CPPHTTPLIB_THREAD_POOL_MAX_COUNT)) {}

  bool enqueue(std::function<void()> task) override {
    size_t active = active_connections_->load(std::memory_order_acquire);
    while (active < max_connections_) {
      if (active_connections_->compare_exchange_weak(active, active + 1, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
        const bool queued =
            delegate_->enqueue([active_connections = active_connections_, task = std::move(task)]() mutable {
              struct ReleaseSlot {
                std::atomic<size_t>* active_connections;
                ~ReleaseSlot() { active_connections->fetch_sub(1, std::memory_order_acq_rel); }
              } release{active_connections};
              task();
            });
        if (!queued) {
          active_connections_->fetch_sub(1, std::memory_order_acq_rel);
        }
        return queued;
      }
    }
    return false;
  }

  void shutdown() override { delegate_->shutdown(); }
  void on_idle() override { delegate_->on_idle(); }

 private:
  size_t max_connections_;
  std::atomic<size_t>* active_connections_;
  std::unique_ptr<httplib::TaskQueue> delegate_;
};

/// @brief Whether the request announces a body whose coding is not identity.
/// No content coding is supported, so such a body could never be read as JSON.
bool HasEncodedBody(const httplib::Request& req) {
  if (!req.has_header("Transfer-Encoding") && req.get_header_value_u64("Content-Length") == 0) {
    return false;
  }
  const auto codings = req.headers.equal_range("Content-Encoding");
  return std::any_of(codings.first, codings.second, [](const auto& header) {
    return !mygram::utils::EqualsAsciiCaseInsensitive(header.second, "identity");
  });
}

/// @brief Canonicalize each trusted-proxy entry and add its IPv4-mapped-IPv6
/// form when it is an IPv4 address.
///
/// cpp-httplib's set_trusted_proxies matches the peer address string from
/// getnameinfo(NI_NUMERICHOST) by exact string equality, which always
/// renders the lowercase, compressed form. Config validation only checks
/// that an entry is *some* numeric IP (accepting uppercase hex digits or an
/// uncompressed IPv6 literal), so a non-canonical entry would silently never
/// match. A dual-stack listener (api.http.bind "::") also presents an IPv4
/// peer as "::ffff:a.b.c.d", which never equals a plain "a.b.c.d" entry
/// unless that form is registered too.
std::vector<std::string> ExpandTrustedProxiesForDualStack(const std::vector<std::string>& configured) {
  std::vector<std::string> expanded;
  expanded.reserve(configured.size() * 2);
  for (const auto& proxy : configured) {
    if (auto ipv4 = mygram::utils::ParseIPv4(proxy); ipv4.has_value()) {
      const std::string canonical = mygram::utils::IPv4ToString(*ipv4);
      expanded.push_back(canonical);
      expanded.push_back("::ffff:" + canonical);
      continue;
    }

    struct in6_addr ipv6_addr = {};
    if (inet_pton(AF_INET6, proxy.c_str(), &ipv6_addr) == 1) {
      // NOLINTBEGIN(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays,cppcoreguidelines-pro-bounds-array-to-pointer-decay)
      char canonical[INET6_ADDRSTRLEN];
      if (inet_ntop(AF_INET6, &ipv6_addr, canonical, sizeof(canonical)) != nullptr) {
        expanded.emplace_back(canonical);
        continue;
      }
      // NOLINTEND(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays,cppcoreguidelines-pro-bounds-array-to-pointer-decay)
    }

    // Config validation already rejects a non-numeric entry, so this is
    // unreachable in practice; keep the original text rather than drop it.
    expanded.push_back(proxy);
  }
  return expanded;
}

int HttpStatusForError(const Error& error) {
  switch (error.code()) {
    case ErrorCode::kIndexDocumentNotFound:
    case ErrorCode::kTableNotFound:
    case ErrorCode::kNotFound:
      return kHttpNotFound;
    case ErrorCode::kInternalError:
      return kHttpInternalServerError;
    case ErrorCode::kPermissionDenied:
      return kHttpForbidden;
    case ErrorCode::kServerInitMissingDependency:
    case ErrorCode::kServerShuttingDown:
    case ErrorCode::kServerLoading:
    case ErrorCode::kServerNotReady:
    case ErrorCode::kServerBusy:
      return kHttpServiceUnavailable;
    case ErrorCode::kInvalidArgument:
    case ErrorCode::kNotImplemented:
      return kHttpBadRequest;
    default:
      break;
  }

  const auto numeric_code = static_cast<uint16_t>(error.code());
  if ((numeric_code >= 3000 && numeric_code <= 3999) || (numeric_code >= 4000 && numeric_code <= 4999)) {
    return kHttpBadRequest;
  }
  return kHttpInternalServerError;
}

/// @brief Wall-clock seconds since the Unix epoch, as health bodies report it.
int64_t UnixTimestampSeconds() {
  return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

}  // namespace

using storage::DocId;

HttpServer::HttpServer(HttpServerConfig config, std::unordered_map<std::string, TableContext*> table_contexts,
                       const config::Config* full_config, mysql::IBinlogReader* binlog_reader,
                       cache::CacheManager* cache_manager, std::atomic<bool>* loading, ServerStats* tcp_stats,
                       std::shared_ptr<RateLimiter> rate_limiter, std::atomic<bool>* replication_paused_for_dump,
                       SyncOperationManager* sync_manager,
                       std::function<bool(const std::string&)> table_syncing_checker,
                       std::function<bool()> any_syncing_checker, InitialDataHooks initial_data,
                       ThreadPool* thread_pool)
    : config_(std::move(config)),
      table_contexts_(std::move(table_contexts)),
      full_config_(full_config),
      binlog_reader_(binlog_reader),
      cache_manager_(cache_manager),
      rate_limiter_(std::move(rate_limiter)),
      loading_(loading),
      tcp_stats_(tcp_stats),
      replication_paused_for_dump_(replication_paused_for_dump),
      thread_pool_(thread_pool),
      sync_manager_(sync_manager),
      table_syncing_checker_(std::move(table_syncing_checker)),
      any_syncing_checker_(std::move(any_syncing_checker)),
      initial_data_(std::move(initial_data)) {
  parsed_allow_cidrs_ = mygram::utils::ParseAllowCidrs(config_.allow_cidrs);

  if (full_config_ != nullptr) {
    const auto configured_limit = full_config_->api.max_query_length;
    default_limit_.store(full_config_->api.default_limit, std::memory_order_release);
    max_query_length_.store(configured_limit <= 0 ? 0 : static_cast<size_t>(configured_limit),
                            std::memory_order_release);
  }

  server_ = std::make_unique<httplib::Server>();

  // cpp-httplib's default socket options set SO_REUSEPORT wherever the platform
  // defines it, which lets a second process bind this port while the first is
  // still serving. The port then stops identifying one dataset: on Linux the
  // kernel divides incoming connections between two instances that each hold
  // their own index, and on macOS the later binder takes the whole HTTP surface
  // while the earlier one keeps its listener and silently receives nothing.
  // The TCP acceptor sets SO_REUSEADDR alone, and it is the normative surface,
  // so match it here -- a second instance has to fail to bind rather than
  // shadow the first. Setting the option is best-effort by the SocketOptions
  // contract (it cannot report failure); a listener that ends up without
  // SO_REUSEADDR merely refuses to rebind while a previous socket lingers in
  // TIME_WAIT, which surfaces as the bind_to_port failure handled below.
  // `socket_t` is httplib's own alias and it declares it at global scope.
  server_->set_socket_options(
      [](socket_t sock) { socket_utils::TrySetSockOpt(sock, SOL_SOCKET, SO_REUSEADDR, 1, "SO_REUSEADDR"); });

  // Reject at the accepted-socket boundary rather than in a request handler:
  // an idle peer has not sent a request yet, but it already consumes an fd.
  // Config schema validation requires a positive value; clamp direct C++ API
  // callers as a defensive fallback.
  const size_t max_connections = static_cast<size_t>(std::max(config_.max_connections, 1));
  server_->new_task_queue = [max_connections, active_connections = &active_connections_]() {
    return new CappedHttpTaskQueue(max_connections, active_connections);
  };

  // cpp-httplib only substitutes req.remote_addr from X-Forwarded-For when
  // the direct TCP peer exactly matches this allowlist. ACL and shared rate
  // limiting below therefore receive the original client identity without
  // accepting spoofed forwarding headers from direct clients. Expanded so an
  // IPv4 entry is still honored on a dual-stack listener (see
  // ExpandTrustedProxiesForDualStack).
  server_->set_trusted_proxies(ExpandTrustedProxiesForDualStack(config_.trusted_proxies));

  // Set timeouts
  server_->set_read_timeout(config_.read_timeout_sec, 0);
  server_->set_write_timeout(config_.write_timeout_sec, 0);

  // Cap the maximum HTTP body size. cpp-httplib rejects oversize
  // POST bodies with 413 Payload Too Large before any handler runs, which
  // protects /search and /count from memory-exhaustion attacks via giant
  // JSON payloads. Default 16 MiB; configurable via api.http.max_body_bytes.
  //
  // 0 means no limit, and the call still has to happen: leaving the cap unset
  // does not lift it, it falls back to cpp-httplib's compiled-in ceiling, so
  // the request would keep getting a 413 the operator asked us not to send.
  server_->set_payload_max_length(config_.max_body_bytes > 0 ? config_.max_body_bytes
                                                             : std::numeric_limits<size_t>::max());

  // Setup network ACL before registering routes
  SetupAccessControl();

  // Setup routes
  SetupRoutes();

  // A missing origin must not silently become a wildcard. CORS is enabled
  // only when the caller explicitly configured an allow-origin value.
  if (config_.enable_cors && !config_.cors_allow_origin.empty()) {
    SetupCors();
  } else if (config_.enable_cors) {
    mygram::utils::StructuredLog().Event("http_cors_disabled_missing_allow_origin").Warn();
  }
}

HttpServer::~HttpServer() {
  Stop();
}

void HttpServer::AdoptSharedComponents(SharedComponents components) {
  tcp_stats_ = components.stats;
  cache_manager_ = components.cache_manager;
  thread_pool_ = components.thread_pool;
  rate_limiter_ = std::move(components.rate_limiter);
  loading_ = components.dump_load_in_progress;
  replication_paused_for_dump_ = components.replication_paused_for_dump;
  sync_manager_ = components.sync_manager;
  table_syncing_checker_ = std::move(components.table_syncing_checker);
  any_syncing_checker_ = std::move(components.any_syncing_checker);
  initial_data_ = std::move(components.initial_data);
  optimize_callback_ = std::move(components.optimize_callback);
  components_adopted_ = true;
}

void HttpServer::EnsureStandaloneRateLimiter() {
  if (components_adopted_ || rate_limiter_ || full_config_ == nullptr || !full_config_->api.rate_limiting.enable) {
    return;
  }
  rate_limiter_ = std::make_shared<RateLimiter>(static_cast<size_t>(full_config_->api.rate_limiting.capacity),
                                                static_cast<size_t>(full_config_->api.rate_limiting.refill_rate),
                                                static_cast<size_t>(full_config_->api.rate_limiting.max_clients));
  mygram::utils::StructuredLog()
      .Event("http_standalone_rate_limiter_initialized")
      .Field("capacity", static_cast<uint64_t>(full_config_->api.rate_limiting.capacity))
      .Field("refill_rate", static_cast<uint64_t>(full_config_->api.rate_limiting.refill_rate))
      .Field("max_clients", static_cast<uint64_t>(full_config_->api.rate_limiting.max_clients))
      .Info();
}

const std::array<HttpServer::RouteDescriptor, HttpServer::kRouteCount>& HttpServer::Routes() {
  using Method = RouteMethod;
  // In the `/tables/{identity}/...` patterns, {identity} is the qualified
  // `database.table` or a bare `table` (resolved in single-database
  // configurations). The pattern matches any non-slash characters to support
  // names with dashes, dots, or unicode.
  //
  // The trailing document-by-primary-key route lives under /tables/ so it
  // cannot shadow /info, /health/*, /config, /metrics or /replication/status,
  // but it does shadow the /tables/{identity}/search family and therefore
  // must stay last.
  //
  // Its primary-key group is greedy (`(.+)`) rather than slash-free. cpp-httplib
  // percent-decodes the target once, before routing, so a `%2F` in the key is
  // already a literal `/` by the time the pattern is applied; a slash-free group
  // would 404 every primary key that contains one — paths, URLs, hierarchical
  // SKUs — even though SEARCH returns those keys and TCP GET resolves them.
  // Greediness is safe here because no other GET route lives under /tables/.
  //
  // That same greediness is why this one route cannot use a `pattern` cpp-httplib
  // actually matches: PathParamsMatcher (the `:name` syntax used for the
  // search/count/facet routes below) captures only up to the next `/`, and a
  // `(.+)`-style capture forces RegexMatcher, which enforces
  // CPPHTTPLIB_REGEX_ROUTE_PATH_MAX_LENGTH (256 bytes) on the whole decoded
  // path. `manually_routed` (see the field's doc comment) routes it by hand
  // instead, so `pattern` here documents the shape without being registered.
  static const std::array<RouteDescriptor, kRouteCount> kRoutes = {{
      {Method::kPost, "/tables/:identity/search", false, true, true, false, &HttpServer::HandleSearch},
      {Method::kPost, "/tables/:identity/count", false, true, true, false, &HttpServer::HandleCount},
      {Method::kPost, "/tables/:identity/facet", false, true, true, false, &HttpServer::HandleFacet},
      {Method::kGet, "/info", false, true, true, false, &HttpServer::HandleInfo},
      {Method::kGet, "/health", false, false, false, false, &HttpServer::HandleHealth},
      {Method::kGet, "/health/live", false, false, false, false, &HttpServer::HandleHealthLive},
      {Method::kGet, "/health/ready", false, false, false, false, &HttpServer::HandleHealthReady},
      {Method::kGet, "/health/detail", false, false, true, false, &HttpServer::HandleHealthDetail},
      {Method::kGet, "/config", true, true, true, false, &HttpServer::HandleConfig},
      {Method::kGet, "/replication/status", true, true, true, false, &HttpServer::HandleReplicationStatus},
      {Method::kPost, "/optimize", true, true, true, false, &HttpServer::HandleOptimize},
      {Method::kGet, "/metrics", false, true, true, false, &HttpServer::HandleMetrics},
      {Method::kGet, R"(/tables/([^/]+)/(.+))", false, true, true, true, &HttpServer::HandleGet},
  }};
  return kRoutes;
}

const HttpServer::RouteDescriptor* HttpServer::FindLiteralRoute(const std::string& method, const std::string& path) {
  for (const auto& route : Routes()) {
    // cpp-httplib serves HEAD through the GET handler, so it takes the route's accounting too.
    const bool method_matches =
        (route.method == RouteMethod::kGet) ? (method == "GET" || method == "HEAD") : method == "POST";
    if (method_matches && route.pattern == path) {
      return &route;
    }
  }
  return nullptr;
}

const HttpServer::RouteDescriptor* HttpServer::FindManuallyRoutedGetRoute() {
  for (const auto& route : Routes()) {
    if (route.manually_routed) {
      return &route;
    }
  }
  return nullptr;
}

bool HttpServer::AdminTokenConfigured() const {
  return full_config_ != nullptr && !full_config_->api.admin_token.empty();
}

bool HttpServer::AdminCredentialsAccepted(const httplib::Request& req) const {
  if (!AdminTokenConfigured()) {
    // With no token configured the administrative surface is open by design,
    // exactly as RequestDispatcher treats administrative TCP commands.
    return true;
  }
  constexpr std::string_view kBearerPrefix = "Bearer ";
  const std::string authorization = req.get_header_value("Authorization");
  const bool has_bearer = authorization.size() >= kBearerPrefix.size() &&
                          std::string_view(authorization).substr(0, kBearerPrefix.size()) == kBearerPrefix;
  const std::string_view supplied =
      has_bearer ? std::string_view(authorization).substr(kBearerPrefix.size()) : std::string_view{};
  return has_bearer && mygram::utils::ConstantTimeEqual(supplied, full_config_->api.admin_token);
}

void HttpServer::InvokeRoute(const RouteDescriptor& route, const httplib::Request& req, httplib::Response& res) {
  // Credentials are checked here rather than inside each handler, so a
  // route cannot serve administrative state to an uncredentialed caller by
  // omitting a check of its own. The rejection happens before the handler
  // reads any state or assembles any body.
  if (route.requires_admin_token && !AdminCredentialsAccepted(req)) {
    RecordRequest();
    res.set_header("WWW-Authenticate", "Bearer");
    SendError(res, kHttpUnauthorized,
              MakeError(ErrorCode::kPermissionDenied, "Administrative endpoint requires a valid bearer token"));
    return;
  }
  // The one place a handler's exception is turned into a response, so every
  // route answers it in the JSON error shape.
  try {
    (this->*route.handler)(req, res);
  } catch (const std::exception& e) {
    mygram::utils::StructuredLog()
        .Event("http_handler_error")
        .Field("route", route.pattern)
        .Field("error", e.what())
        .Error();
    SendError(res, MakeError(ErrorCode::kInternalError, "Internal server error"));
  }
}

void HttpServer::SetupRoutes() {
  for (const auto& route : Routes()) {
    if (route.manually_routed) {
      // Dispatched by hand from SetupAccessControl() instead; see
      // RouteDescriptor::manually_routed.
      continue;
    }
    auto invoke = [this, route](const httplib::Request& req, httplib::Response& res) { InvokeRoute(route, req, res); };
    const std::string pattern(route.pattern);
    if (route.method == RouteMethod::kGet) {
      server_->Get(pattern, invoke);
    } else {
      server_->Post(pattern, invoke);
    }
  }
}

void HttpServer::RecordAclDenial(const std::string& client_ip) {
  GetEffectiveStats().IncrementRequestsDeniedAclHttp();
  const auto decision = denial_log_limiter_.Record("acl:" + client_ip);
  if (decision.should_log) {
    mygram::utils::StructuredLog()
        .Event("http_request_rejected_acl")
        .Field(log_fields::kFieldClientIp, client_ip)
        .Field("suppressed_since_last_log", decision.suppressed_count)
        .Warn();
  }
}

void HttpServer::SetupAccessControl() {
  server_->set_pre_routing_handler([this](const httplib::Request& req, httplib::Response& res) {
    // cpp-httplib's getnameinfo()-derived remote_addr can carry an IPv6
    // zone/scope suffix or the IPv4-mapped-IPv6 form; TCP's GetPeerIP never
    // does. Normalizing here keeps the ACL check and the rate-limit/logging
    // key below in agreement with what TCP would derive for the same peer
    // (see NormalizePeerAddress's doc comment).
    const std::string client_ip =
        req.remote_addr.empty() ? "unknown" : mygram::utils::NormalizePeerAddress(req.remote_addr);

    // The route table decides how a request is accounted and whether it is
    // subject to the shared quota. Only fixed-path routes can be identified
    // before cpp-httplib matches, which is exactly the set that opts out of
    // either; anything unrecognised is counted and rate limited.
    const RouteDescriptor* route = FindLiteralRoute(req.method, req.path);
    const bool counts_requests = route == nullptr || route->counts_requests;
    const bool rate_limited = route == nullptr || route->rate_limited;

    // Reject unauthorized peers before allocating or consuming a shared rate
    // bucket. ACL-denied traffic is already log-suppressed independently and
    // must not evict or exhaust quota state used by allowed clients.
    if (!mygram::utils::IsIPAllowed(client_ip, parsed_allow_cidrs_)) {
      if (counts_requests) {
        RecordRequest();
      }
      RecordAclDenial(client_ip);
      SendError(res, kHttpForbidden, MakeError(ErrorCode::kPermissionDenied, "Access denied by network.allow_cidrs"));
      return httplib::Server::HandlerResponse::Handled;
    }

    if (rate_limited && rate_limiter_ && !rate_limiter_->AllowRequest(client_ip)) {
      if (counts_requests) {
        RecordRequest();
      }
      GetEffectiveStats().IncrementRequestsDeniedRateLimitHttp();
      const auto decision = rate_limiter_->RecordDenialLog("http:" + client_ip);
      if (decision.should_log) {
        mygram::utils::StructuredLog()
            .Event("http_rate_limit_exceeded")
            .Field(log_fields::kFieldClientIp, client_ip)
            .Field("suppressed_since_last_log", decision.suppressed_count)
            .Warn();
      }
      SendError(res, kHttpTooManyRequests, MakeError(ErrorCode::kServerBusy, "Rate limit exceeded"));
      return httplib::Server::HandlerResponse::Handled;
    }

    // Refused here, before the body is read, because cpp-httplib would answer
    // some codings itself with an empty body and hand the others over undecoded.
    if (HasEncodedBody(req)) {
      if (counts_requests) {
        RecordRequest();
      }
      SendError(res, kHttpUnsupportedMediaType,
                MakeError(ErrorCode::kNetworkInvalidRequest, "Content-Encoding is not supported"));
      return httplib::Server::HandlerResponse::Handled;
    }

    // The trailing `/tables/{identity}/{primary_key}` GET route is not
    // registered with cpp-httplib (see RouteDescriptor::manually_routed);
    // dispatch it here by hand, after the same ACL/rate-limit gate every
    // other route just passed. Split on the first remaining '/' so identity
    // stops there and primary_key keeps any further '/' it contains.
    const bool is_get_or_head = req.method == "GET" || req.method == "HEAD";
    if (is_get_or_head && req.path.compare(0, kTablesPrefix.size(), kTablesPrefix) == 0) {
      const std::string_view rest = std::string_view(req.path).substr(kTablesPrefix.size());
      const auto slash = rest.find('/');
      // identity ([^/]+) and primary_key ((.+)) both require at least one
      // character, matching the quantifiers this route has always matched.
      if (slash != std::string_view::npos && slash > 0 && slash + 1 < rest.size()) {
        const RouteDescriptor* get_route = FindManuallyRoutedGetRoute();
        if (get_route != nullptr) {
          InvokeRoute(*get_route, req, res);
          return httplib::Server::HandlerResponse::Handled;
        }
      }
    }

    return httplib::Server::HandlerResponse::Unhandled;
  });
}

void HttpServer::SetupCors() {
  const std::string allow_origin = config_.cors_allow_origin;

  // CORS preflight. The post-routing handler below adds the origin here too.
  server_->Options(".*", [](const httplib::Request& /*req*/, httplib::Response& res) {
    res.set_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    res.set_header("Access-Control-Allow-Headers", "Content-Type, Authorization");
    res.status = kHttpNoContent;
  });

  // Add CORS headers to all responses
  server_->set_post_routing_handler([allow_origin](const httplib::Request& /*req*/, httplib::Response& res) {
    res.set_header("Access-Control-Allow-Origin", allow_origin);
  });
}

mygram::utils::Expected<void, mygram::utils::Error> HttpServer::Start() {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  EnsureStandaloneRateLimiter();

  std::unique_lock<std::mutex> lifecycle_lock(lifecycle_mutex_);
  lifecycle_cv_.wait(lifecycle_lock, [this]() { return lifecycle_state_ != LifecycleState::kStopping; });

  if (lifecycle_state_ == LifecycleState::kStarting || lifecycle_state_ == LifecycleState::kRunning) {
    auto error = MakeError(ErrorCode::kNetworkAlreadyRunning, "Server already running");
    mygram::utils::StructuredLog().Event("http_server_start_failed").FieldError(error).Error();
    return MakeUnexpected(error);
  }

  // An accept loop may have exited abnormally and published kStopped while
  // leaving its std::thread joinable. Reap that owner before assigning a new
  // thread object; overwriting a joinable std::thread terminates the process.
  if (server_thread_ && server_thread_->joinable()) {
    lifecycle_state_ = LifecycleState::kStopping;
    running_.store(false, std::memory_order_release);
    if (server_) {
      server_->stop();
    }
    auto stale_thread = std::move(server_thread_);
    lifecycle_lock.unlock();
    stale_thread->join();
    lifecycle_lock.lock();
    lifecycle_state_ = LifecycleState::kStopped;
    ++stop_completion_epoch_;
    lifecycle_cv_.notify_all();
  }

  lifecycle_state_ = LifecycleState::kStarting;
  running_.store(false, std::memory_order_release);
  if (after_starting_hook_for_testing_) {
    after_starting_hook_for_testing_();
  }

  mygram::utils::StructuredLog()
      .Event("http_server_starting")
      .Field("bind", config_.bind)
      .Field("port", static_cast<uint64_t>(config_.port))
      .Info();

  socket_utils::ReserveDescriptors(config_.max_connections, "api.http.max_connections");

  // Bind synchronously on the calling thread.
  //
  // The previous design spawned a worker thread that
  // called `bind_to_port` then signalled completion through a promise, with
  // the parent waiting on `start_future.wait_for(timeout)`. That introduced
  // a join-deadlock window: on `wait_for` timeout the parent called
  // `server_->stop()` (a no-op when the worker had not yet reached
  // `listen_after_bind`) and then `server_thread_->join()`, which could
  // block indefinitely if the worker was wedged inside `bind_to_port`. The
  // destructor's chained `Stop()` would then run `terminate()` from the
  // joinable-thread invariant.
  //
  // cpp-httplib exposes `bind_to_port` as a synchronous call: it just runs
  // the socket/bind/listen syscalls and returns. There is no benefit to
  // hopping into a worker for that step, and doing so synchronously
  // eliminates the timeout entirely. The worker thread only owns the
  // long-running `listen_after_bind` accept loop, which `Stop()`'s
  // `server_->stop()` reliably tears down via the documented
  // shutdown(svr_sock_) path.
  if (!server_->bind_to_port(config_.bind, config_.port)) {
    std::string error_msg = "Failed to bind to " + config_.bind + ":" + std::to_string(config_.port);
    mygram::utils::StructuredLog()
        .Event("http_server_listen_failed")
        .Field("bind", config_.bind)
        .Field("port", static_cast<uint64_t>(config_.port))
        .Field(log_fields::kFieldError, error_msg)
        .Error();
    running_.store(false, std::memory_order_release);
    lifecycle_state_ = LifecycleState::kStopped;
    lifecycle_cv_.notify_all();
    auto error = MakeError(ErrorCode::kNetworkBindFailed, std::move(error_msg));
    return MakeUnexpected(error);
  }

  // Spawn the worker thread to drive the accept loop. By the time we reach
  // here, the listening socket is bound and ready; `server_->stop()` (called
  // from Stop()) will reliably interrupt `listen_after_bind` by closing the
  // listening socket — but only AFTER the worker reaches the
  // `is_running_=true` flip inside `listen_internal()`. Pre-flip, cpp-httplib's
  // own `Server::stop()` is a no-op (it gates on `is_running_`), so a
  // racing Stop() right after Start() returned would leak the worker thread.
  // We therefore call `server_->wait_until_ready()` immediately after the
  // spawn: it spins on `is_running_` with 1ms sleeps and returns within a
  // few milliseconds in all observed runs. By the time Start() returns,
  // both bind_to_port and the accept-loop entry are committed.
  server_thread_ = std::make_unique<std::thread>([this]() {
    server_->listen_after_bind();
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (lifecycle_state_ == LifecycleState::kRunning) {
      lifecycle_state_ = LifecycleState::kStopped;
      running_.store(false, std::memory_order_release);
      lifecycle_cv_.notify_all();
    }
  });
  const auto ready_deadline = std::chrono::steady_clock::now() + kHttpServerReadyTimeout;
  while (!server_->is_running() && std::chrono::steady_clock::now() < ready_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  if (!server_->is_running()) {
    lifecycle_state_ = LifecycleState::kStopping;
    server_->stop();
    running_.store(false, std::memory_order_release);
    auto failed_thread = std::move(server_thread_);
    lifecycle_lock.unlock();
    if (failed_thread && failed_thread->joinable()) {
      failed_thread->join();
    }
    lifecycle_lock.lock();
    lifecycle_state_ = LifecycleState::kStopped;
    ++stop_completion_epoch_;
    lifecycle_cv_.notify_all();
    auto error = MakeError(ErrorCode::kNetworkBindFailed, "HTTP server did not become ready before timeout");
    mygram::utils::StructuredLog().Event("http_server_ready_timeout").FieldError(error).Error();
    return MakeUnexpected(error);
  }

  lifecycle_state_ = LifecycleState::kRunning;
  running_.store(true, std::memory_order_release);
  lifecycle_cv_.notify_all();

  mygram::utils::StructuredLog()
      .Event("http_server_started")
      .Field("bind", config_.bind)
      .Field("port", static_cast<uint64_t>(config_.port))
      .Info();
  return {};
}

void HttpServer::Stop() {
  std::unique_lock<std::mutex> lifecycle_lock(lifecycle_mutex_);
  if (lifecycle_state_ == LifecycleState::kStopping) {
    const uint64_t observed_epoch = stop_completion_epoch_;
    lifecycle_cv_.wait(lifecycle_lock, [this, observed_epoch]() { return stop_completion_epoch_ != observed_epoch; });
    return;
  }
  if (lifecycle_state_ == LifecycleState::kStopped && (!server_thread_ || !server_thread_->joinable())) {
    return;
  }

  lifecycle_state_ = LifecycleState::kStopping;
  running_.store(false, std::memory_order_release);

  mygram::utils::StructuredLog().Event("http_server_stopping").Info();

  if (server_) {
    server_->stop();
  }

  std::unique_ptr<std::thread> thread_to_join;
  if (server_thread_ && server_thread_->joinable()) {
    thread_to_join = std::move(server_thread_);
  }
  lifecycle_lock.unlock();

  if (thread_to_join && thread_to_join->joinable()) {
    thread_to_join->join();
  }

  lifecycle_lock.lock();
  lifecycle_state_ = LifecycleState::kStopped;
  ++stop_completion_epoch_;
  lifecycle_cv_.notify_all();
  lifecycle_lock.unlock();

  mygram::utils::StructuredLog().Event("http_server_stopped").Info();
}

void HttpServer::UpdateApiConfig(int default_limit, int max_query_length) {
  default_limit_.store(default_limit, std::memory_order_release);
  max_query_length_.store(max_query_length <= 0 ? 0 : static_cast<size_t>(max_query_length), std::memory_order_release);
}

void HttpServer::HandleInfo(const httplib::Request& req, httplib::Response& res) {
  // Increment request counter on the effective stats instance
  RecordRequest();
  RecordCommand(query::QueryType::INFO);

  json response;

  // Use TCP server's stats if available (includes all protocol stats), otherwise use HTTP-only stats
  ServerStats& effective_stats = GetEffectiveStats();

  // Server info
  response["server"] = "MygramDB";
  response["version"] = ::mygramdb::Version::String();
  response["uptime_seconds"] = effective_stats.GetUptimeSeconds();

  // The verdict TCP INFO and the health routes report
  const ReadinessVerdict verdict = EvaluateReadiness(CurrentReadinessInputs());
  response["data_initialized"] = verdict.data_initialized;
  response["readiness"] = verdict.ready ? "ready" : "not_ready";
  if (!verdict.ready) {
    response["readiness_reason"] = verdict.reason;
  }

  // Statistics (from TCP server if available)
  auto srv_stats = effective_stats.GetStatistics();
  response["total_requests"] = srv_stats.total_requests;
  response["total_commands_processed"] = srv_stats.total_commands_processed;
  response["total_connections_received"] = srv_stats.total_connections_received;
  response["connected_clients"] = srv_stats.active_connections;
  response["text_normalization_failures"] = mygram::utils::GetTextNormalizationFailureCount();
  for (const auto& field : kCommandCounterFields) {
    response[std::string(field.name)] = srv_stats.*field.value;
  }

  // TCP INFO, /info and /metrics share one bounded snapshot because memory
  // accounting traverses retained document/index data and is expensive.
  const auto aggregated_metrics = effective_stats.SnapshotCache().Get(table_contexts_);

  json tables_obj;
  for (const auto& [table_name, ctx] : table_contexts_) {
    const auto metrics_iter = aggregated_metrics.tables.find(table_name);
    if (metrics_iter == aggregated_metrics.tables.end()) {
      continue;
    }
    const auto& table_metrics = metrics_iter->second;

    // Per-table stats
    json table_obj;
    table_obj["documents"] = table_metrics.documents;
    table_obj["terms"] = table_metrics.terms;
    table_obj["postings"] = table_metrics.postings;
    table_obj["ngram_size"] = ctx->config.ngram_size;
    table_obj["memory_bytes"] = table_metrics.index_memory + table_metrics.document_memory;
    table_obj["memory_human"] = mygram::utils::FormatBytes(table_metrics.index_memory + table_metrics.document_memory);
    tables_obj[table_name] = table_obj;
  }

  // Update memory usage on the effective stats instance
  StatisticsService::UpdateServerStatistics(effective_stats, aggregated_metrics);

  json memory_obj;
  memory_obj["used_memory_bytes"] = aggregated_metrics.total_memory;
  memory_obj["used_memory_human"] = mygram::utils::FormatBytes(aggregated_metrics.total_memory);
  const auto peak_memory = effective_stats.GetPeakMemoryUsage();
  memory_obj["peak_memory_bytes"] = peak_memory;
  memory_obj["peak_memory_human"] = mygram::utils::FormatBytes(peak_memory);
  memory_obj["used_memory_index"] = mygram::utils::FormatBytes(aggregated_metrics.total_index_memory);
  memory_obj["used_memory_documents"] = mygram::utils::FormatBytes(aggregated_metrics.total_doc_memory);
  if (const auto ratio = StatisticsService::MemoryFragmentationRatio(aggregated_metrics, peak_memory)) {
    memory_obj["memory_fragmentation_ratio"] = *ratio;
  }

  // System memory information
  auto sys_info = mygram::utils::GetSystemMemoryInfo();
  if (sys_info) {
    memory_obj["total_system_memory"] = sys_info->total_physical_bytes;
    memory_obj["total_system_memory_human"] = mygram::utils::FormatBytes(sys_info->total_physical_bytes);
    memory_obj["available_system_memory"] = sys_info->available_physical_bytes;
    memory_obj["available_system_memory_human"] = mygram::utils::FormatBytes(sys_info->available_physical_bytes);
    if (sys_info->total_physical_bytes > 0) {
      double usage_ratio = 1.0 - static_cast<double>(sys_info->available_physical_bytes) /
                                     static_cast<double>(sys_info->total_physical_bytes);
      memory_obj["system_memory_usage_ratio"] = usage_ratio;
    }
  }

  // Process memory information
  auto proc_info = mygram::utils::GetProcessMemoryInfo();
  if (proc_info) {
    memory_obj["process_rss"] = proc_info->rss_bytes;
    memory_obj["process_rss_human"] = mygram::utils::FormatBytes(proc_info->rss_bytes);
    memory_obj["process_rss_peak"] = proc_info->peak_rss_bytes;
    memory_obj["process_rss_peak_human"] = mygram::utils::FormatBytes(proc_info->peak_rss_bytes);
  }

  // Memory health status
  auto health = mygram::utils::GetMemoryHealthStatus();
  memory_obj["memory_health"] = mygram::utils::MemoryHealthStatusToString(health);

  response["memory"] = memory_obj;

  // Aggregated index statistics
  json index_obj;
  index_obj["total_documents"] = aggregated_metrics.total_documents;
  index_obj["total_terms"] = aggregated_metrics.total_terms;
  index_obj["total_postings"] = aggregated_metrics.total_postings;
  if (aggregated_metrics.total_terms > 0) {
    index_obj["avg_postings_per_term"] =
        static_cast<double>(aggregated_metrics.total_postings) / static_cast<double>(aggregated_metrics.total_terms);
  }
  index_obj["delta_encoded_lists"] = aggregated_metrics.total_delta_encoded;
  index_obj["roaring_bitmap_lists"] = aggregated_metrics.total_roaring_bitmap;
  index_obj["optimization_status"] = StatisticsService::OptimizationStatus(aggregated_metrics);
  response["index"] = index_obj;

  // Per-table breakdown
  response["tables"] = tables_obj;

#ifdef USE_MYSQL
  // Withheld without credentials, like the Replication section of TCP INFO.
  if (AdminCredentialsAccepted(req)) {
    json replication_obj;
    if (binlog_reader_ != nullptr) {
      replication_obj["status"] = binlog_reader_->IsRunning() ? "running" : "stopped";
      replication_obj["gtid"] = binlog_reader_->GetCurrentGTID();
      replication_obj["events"] = binlog_reader_->GetProcessedEvents();
    } else {
      replication_obj["status"] = "disabled";
    }
    replication_obj["inserts_applied"] = srv_stats.repl_inserts_applied;
    replication_obj["inserts_skipped"] = srv_stats.repl_inserts_skipped;
    replication_obj["updates_applied"] = srv_stats.repl_updates_applied;
    replication_obj["updates_added"] = srv_stats.repl_updates_added;
    replication_obj["updates_removed"] = srv_stats.repl_updates_removed;
    replication_obj["updates_modified"] = srv_stats.repl_updates_modified;
    replication_obj["updates_skipped"] = srv_stats.repl_updates_skipped;
    replication_obj["deletes_applied"] = srv_stats.repl_deletes_applied;
    replication_obj["deletes_skipped"] = srv_stats.repl_deletes_skipped;
    replication_obj["ddl_executed"] = srv_stats.repl_ddl_executed;
    replication_obj["events_skipped_other_tables"] = srv_stats.repl_events_skipped_other_tables;
    response["replication"] = replication_obj;
  }
#else
  (void)req;
#endif

  // Cache statistics
  json cache_obj;
  if (cache_manager_ != nullptr && cache_manager_->IsEnabled()) {
    auto cache_stats = cache_manager_->GetStatistics();
    cache_obj["enabled"] = true;
    cache_obj["hits"] = cache_stats.cache_hits;
    cache_obj["misses"] = cache_stats.cache_misses;
    cache_obj["misses_not_found"] = cache_stats.cache_misses_not_found;
    cache_obj["misses_ttl_expired"] = cache_stats.cache_misses_ttl_expired;
    cache_obj["misses_invalidated"] = cache_stats.cache_misses_invalidated;
    cache_obj["total_queries"] = cache_stats.total_queries;
    cache_obj["hit_rate"] = cache_stats.HitRate();
    cache_obj["current_entries"] = cache_stats.current_entries;
    cache_obj["memory_bytes"] = cache_stats.current_memory_bytes;
    cache_obj["memory_human"] = mygram::utils::FormatBytes(cache_stats.current_memory_bytes);
    cache_obj["invalidation_index_memory_bytes"] = cache_stats.invalidation_index_memory_bytes;
    cache_obj["invalidation_queue_memory_bytes"] = cache_stats.invalidation_queue_memory_bytes;
    cache_obj["accounted_memory_bytes"] = cache_stats.accounted_memory_bytes;
    cache_obj["accounted_memory_human"] = mygram::utils::FormatBytes(cache_stats.accounted_memory_bytes);
    cache_obj["evictions"] = cache_stats.evictions;
    cache_obj["ttl_expirations"] = cache_stats.ttl_expirations;
    cache_obj["rejection_count"] = cache_stats.rejection_count;
    cache_obj["rejection_oversize"] = cache_stats.rejection_oversize;
    cache_obj["rejection_memory_budget"] = cache_stats.rejection_memory_budget;
    cache_obj["rejection_duplicate"] = cache_stats.rejection_duplicate;
    cache_obj["stale_entry_removals"] = cache_stats.stale_entry_removals;
    cache_obj["decompression_failures"] = cache_stats.decompression_failures;
    cache_obj["stale_lru_entries"] = cache_stats.stale_lru_entries;
    cache_obj["forced_clears"] = cache_stats.forced_clears;
    cache_obj["invalidations_immediate"] = cache_stats.invalidations_immediate;
    cache_obj["invalidations_deferred"] = cache_stats.invalidations_deferred;
    cache_obj["invalidations_batches"] = cache_stats.invalidations_batches;
    cache_obj["avg_hit_latency_ms"] = cache_stats.AverageCacheHitLatency();
    cache_obj["avg_miss_latency_ms"] = cache_stats.AverageCacheMissLatency();
    cache_obj["total_time_saved_ms"] = cache_stats.TotalTimeSaved();
    cache_obj["max_memory_bytes"] = cache_stats.max_memory_bytes;
    cache_obj["max_memory_human"] = mygram::utils::FormatBytes(cache_stats.max_memory_bytes);
    cache_obj["min_query_cost_ms"] = cache_stats.min_query_cost_ms;
    cache_obj["ttl_seconds"] = cache_stats.ttl_seconds;
    cache_obj["compression_enabled"] = cache_stats.compression_enabled;
  } else {
    cache_obj["enabled"] = false;
  }
  response["cache"] = cache_obj;

  SendJson(res, kHttpOk, response);
}

ReadinessInputs HttpServer::CurrentReadinessInputs() const {
  ReadinessInputs inputs;
  inputs.binlog_reader = binlog_reader_;
  inputs.data_initialized = initial_data_.IsReady();
  inputs.load_phase = initial_data_.LoadPhase();
  inputs.loading = loading_ != nullptr && loading_->load();
  inputs.replication_paused_for_dump =
      replication_paused_for_dump_ != nullptr && replication_paused_for_dump_->load(std::memory_order_acquire);
  inputs.sync_in_progress = any_syncing_checker_ ? any_syncing_checker_() :
#ifdef USE_MYSQL
                                                 sync_manager_ != nullptr && sync_manager_->IsAnySyncing();
#else
                                                 false;
#endif
  return inputs;
}

void HttpServer::HandleHealth(const httplib::Request& /*req*/, httplib::Response& res) {
  // Health probes are intentionally NOT counted in total_requests:
  // they are typically driven by orchestrators (Kubernetes liveness/readiness)
  // at high frequency and would distort QPS metrics for actual application traffic.
  // The route table carries that decision (`counts_requests`) so the pre-routing
  // denial branches account a rejected probe the same way.
  json response;
  response["status"] = "ok";
  response["timestamp"] = UnixTimestampSeconds();

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleHealthLive(const httplib::Request& /*req*/, httplib::Response& res) {
  // Health probe — not counted in total_requests; see HandleHealth.
  // Liveness probe: Always return 200 OK if the process is running
  // This is used by orchestrators (Kubernetes, Docker) to detect deadlocks
  json response;
  response["status"] = "alive";
  response["timestamp"] = UnixTimestampSeconds();

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleHealthReady(const httplib::Request& req, httplib::Response& res) {
  // Health probe — not counted in total_requests; see HandleHealth.
  // Readiness probe: Return 200 OK if ready to accept traffic, 503 otherwise
  const ReadinessVerdict verdict = EvaluateReadiness(CurrentReadinessInputs());

  json response;
  response["loading"] = verdict.loading;
  response["data_initialized"] = verdict.data_initialized;
#ifdef USE_MYSQL
  if (binlog_reader_ != nullptr) {
    response["replication_running"] = verdict.replication_available();
    response["replication_starting"] = verdict.replication == ReplicationAvailability::kStarting;
    response["replication_paused_for_dump"] = verdict.replication_paused_for_dump;
    response["sync_in_progress"] = verdict.sync_in_progress;
    // The probe names the fault by code and by the code's own description. The
    // reader's message is verbatim MySQL text that can carry the replication
    // account and the address the server sees, so it stays on the credentialed
    // /replication/status route and in the structured log.
    response["replication_last_error"] = ReplicationErrorSummary(*binlog_reader_);
    response["replication_last_error_code"] = static_cast<uint16_t>(binlog_reader_->GetLastErrorCode());
    response["replication_last_applied_unixtime"] = binlog_reader_->GetLastAppliedUnixTime();
    response["replication_seconds_since_last_applied"] = binlog_reader_->GetSecondsSinceLastApplied();
    if (AdminCredentialsAccepted(req)) {
      response["replication_crc_errors"] = binlog_reader_->GetCRCErrors();
      response["replication_schema_incompatible"] = binlog_reader_->HasSchemaIncompatibleError();
    }
  }
#endif

  response["status"] = verdict.ready ? "ready" : "not_ready";
  if (!verdict.ready) {
    response["reason"] = verdict.reason;
  }
  response["timestamp"] = UnixTimestampSeconds();
  SendJson(res, verdict.ready ? kHttpOk : kHttpServiceUnavailable, response);
}

void HttpServer::HandleHealthDetail(const httplib::Request& req, httplib::Response& res) {
  // Health probe — not counted in total_requests; see HandleHealth.
  // Detailed health: Return comprehensive component status
  json response;

  // Overall status. The verdict is the same one /health/ready renders, so this
  // route cannot raise an alert for a state the readiness probe calls healthy.
  const ReadinessVerdict verdict = EvaluateReadiness(CurrentReadinessInputs());
  const bool is_loading = verdict.loading;
  response["status"] = verdict.ready ? "healthy" : "degraded";
  if (!verdict.ready) {
    response["reason"] = verdict.reason;
  }
  response["timestamp"] = UnixTimestampSeconds();

  // Uptime from this HttpServer instance's construction time
  auto uptime =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start_time_).count();
  response["uptime_seconds"] = uptime;

  // Components status
  json components;

  // Server component
  json server_comp;
  server_comp["status"] = is_loading ? "loading" : "ready";
  server_comp["loading"] = is_loading;
  components["server"] = server_comp;

  // Index component (aggregate from all tables)
  json index_comp;
  size_t total_terms = 0;
  size_t total_documents = 0;
  for (const auto& [table_name, ctx] : table_contexts_) {
    if (ctx != nullptr && ctx->index) {
      std::shared_lock<std::shared_mutex> generation_lock(*ctx->generation_mutex);
      total_terms += ctx->index->TermCount();
      // Note: Index doesn't have document count method, use doc_store instead
      if (ctx->doc_store != nullptr) {
        total_documents += ctx->doc_store->Size();
      }
    }
  }
  index_comp["status"] = "ok";
  index_comp["total_terms"] = total_terms;
  index_comp["total_documents"] = total_documents;
  components["index"] = index_comp;

  // Cache component (if available)
  if (cache_manager_ != nullptr) {
    json cache_comp;
    auto cache_stats = cache_manager_->GetStatistics();
    const bool cache_enabled = cache_manager_->IsEnabled();
    cache_comp["status"] = cache_enabled ? "ok" : "disabled";
    cache_comp["enabled"] = cache_enabled;
    cache_comp["hit_rate"] = cache_stats.HitRate();
    cache_comp["total_hits"] = cache_stats.cache_hits;
    cache_comp["total_misses"] = cache_stats.cache_misses;
    cache_comp["current_entries"] = cache_stats.current_entries;
    components["cache"] = cache_comp;
  }

#ifdef USE_MYSQL
  // Binlog component (if available)
  if (binlog_reader_ != nullptr) {
    json binlog_comp;
    // The binlog position, the counters derived from it, and the schema
    // verdict are what GET /replication/status protects. Serving them from an
    // open probe would leave that route gated in name only.
    const bool expose_replication_detail = AdminCredentialsAccepted(req);
    const bool replication_starting = verdict.replication == ReplicationAvailability::kStarting;
    binlog_comp["status"] = ToString(verdict.replication);
    if (verdict.replication == ReplicationAvailability::kRunning || replication_starting) {
      binlog_comp["running"] = !replication_starting;
      binlog_comp["starting"] = replication_starting;
      if (expose_replication_detail) {
        binlog_comp["current_gtid"] = binlog_reader_->GetCurrentGTID();
        binlog_comp["processed_events"] = binlog_reader_->GetProcessedEvents();
        binlog_comp["queue_size"] = binlog_reader_->GetQueueSize();
      }
    } else {
      binlog_comp["running"] = false;
      binlog_comp["paused_for_dump"] = verdict.replication_paused_for_dump;
    }
    binlog_comp["replication_state"] = mysql::ToString(binlog_reader_->GetReplicationState());
    binlog_comp["last_error_code"] = static_cast<uint16_t>(binlog_reader_->GetLastErrorCode());
    binlog_comp["last_error"] = ReplicationErrorSummary(*binlog_reader_);
    binlog_comp["last_applied_unixtime"] = binlog_reader_->GetLastAppliedUnixTime();
    binlog_comp["seconds_since_last_applied"] = binlog_reader_->GetSecondsSinceLastApplied();
    if (expose_replication_detail) {
      binlog_comp["crc_errors"] = binlog_reader_->GetCRCErrors();
      binlog_comp["schema_incompatible"] = binlog_reader_->HasSchemaIncompatibleError();
    }
    components["binlog"] = binlog_comp;
  }
#endif

  response["components"] = components;

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleConfig(const httplib::Request& /*req*/, httplib::Response& res) {
  RecordRequest();
  RecordCommand(query::QueryType::CONFIG_SHOW);

  if (full_config_ == nullptr) {
    SendError(res, MakeError(ErrorCode::kServerInitMissingDependency, "Server configuration is not available"));
    return;
  }

  json response;

  // MySQL config summary (no credentials)
  json mysql_obj;
  mysql_obj["configured"] = !full_config_->mysql.user.empty() || !full_config_->mysql.host.empty();
  mysql_obj["database_defined"] = !full_config_->mysql.database.empty();
  response["mysql"] = mysql_obj;

  // API config summary (no bind/port exposure)
  json api_obj;
  api_obj["tcp"]["enabled"] = true;
  api_obj["http"]["enabled"] = full_config_->api.http.enable;
  api_obj["http"]["cors_enabled"] = full_config_->api.http.enable_cors;
  response["api"] = api_obj;

  // Network ACL status
  json net_obj;
  net_obj["allow_cidrs_configured"] = !full_config_->network.allow_cidrs.empty();
  response["network"] = net_obj;

  // Replication config summary
  json repl_obj;
  repl_obj["enable"] = full_config_->replication.enable;
  response["replication"] = repl_obj;

  response["notes"] =
      "Sensitive configuration values are redacted over HTTP. Use CONFIG SHOW over a secured connection for details.";

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleReplicationStatus(const httplib::Request& /*req*/, httplib::Response& res) {
  RecordRequest();
  RecordCommand(query::QueryType::REPLICATION_STATUS);

#ifdef USE_MYSQL
  if (binlog_reader_ == nullptr) {
    SendJson(res, kHttpOk, {{"enabled", false}, {"status", "not_configured"}});
    return;
  }

  json response;
  const bool is_running = binlog_reader_->IsRunning();
  const auto replication_state = binlog_reader_->GetReplicationState();
  response["enabled"] = is_running;
  response["status"] = mysql::ToString(replication_state);
  response["current_gtid"] = binlog_reader_->GetCurrentGTID();
  response["processed_events"] = binlog_reader_->GetProcessedEvents();
  response["queue_size"] = binlog_reader_->GetQueueSize();
  response["crc_errors"] = binlog_reader_->GetCRCErrors();
  response["schema_incompatible"] = binlog_reader_->HasSchemaIncompatibleError();
  response["last_error_code"] = static_cast<uint16_t>(binlog_reader_->GetLastErrorCode());
  response["last_error"] = binlog_reader_->GetLastError();
  response["last_applied_unixtime"] = binlog_reader_->GetLastAppliedUnixTime();
  response["seconds_since_last_applied"] = binlog_reader_->GetSecondsSinceLastApplied();

  SendJson(res, kHttpOk, response);
#else
  SendError(res, kHttpServiceUnavailable, MakeError(ErrorCode::kNotImplemented, "MySQL replication not compiled"));
#endif
}

void HttpServer::HandleOptimize(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  const auto parsed_body = ParseHttpJsonRequest(req, res);
  if (!parsed_body) {
    return;
  }
  const json& body = *parsed_body;
  for (const auto& [key, value] : body.items()) {
    (void)value;
    if (key != "table") {
      SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Unsupported field: " + key));
      return;
    }
  }

  std::string table;
  if (body.contains("table")) {
    if (!body["table"].is_string()) {
      SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Field 'table' must be a string"));
      return;
    }
    table = body["table"].get<std::string>();
    // To the handler an empty name means every table; only omitting the field asks for that.
    if (table.empty()) {
      SendError(res, MakeError(ErrorCode::kTableNotFound, "Table not found: "));
      return;
    }
  }

  RecordCommand(query::QueryType::OPTIMIZE);
  if (!optimize_callback_) {
    SendError(res, kHttpServiceUnavailable,
              MakeError(ErrorCode::kServerInitMissingDependency, "OPTIMIZE handler is not available"));
    return;
  }

  // The handler resolves the table after its busy checks, so a named table is not looked up here.
  const std::string result = optimize_callback_(table);
  constexpr std::string_view kOkPrefix = "OK ";
  if (result.rfind(kOkPrefix, 0) == 0) {
    json response;
    response["status"] = "ok";
    response["result"] = result.substr(kOkPrefix.size());
    SendJson(res, kHttpOk, response);
    return;
  }

  if (const auto error_frame = protocol::ParseErrorFrame(result); error_frame.has_value()) {
    const auto code = error_frame->code.has_value() ? static_cast<mygram::utils::ErrorCode>(*error_frame->code)
                                                    : mygram::utils::ErrorCode::kUnknown;
    int status = kHttpServiceUnavailable;
    if (code == ErrorCode::kTableNotFound && !table.empty()) {
      status = kHttpNotFound;
    } else if (code == ErrorCode::kInternalError) {
      status = kHttpInternalServerError;
    }
    SendError(res, status, MakeError(code, std::string(error_frame->message)));
    return;
  }
  SendError(res, MakeError(ErrorCode::kInternalError, result));
}

void HttpServer::HandleMetrics(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  ServerStats& effective_stats = GetEffectiveStats();

  // Aggregate metrics
  auto aggregated_metrics = effective_stats.SnapshotCache().Get(table_contexts_);

  // Update server statistics
  StatisticsService::UpdateServerStatistics(effective_stats, aggregated_metrics);

  // Format response
  std::string metrics =
      ResponseFormatter::FormatPrometheusMetrics(aggregated_metrics, effective_stats, table_contexts_, binlog_reader_,
                                                 cache_manager_, thread_pool_, AdminCredentialsAccepted(req));
  res.status = kHttpOk;
  res.set_content(metrics, "text/plain; version=0.0.4; charset=utf-8");
}

void HttpServer::SendJson(httplib::Response& res, int status_code, const nlohmann::json& body) {
  res.status = status_code;
  res.set_content(body.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace), "application/json");
}

void HttpServer::SendError(httplib::Response& res, const mygram::utils::Error& error) {
  SendError(res, HttpStatusForError(error), error);
}

void HttpServer::SendError(httplib::Response& res, int status_code, const mygram::utils::Error& error) {
  // Render through the same helper the TCP formatter uses, so one Error object
  // names the same cause (GTID, table, host:port) on both surfaces.
  json error_obj;
  error_obj["error"] = ResponseFormatter::FormatErrorMessage(error);
  error_obj["error_code"] = static_cast<std::uint16_t>(error.code());
  SendJson(res, status_code, error_obj);
}

}  // namespace mygramdb::server
