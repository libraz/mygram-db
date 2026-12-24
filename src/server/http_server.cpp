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
#include <limits>
#include <nlohmann/json.hpp>
#include <string_view>

#include "config/config.h"
#include "server/http_request_utils.h"
#include "server/log_field_names.h"
#include "server/response_formatter.h"
#include "server/socket_utils.h"
#include "utils/log_or_drop.h"
#include "utils/network_utils.h"
#include "utils/secure_compare.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

using json = nlohmann::json;

namespace mygramdb::server {

namespace {
constexpr auto kHttpServerReadyTimeout = std::chrono::seconds(5);

// Set in third_party/CMakeLists.txt; both listeners ask for the same default.
static_assert(CPPHTTPLIB_LISTEN_BACKLOG == config::ApiConfig::kDefaultMaxConnections);

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

// cpp-httplib owns the accept loop and does not expose an accept callback. Its
// public TaskQueue seam is nevertheless exactly where a freshly accepted
// socket is handed off. Reserve a slot before enqueueing and release it only
// after process_and_close_socket() returns; this covers both queued and active
// sockets, including clients that never finish an HTTP request.
class CappedHttpTaskQueue final : public httplib::TaskQueue {
 public:
  CappedHttpTaskQueue(size_t max_connections, std::atomic<size_t>* active_connections,
                      std::function<void(size_t)> on_refused)
      : max_connections_(max_connections),
        active_connections_(active_connections),
        on_refused_(std::move(on_refused)),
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
    on_refused_(active);
    return false;
  }

  void shutdown() override { delegate_->shutdown(); }
  void on_idle() override { delegate_->on_idle(); }

 private:
  size_t max_connections_;
  std::atomic<size_t>* active_connections_;
  std::function<void(size_t)> on_refused_;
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

}  // namespace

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
  server_->new_task_queue = [this, max_connections]() {
    auto queue = std::make_unique<CappedHttpTaskQueue>(
        max_connections, &active_connections_,
        [this, max_connections](size_t active) { RecordConnectionLimitDenial(active, max_connections); });
    listener_state_.store(ListenerState::kServing, std::memory_order_release);
    return queue.release();
  };

  // cpp-httplib only substitutes req.remote_addr from X-Forwarded-For when
  // the direct TCP peer exactly matches this allowlist. ACL and shared rate
  // limiting below therefore receive the original client identity without
  // accepting spoofed forwarding headers from direct clients. Expanded so an
  // IPv4 entry is still honored on a dual-stack listener (see
  // ExpandTrustedProxiesForDualStack).
  server_->set_trusted_proxies(ExpandTrustedProxiesForDualStack(config_.trusted_proxies));

  // cpp-httplib sends a large body apart from its headers. Without this the end
  // of the body waits for the client's delayed ACK, about 40 ms on Linux.
  server_->set_tcp_nodelay(true);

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

bool HttpServer::ReadRequestBody(const httplib::Request& req, const httplib::ContentReader& reader,
                                 std::string& body) const {
  const auto deadline = std::chrono::steady_clock::now() + body_read_limit_;
  const auto may_continue = [this, deadline]() {
    return !stopping_.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline;
  };
  if (req.is_multipart_form_data()) {
    // No route accepts a form: read past it, so the handler can refuse its type.
    return reader([&](const httplib::FormData& /*part*/) { return may_continue(); },
                  [&](const char* /*data*/, size_t /*size*/) { return may_continue(); });
  }
  return reader([&](const char* data, size_t size) {
    if (!may_continue()) {
      return false;
    }
    body.append(data, size);
    return true;
  });
}

void HttpServer::SetupRoutes() {
  for (const auto& route : Routes()) {
    if (route.manually_routed) {
      // Dispatched by hand from SetupAccessControl() instead; see
      // RouteDescriptor::manually_routed.
      continue;
    }
    const std::string pattern(route.pattern);
    if (route.method == RouteMethod::kGet) {
      server_->Get(pattern, [this, route](const httplib::Request& req, httplib::Response& res) {
        InvokeRoute(route, req, res);
      });
    } else {
      server_->Post(pattern, [this, route](const httplib::Request& req, httplib::Response& res,
                                           const httplib::ContentReader& reader) {
        httplib::Request request = req;
        if (ReadRequestBody(req, reader, request.body)) {
          InvokeRoute(route, request, res);
        }
      });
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

void HttpServer::RecordConnectionLimitDenial(size_t active_connections, size_t max_connections) {
  GetEffectiveStats().IncrementRequestsDeniedConnectionLimitHttp();
  // The accept loop does not pass on the peer address, so all refusals share one log key.
  // Thrown from here, an exception would end the accept loop.
  mygram::utils::LogOrDrop([&] {
    const auto decision = connection_limit_log_limiter_.Record("http");
    if (decision.should_log) {
      mygram::utils::StructuredLog()
          .Event("http_connection_limit_reached")
          .Field("active_connections", static_cast<uint64_t>(active_connections))
          .Field("max_connections", static_cast<uint64_t>(max_connections))
          .Field("suppressed_since_last_log", decision.suppressed_count)
          .Warn();
    }
  });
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
    stopping_.store(true, std::memory_order_release);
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
  stopping_.store(false, std::memory_order_release);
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
  // We therefore wait for `listener_state_`, which leaves kStarting after that
  // flip: when the workers exist, or when the listener has ended.
  listener_state_.store(ListenerState::kStarting, std::memory_order_release);
  server_thread_ = std::make_unique<std::thread>([this]() {
    bool failed = false;
    try {
      server_->listen_after_bind();
    } catch (const std::exception& e) {
      // Workers that cannot be created end the listener, not the process.
      failed = true;
      mygram::utils::LogOrDrop([this, &e] {
        mygram::utils::StructuredLog()
            .Event("http_server_listener_exited")
            .Field("bind", config_.bind)
            .Field("port", static_cast<uint64_t>(config_.port))
            .Field(log_fields::kFieldError, e.what())
            .Error();
      });
      server_->stop();
    }
    listener_state_.store(ListenerState::kEnded, std::memory_order_release);
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (lifecycle_state_ == LifecycleState::kRunning) {
      // No Stop() was requested, so the accept loop ended on a listener error.
      if (!failed) {
        mygram::utils::LogOrDrop([this] {
          mygram::utils::StructuredLog()
              .Event("http_server_listener_exited")
              .Field("bind", config_.bind)
              .Field("port", static_cast<uint64_t>(config_.port))
              .Error();
        });
      }
      lifecycle_state_ = LifecycleState::kStopped;
      running_.store(false, std::memory_order_release);
      lifecycle_cv_.notify_all();
    }
  });
  const auto ready_deadline = std::chrono::steady_clock::now() + kHttpServerReadyTimeout;
  while (listener_state_.load(std::memory_order_acquire) == ListenerState::kStarting &&
         std::chrono::steady_clock::now() < ready_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const ListenerState listener = listener_state_.load(std::memory_order_acquire);
  if (listener != ListenerState::kServing) {
    lifecycle_state_ = LifecycleState::kStopping;
    stopping_.store(true, std::memory_order_release);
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
    const bool ended = listener == ListenerState::kEnded;
    auto error = MakeError(ErrorCode::kNetworkBindFailed, ended ? "HTTP listener ended before it could serve"
                                                                : "HTTP server did not become ready before timeout");
    mygram::utils::StructuredLog()
        .Event(ended ? "http_server_listen_failed" : "http_server_ready_timeout")
        .FieldError(error)
        .Error();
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
  stopping_.store(true, std::memory_order_release);
  running_.store(false, std::memory_order_release);

  // Thrown from here, the state would stay kStopping and the next Stop() would wait for good.
  mygram::utils::LogOrDrop([] { mygram::utils::StructuredLog().Event("http_server_stopping").Info(); });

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

  mygram::utils::LogOrDrop([] { mygram::utils::StructuredLog().Event("http_server_stopped").Info(); });
}

void HttpServer::UpdateApiConfig(int default_limit, int max_query_length) {
  default_limit_.store(default_limit, std::memory_order_release);
  max_query_length_.store(max_query_length <= 0 ? 0 : static_cast<size_t>(max_query_length), std::memory_order_release);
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
