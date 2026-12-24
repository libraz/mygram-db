/**
 * @file request_dispatcher.h
 * @brief Request dispatcher for routing queries to handlers
 */

#pragma once

#include <atomic>
#include <string>
#include <unordered_map>

#include "query/query_parser.h"
#include "server/server_types.h"

namespace mygramdb::server {

// Forward declarations
class TableCatalog;
class CommandHandler;

/**
 * @brief Whether a command is gated behind AUTH when an admin token is set.
 *
 * The dispatcher consults this before routing to a handler. It is exposed so
 * surface descriptions report the same gating the dispatcher enforces instead
 * of restating the classification.
 *
 * @param type Parsed query type.
 * @return True when the command requires prior AUTH.
 */
[[nodiscard]] bool IsAdministrativeCommand(query::QueryType type);

/**
 * @brief Request dispatcher
 *
 * This class parses queries and routes them to registered command handlers.
 * It has no network dependencies.
 *
 * Key responsibilities:
 * - Enforce the per-peer rate limit and the AUTH gate
 * - Parse incoming request strings
 * - Route to appropriate command handlers, which validate the table
 *
 * Design principles:
 * - No threading or I/O of its own; Dispatch() may run on several workers
 * - Easy to unit test
 * - Handler registry pattern (extensible)
 * - Clear separation from network layer
 */
class RequestDispatcher {
 public:
  /**
   * @brief Construct a RequestDispatcher
   * @param ctx Handler context (contains dependencies)
   * @param config Server configuration
   */
  RequestDispatcher(HandlerContext& ctx, const ServerConfig& config);

  // Disable copy and move
  RequestDispatcher(const RequestDispatcher&) = delete;
  RequestDispatcher& operator=(const RequestDispatcher&) = delete;
  RequestDispatcher(RequestDispatcher&&) = delete;
  RequestDispatcher& operator=(RequestDispatcher&&) = delete;

  ~RequestDispatcher() = default;

  /**
   * @brief Register a command handler
   * @param type Query type
   * @param handler Handler instance (not owned, must outlive dispatcher)
   */
  void RegisterHandler(query::QueryType type, CommandHandler* handler);

  /**
   * @brief Test whether a handler is registered for the given QueryType.
   *
   * Used by ServerLifecycleManager::InitDispatcher's startup completeness
   * check to detect handler-table drift when a new QueryType enum value is
   * added without a matching RegisterHandler call. Returns true when both
   * the entry exists and the registered pointer is non-null.
   */
  [[nodiscard]] bool HasHandler(query::QueryType type) const;

  /**
   * @brief Dispatch a request to appropriate handler
   * @param request Request string
   * @param conn_ctx Connection context
   * @return Response string
   */
  std::string Dispatch(const std::string& request, ConnectionContext& conn_ctx);

  /**
   * @brief Update API query limits after runtime SET.
   */
  void UpdateApiConfig(int default_limit, int max_query_length);

 private:
  HandlerContext& ctx_;
  std::atomic<int> default_limit_;
  std::atomic<size_t> max_query_length_;
  std::string admin_token_;
  std::unordered_map<query::QueryType, CommandHandler*> handlers_;
};

}  // namespace mygramdb::server
