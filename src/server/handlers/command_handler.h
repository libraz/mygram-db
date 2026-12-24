/**
 * @file command_handler.h
 * @brief Base class for command handlers
 */

#pragma once

#include <atomic>
#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include "config/config.h"
#include "server/response_formatter.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "utils/error.h"
#include "utils/expected.h"

// Forward declarations for types only used as pointers / references in this
// header. NOTE: server_types.h still pulls in index/index.h and
// storage/document_store.h because TableContext holds unique_ptr to those
// (the implicit destructor needs the full type), so this is mostly a
// hygiene improvement — the heavy headers are not actually shed from
// downstream TUs until TableContext is restructured.
namespace mygramdb::index {
class Index;
}  // namespace mygramdb::index
namespace mygramdb::storage {
class DocumentStore;
}  // namespace mygramdb::storage
namespace mygramdb::query {
struct Query;
enum class QueryType : uint8_t;
}  // namespace mygramdb::query

#ifdef USE_MYSQL
namespace mygramdb::mysql {
class BinlogReader;
}  // namespace mygramdb::mysql
#endif

namespace mygramdb::server {

/**
 * @brief Base class for all command handlers
 *
 * Provides common utilities and interface for handling specific query types
 */
class CommandHandler {
 public:
  explicit CommandHandler(HandlerContext& ctx) : ctx_(ctx) {}
  virtual ~CommandHandler() = default;

  // Non-copyable and non-movable
  CommandHandler(const CommandHandler&) = delete;
  CommandHandler& operator=(const CommandHandler&) = delete;
  CommandHandler(CommandHandler&&) = delete;
  CommandHandler& operator=(CommandHandler&&) = delete;

  /**
   * @brief Handle a query
   * @param query Parsed query
   * @param conn_ctx Connection context (for debug mode, etc.)
   * @return Response string
   */
  virtual std::string Handle(const query::Query& query, ConnectionContext& conn_ctx) = 0;

 protected:
  // Protected access needed by derived handlers
  HandlerContext& ctx_;  // NOLINT(cppcoreguidelines-non-private-member-variables-in-classes)

  /**
   * @brief Result of GetTableContext lookup
   */
  struct TableContextResult {
    TableContext* table_context = nullptr;
    index::Index* index = nullptr;
    storage::DocumentStore* doc_store = nullptr;
    int ngram_size = 0;
    int kanji_ngram_size = 0;
    std::shared_lock<mygram::utils::WriterTurnMutex> generation_lock;
  };

  /**
   * @brief Resolve a (possibly bare) table identifier to its canonical key.
   *
   * Applies the multi-database qualification gate (rejecting bare names when
   * the configuration spans two or more databases) and then resolves the name
   * to its qualified `database.table` key via the table catalog.
   *
   * @param table_name Table identifier (bare or qualified).
   * @return The resolved qualified key, or an error if rejected/not found.
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> ResolveTableName(const std::string& table_name) const;

  /**
   * @brief Return a copy of the query whose table field is the canonical key.
   *
   * Every client-originated query that can reach the cache must be canonical
   * before it does: cache keys and metadata are built from `query.table`, while
   * invalidation (binlog apply, DDL, SYNC completion, CACHE CLEAR) arrives with
   * the qualified `database.table` key. A bare name left as-is would key its
   * entries where no invalidation ever looks.
   *
   * @param query Query as parsed from the client request.
   * @param table_key Canonical key returned by CheckTableAvailable() for `query.table`.
   * @return The canonicalized query.
   */
  static query::Query CanonicalizeQueryTable(const query::Query& query, const std::string& table_key);

  /**
   * @brief Get table context for a query
   * @param table_name Table name
   * @return Table context result or error
   */
  mygram::utils::Expected<TableContextResult, mygram::utils::Error> GetTableContext(const std::string& table_name);

  /**
   * @brief Get table context for a key that has already been resolved.
   * @param table_key Canonical key from ResolveTableName() or CheckTableAvailable().
   * @return Table context result or error
   */
  mygram::utils::Expected<TableContextResult, mygram::utils::Error> GetResolvedTableContext(
      const std::string& table_key);

  /**
   * @brief Run the common read checks and resolve the table name once.
   *
   * Checks, in order: a DUMP LOAD in progress (6028), table resolution through
   * ResolveTableName() (4007), a SYNC rebuilding the table (6029), and a table
   * still awaiting its initial data (6029). Used by SEARCH, COUNT, GET and FACET.
   *
   * @param table_name Table identifier from the request (bare or qualified).
   * @return The canonical table key, or the error to send.
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> CheckTableAvailable(const std::string& table_name) const;
};

}  // namespace mygramdb::server
