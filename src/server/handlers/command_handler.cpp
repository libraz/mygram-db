/**
 * @file command_handler.cpp
 * @brief Base class for command handlers
 */

#include "server/handlers/command_handler.h"

#include "index/index.h"
#include "query/query_parser.h"
#include "server/readiness.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"

#ifdef USE_MYSQL
#include "server/sync_operation_manager.h"
#endif

namespace mygramdb::server {

mygram::utils::Expected<std::string, mygram::utils::Error> CommandHandler::ResolveTableName(
    const std::string& table_name) const {
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (ctx_.table_catalog == nullptr) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kCatalogNotInitialized, "Table catalog not initialized"));
  }

  // Multi-database configurations require qualified references; reject bare
  // identifiers up front to keep the helpful error message.
  if (config::RequiresQualifiedTableReferences(ctx_.full_config) &&
      !query::QueryParser::IsDatabaseQualifiedTableName(table_name)) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kTableNotFound,
                                    "Bare table names are not supported; use <database>.<table>: " + table_name));
  }

  auto resolved = ctx_.table_catalog->ResolveName(table_name);
  if (!resolved.has_value()) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kTableNotFound, "Table not found: " + table_name));
  }
  return *resolved;
}

query::Query CommandHandler::CanonicalizeQueryTable(const query::Query& query, const std::string& table_key) {
  query::Query canonical = query;
  canonical.table = table_key;
  return canonical;
}

mygram::utils::Expected<CommandHandler::TableContextResult, mygram::utils::Error> CommandHandler::GetTableContext(
    const std::string& table_name) {
  auto resolved = ResolveTableName(table_name);
  if (!resolved) {
    return mygram::utils::MakeUnexpected(resolved.error());
  }
  return GetResolvedTableContext(*resolved);
}

mygram::utils::Expected<CommandHandler::TableContextResult, mygram::utils::Error>
CommandHandler::GetResolvedTableContext(const std::string& table_key) {
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  auto* table_ctx = ctx_.table_catalog->GetTable(table_key);
  if (table_ctx == nullptr) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kTableNotFound, "Table not found: " + table_key));
  }

  std::shared_lock<mygram::utils::WriterTurnMutex> generation_lock(*table_ctx->generation_mutex);

  TableContextResult result{};
  result.table_context = table_ctx;
  result.index = table_ctx->index.get();
  result.doc_store = table_ctx->doc_store.get();
  result.ngram_size = table_ctx->config.ngram_size;
  result.kanji_ngram_size = table_ctx->config.kanji_ngram_size;
  result.generation_lock = std::move(generation_lock);
  return result;
}

mygram::utils::Expected<std::string, mygram::utils::Error> CommandHandler::CheckTableAvailable(
    const std::string& table_name) const {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (ctx_.dump_load_in_progress) {
    return MakeUnexpected(MakeError(ErrorCode::kServerLoading, "Server is loading, please try again later"));
  }

  auto table_key = ResolveTableName(table_name);
  if (!table_key) {
    return table_key;
  }

#ifdef USE_MYSQL
  // syncing_tables_ is keyed by the same qualified identity ResolveTableName returns.
  if (ctx_.sync_manager != nullptr) {
    const auto syncing_tables = ctx_.sync_manager->GetSyncingTables();
    if (syncing_tables.find(*table_key) != syncing_tables.end()) {
      return MakeUnexpected(
          MakeError(ErrorCode::kServerNotReady,
                    TableSynchronizingMessage(ResponseFormatter::SanitizeDelimitedField(*table_key))));
    }
  }
#endif

  if (!ctx_.initial_data.IsTableInitialized(*table_key)) {
    return MakeUnexpected(MakeError(ErrorCode::kServerNotReady,
                                    TableNotInitializedMessage(ResponseFormatter::SanitizeDelimitedField(*table_key))));
  }
  return table_key;
}

}  // namespace mygramdb::server
