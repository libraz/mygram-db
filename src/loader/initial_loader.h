/**
 * @file initial_loader.h
 * @brief Initial data loader for constructing index from MySQL
 */

#pragma once

#ifdef USE_MYSQL

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "mysql/connection.h"
#include "mysql/text_materializer.h"
#include "storage/document_store.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/fd_guard.h"

namespace mygramdb::loader {

namespace internal {

struct InitialLoaderTestAccess;

/**
 * @brief Build the initial-load SELECT for one table.
 *
 * Every required-filter conjunct is rendered by RequiredFilterPredicate, so no
 * configured value or operator reaches the server except through the same
 * declaration that decides membership during replication.
 *
 * @return The query, or an empty string if any part of it could not be built
 *         safely. Callers must treat an empty result as a refusal.
 */
[[nodiscard]] std::string BuildInitialLoadSelectQuery(const config::TableConfig& table_config,
                                                      const config::MysqlConfig& mysql_config);

}  // namespace internal

/**
 * @brief Initial data loading progress callback
 */
struct LoadProgress {
  uint64_t total_rows = 0;       // Total rows to process
  uint64_t processed_rows = 0;   // Rows processed so far
  double elapsed_seconds = 0.0;  // Elapsed time
  double rows_per_second = 0.0;  // Processing rate
};

using ProgressCallback = std::function<void(const LoadProgress&)>;

/**
 * @brief Initial data loader for index construction
 *
 * Loads initial data from MySQL and builds index and document store.
 * This is used for initial setup before starting binlog replication.
 */
class InitialLoader {
 public:
  /**
   * @brief Construct initial loader
   * @param connection MySQL connection
   * @param index N-gram index
   * @param doc_store Document store
   * @param table_config Table configuration
   * @param mysql_config MySQL connection configuration (for datetime_timezone)
   * @param build_config Build configuration (batch_size, parallelism)
   */
  InitialLoader(mysql::Connection& connection, index::Index& index, storage::DocumentStore& doc_store,
                config::TableConfig table_config, config::MysqlConfig mysql_config = {},
                config::BuildConfig build_config = {});

  /**
   * @brief Load initial data from MySQL with consistent GTID
   *
   * Opens a consistent snapshot through Connection::StartConsistentSnapshot.
   * On MySQL the GTID is a lower bound read before the snapshot, so commits in
   * between may be replayed but are never skipped; on MariaDB it is the exact
   * position of the snapshot.
   *
   * @param progress_callback Optional progress callback
   * @return Expected<void, Error> on success or error
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> Load(
      const ProgressCallback& progress_callback = {});

  /**
   * @brief Get GTID captured at load time
   *
   * Binlog replication should start from this GTID. On MySQL it is a lower
   * bound captured before the snapshot, so commits that raced with snapshot
   * creation can be replayed but cannot be skipped; on MariaDB it is the exact
   * snapshot position.
   *
   * @return GTID string or empty if not available
   */
  const std::string& GetStartGTID() const { return start_gtid_; }

  /**
   * @brief Get total rows processed
   */
  uint64_t GetProcessedRows() const { return processed_rows_.load(std::memory_order_relaxed); }

  /**
   * @brief Cancel ongoing load
   *
   * Callable from any thread. It also cuts the connection of a running Load(),
   * which may be waiting for the source for as long as its read timeout.
   */
  void Cancel();

  /**
   * @brief Check if load was cancelled
   * @return true if cancelled, false otherwise
   */
  bool IsCancelled() const { return cancelled_; }

  /** Whether the snapshot SELECT was sent to the source during the last Load(). */
  [[nodiscard]] bool SnapshotQuerySent() const { return snapshot_query_sent_.load(std::memory_order_acquire); }

  /** Test seam called immediately before the consistent snapshot starts. */
  void SetBeforeSnapshotHookForTest(std::function<void()> hook) { before_snapshot_hook_for_test_ = std::move(hook); }

 private:
  friend struct internal::InitialLoaderTestAccess;

  mysql::Connection& connection_;
  index::Index& index_;
  storage::DocumentStore& doc_store_;
  config::TableConfig table_config_;
  // Derived once after table_config_ is moved in; row extraction reuses it.
  const std::vector<config::FilterConfig> unified_filter_configs_;
  config::MysqlConfig mysql_config_;
  config::BuildConfig build_config_;

  std::atomic<uint64_t> processed_rows_{0};
  std::atomic<bool> cancelled_{false};
  std::atomic<bool> snapshot_query_sent_{false};
  std::string start_gtid_;  // GTID captured at load time
  std::function<void()> before_snapshot_hook_for_test_;
  std::mutex transport_mutex_;
  mygram::utils::FDGuard transport_;  ///< Socket of the running Load(); guarded by transport_mutex_

  /// Load() without the registration that lets Cancel() interrupt it.
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> LoadSnapshot(
      const ProgressCallback& progress_callback);

  void SetTransport(mygram::utils::FDGuard transport);

  /**
   * @brief Flush accumulated document and index batches to storage
   *
   * Validates batch consistency, adds documents to the document store,
   * assigns doc IDs, and indexes the batch. On error, MySQL transaction
   * cleanup remains the caller's responsibility so an unbuffered result can be
   * released before any ROLLBACK is issued.
   *
   * @param doc_batch Documents to store (cleared on success)
   * @param index_batch Corresponding index entries (cleared on success)
   * @return Expected<void, Error> on success or error
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> FlushBatch(
      std::vector<storage::DocumentStore::DocumentItem>& doc_batch,
      std::vector<index::Index::DocumentItem>& index_batch);

  /**
   * @brief Build SELECT query for initial load
   */
  std::string BuildSelectQuery() const;

  /// Map from field name to column index, built once per query result set
  using FieldIndexMap = std::unordered_map<std::string, int>;

  /**
   * @brief Build a field-name-to-index map from MySQL result fields
   * @param fields MySQL field metadata array
   * @param num_fields Number of fields
   * @return Map from field name to column index
   */
  static FieldIndexMap BuildFieldIndexMap(MYSQL_FIELD* fields, unsigned int num_fields);

  /**
   * @brief Extract text from row using pre-built field index map
   */
  mysql::MaterializedText ExtractText(MYSQL_ROW row, const unsigned long* lengths, MYSQL_FIELD* fields,
                                      const FieldIndexMap& field_map) const;

  /**
   * @brief Extract primary key from row using pre-built field index map
   */
  std::optional<std::string> ExtractPrimaryKey(MYSQL_ROW row, const unsigned long* lengths, MYSQL_FIELD* fields,
                                               const FieldIndexMap& field_map) const;

  /**
   * @brief Extract filter values from row using pre-built field index map
   */
  storage::FilterMap ExtractFilters(MYSQL_ROW row, const unsigned long* lengths, MYSQL_FIELD* fields,
                                    const FieldIndexMap& field_map) const;
};

}  // namespace mygramdb::loader

#endif  // USE_MYSQL
