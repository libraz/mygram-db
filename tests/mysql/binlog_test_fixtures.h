/**
 * @file binlog_test_fixtures.h
 * @brief Shared test fixtures and helpers for binlog reader tests
 */

#ifndef MYGRAM_TESTS_MYSQL_BINLOG_TEST_FIXTURES_H_
#define MYGRAM_TESTS_MYSQL_BINLOG_TEST_FIXTURES_H_

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <utility>

#include "mysql/binlog_reader.h"

#ifdef USE_MYSQL

#include "server/server_stats.h"
#include "server/server_types.h"

namespace mygramdb::mysql {

/**
 * @brief Private members of BinlogReader the reader tests drive or inspect
 *
 * A function here forwards to the member of the same name. A test that can use a public call does.
 */
struct BinlogReaderTestAccess {
  using FailedEvent = BinlogReader::FailedEvent;
  using ProcessingFailureKind = BinlogReader::ProcessingFailureKind;
  using DDLSchemaCheck = BinlogReader::DDLSchemaCheck;
  using PositionEventAction = BinlogReader::PositionEventAction;
  using TableMapAction = BinlogReader::TableMapAction;
  using StreamStartupState = BinlogReader::StreamStartupState;

  template <typename... Args>
  static decltype(auto) ClassifyProcessingFailure(Args&&... args) {
    return BinlogReader::ClassifyProcessingFailure(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ResetProcessingBackoffAfterProgress(Args&&... args) {
    return BinlogReader::ResetProcessingBackoffAfterProgress(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ShouldCloseStreamAfterReadLoop(Args&&... args) {
    return BinlogReader::ShouldCloseStreamAfterReadLoop(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ShouldStopForProcessingFailure(Args&&... args) {
    return BinlogReader::ShouldStopForProcessingFailure(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ShouldStopForRepeatedProcessingFailure(Args&&... args) {
    return BinlogReader::ShouldStopForRepeatedProcessingFailure(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) FailClosedOnUnevaluableReplayWatermark(BinlogReader& reader, Args&&... args) {
    return reader.FailClosedOnUnevaluableReplayWatermark(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) HandleTableMapEvent(BinlogReader& reader, Args&&... args) {
    return reader.HandleTableMapEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) IsMonitoredRowsEventParseFailure(BinlogReader& reader, Args&&... args) {
    return reader.IsMonitoredRowsEventParseFailure(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) MonitoredRowsEventTable(BinlogReader& reader, Args&&... args) {
    return reader.MonitoredRowsEventTable(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ObserveConfiguredTableDdl(BinlogReader& reader, Args&&... args) {
    return reader.ObserveConfiguredTableDdl(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ObservePositionEvent(BinlogReader& reader, Args&&... args) {
    return reader.ObservePositionEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) PopEvent(BinlogReader& reader, Args&&... args) {
    return reader.PopEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ProcessEvent(BinlogReader& reader, Args&&... args) {
    return reader.ProcessEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ProcessQueuedEvent(BinlogReader& reader, Args&&... args) {
    return reader.ProcessQueuedEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) PublishProcessingFailure(BinlogReader& reader, Args&&... args) {
    return reader.PublishProcessingFailure(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) PublishRepeatLimit(BinlogReader& reader, Args&&... args) {
    return reader.PublishRepeatLimit(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) PushEvent(BinlogReader& reader, Args&&... args) {
    return reader.PushEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ReaderThreadFunc(BinlogReader& reader, Args&&... args) {
    return reader.ReaderThreadFunc(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ReconnectBackoffDelayMs(BinlogReader& reader, Args&&... args) {
    return reader.ReconnectBackoffDelayMs(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) RejectUnsafeStatementEvent(BinlogReader& reader, Args&&... args) {
    return reader.RejectUnsafeStatementEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) RejectUnsupportedRuntimeEvent(BinlogReader& reader, Args&&... args) {
    return reader.RejectUnsupportedRuntimeEvent(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) RejectUnsupportedXaTransaction(BinlogReader& reader, Args&&... args) {
    return reader.RejectUnsupportedXaTransaction(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) SetLastError(BinlogReader& reader, Args&&... args) {
    return reader.SetLastError(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) TakeResumePosition(BinlogReader& reader, Args&&... args) {
    return reader.TakeResumePosition(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) UpdateCurrentGTID(BinlogReader& reader, Args&&... args) {
    return reader.UpdateCurrentGTID(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) ValidateSchemaAfterDDL(BinlogReader& reader, Args&&... args) {
    return reader.ValidateSchemaAfterDDL(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) VerifyFetchedFrame(BinlogReader& reader, Args&&... args) {
    return reader.VerifyFetchedFrame(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) WaitForReconnectBackoff(BinlogReader& reader, Args&&... args) {
    return reader.WaitForReconnectBackoff(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) WakeQueueWaiters(BinlogReader& reader, Args&&... args) {
    return reader.WakeQueueWaiters(std::forward<Args>(args)...);
  }
  template <typename... Args>
  static decltype(auto) WorkerThreadFunc(BinlogReader& reader, Args&&... args) {
    return reader.WorkerThreadFunc(std::forward<Args>(args)...);
  }

  static auto& ActiveThreads(BinlogReader& reader) { return reader.active_threads_; }
  static auto& BinlogConnection(BinlogReader& reader) { return reader.binlog_connection_; }
  static auto& BinlogStream(BinlogReader& reader) { return reader.binlog_stream_; }
  static auto& Config(BinlogReader& reader) { return reader.config_; }
  static auto& ConfiguredSchemaBaselines(BinlogReader& reader) { return reader.configured_schema_baselines_; }
  static auto& CurrentGtid(BinlogReader& reader) { return reader.current_gtid_; }
  static auto& EventQueue(BinlogReader& reader) { return reader.event_queue_; }
  static auto& GtidMutex(BinlogReader& reader) { return reader.gtid_mutex_; }
  static auto& LegacyTableContext(BinlogReader& reader) { return reader.legacy_table_context_; }
  static auto& MetadataConnection(BinlogReader& reader) { return reader.metadata_connection_; }
  static auto& PositionState(BinlogReader& reader) { return reader.position_state_; }
  static auto& ProcessingFailureReconnectRequested(BinlogReader& reader) {
    return reader.processing_failure_reconnect_requested_;
  }
  static auto& QueueCv(BinlogReader& reader) { return reader.queue_cv_; }
  static auto& QueueMutex(BinlogReader& reader) { return reader.queue_mutex_; }
  static auto& ReaderThread(BinlogReader& reader) { return reader.reader_thread_; }
  static auto& ReplayObstacles(BinlogReader& reader) { return reader.replay_obstacles_; }
  static auto& Running(BinlogReader& reader) { return reader.running_; }
  static auto& SchemaCache(BinlogReader& reader) { return reader.schema_cache_; }
  static auto& SchemaIncompatible(BinlogReader& reader) { return reader.schema_incompatible_; }
  static auto& ShouldStop(BinlogReader& reader) { return reader.should_stop_; }
  static auto& Starting(BinlogReader& reader) { return reader.starting_; }
  static auto& StreamStartupMutex(BinlogReader& reader) { return reader.stream_startup_mutex_; }
  static auto& StartupState(BinlogReader& reader) { return reader.stream_startup_state_; }
  static auto& TableContexts(BinlogReader& reader) { return reader.table_contexts_; }
  static auto& WorkerFailure(BinlogReader& reader) { return reader.worker_failure_; }
  static auto& WorkerThread(BinlogReader& reader) { return reader.worker_thread_; }
};

}  // namespace mygramdb::mysql

using namespace mygramdb::mysql;
using namespace mygramdb;

namespace binlog_test {

using ReaderAccess = mygramdb::mysql::BinlogReaderTestAccess;

/**
 * @brief Helper that creates a default table configuration for tests
 */
inline config::TableConfig MakeDefaultTableConfig() {
  config::TableConfig table_config;
  table_config.name = "articles";
  table_config.primary_key = "id";
  table_config.text_source.column = "content";

  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config.required_filters.push_back(required_filter);

  config::FilterConfig optional_filter;
  optional_filter.name = "category";
  optional_filter.type = "string";
  table_config.filters.push_back(optional_filter);

  return table_config;
}

/**
 * @brief BinlogReader test fixture providing in-memory dependencies
 */
class BinlogReaderFixture : public ::testing::Test {
 protected:
  BinlogReaderFixture() : connection_(connection_config_), index_(2) {}

  void SetUp() override {
    table_config_ = MakeDefaultTableConfig();
    reader_config_.start_gtid = "ffffffff-0000-0000-0000-000000000001:1-1";
    reader_config_.queue_size = 2;
    reader_config_.reconnect_delay_ms = 10;
    reader_config_.server_id = 12345;

    index_.Clear();
    doc_store_.Clear();
    ResetReader();
  }

  void TearDown() override {
    reader_.reset();
    doc_store_.Clear();
    index_.Clear();
  }

  void ResetReader() {
    config::MysqlConfig mysql_config;
    reader_ =
        std::make_unique<BinlogReader>(connection_, index_, doc_store_, table_config_, mysql_config, reader_config_);
  }

  BinlogEvent MakeEvent(BinlogEventType type, const std::string& pk, int status, const std::string& text = "hello") {
    BinlogEvent event;
    event.type = type;
    event.table_name = table_config_.name;
    event.primary_key = pk;
    event.text = text;
    event.gtid = "ffffffff-0000-0000-0000-000000000001:" + pk;
    event.filters["status"] = static_cast<int64_t>(status);
    event.filters["category"] = std::string("news");
    return event;
  }

  Connection::Config connection_config_;
  Connection connection_;
  index::Index index_;
  storage::DocumentStore doc_store_;
  config::TableConfig table_config_;
  BinlogReader::Config reader_config_;
  std::unique_ptr<BinlogReader> reader_;
};

}  // namespace binlog_test

#endif  // USE_MYSQL

#endif  // MYGRAM_TESTS_MYSQL_BINLOG_TEST_FIXTURES_H_
