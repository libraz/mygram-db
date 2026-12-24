/**
 * @file binlog_reader_core_test.cpp
 * @brief Unit tests for binlog reader - Core lifecycle and queue operations
 */

#include "binlog_event_builder.h"
#include "binlog_test_fixtures.h"
#include "mysql/binlog_event_parser.h"
#include "support/deterministic_gate.h"

#ifdef USE_MYSQL

#include <future>
#include <stdexcept>
#include <string_view>

using namespace binlog_test;

/**
 * @brief Validate Start/Stop lifecycle without a real MySQL connection
 */
TEST_F(BinlogReaderFixture, StartStopLifecycleWithoutConnection) {
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_FALSE(reader_->Start());
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_NE(reader_->GetLastError().find("connection not established"), std::string::npos);

  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());

  // Calling Stop multiple times should be safe
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Ensure Start reports an error when the reader is already running
 */
TEST_F(BinlogReaderFixture, RejectsDoubleStart) {
  ReaderAccess::Running(*reader_) = true;
  EXPECT_FALSE(reader_->Start());
  EXPECT_NE(reader_->GetLastError().find("already running"), std::string::npos);
}

TEST_F(BinlogReaderFixture, IsRunningTracksActiveMutatingThreadsBeforeJoin) {
  // Initially not running
  EXPECT_FALSE(reader_->IsRunning());

  // Simulate running state
  ReaderAccess::Running(*reader_) = true;
  ReaderAccess::ActiveThreads(*reader_) = 2;
  EXPECT_TRUE(reader_->IsRunning());

  // A fatal worker exit requests stop while the reader can still mutate state.
  ReaderAccess::ShouldStop(*reader_) = true;
  ReaderAccess::ActiveThreads(*reader_) = 1;
  EXPECT_TRUE(reader_->IsRunning());

  // Once both threads have actually exited, status is stopped even though
  // Stop() still owns the responsibility to join their thread objects.
  ReaderAccess::ActiveThreads(*reader_) = 0;
  EXPECT_FALSE(reader_->IsRunning());

  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load());
}

TEST_F(BinlogReaderFixture, StartingStateDoesNotChangeThreadLivenessContract) {
  ReaderAccess::Running(*reader_) = true;
  ReaderAccess::Starting(*reader_) = true;
  ReaderAccess::ActiveThreads(*reader_) = 0;

  EXPECT_TRUE(reader_->IsStarting());
  EXPECT_FALSE(reader_->IsRunning());

  ReaderAccess::Starting(*reader_) = false;
  ReaderAccess::Running(*reader_) = false;
}

TEST_F(BinlogReaderFixture, ReconnectBackoffEscalatesAndIsBounded) {
  ReaderAccess::Config(*reader_).reconnect_delay_ms = 25;
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 1), 25);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 2), 50);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 9), 225);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 10), 250);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 11), 250);
}

TEST_F(BinlogReaderFixture, ReconnectBackoffCanBeCancelledByShutdown) {
  ReaderAccess::Config(*reader_).reconnect_delay_ms = 1000;
  mygramdb::testing::DeterministicGate about_to_wait;
  std::atomic<bool> completed_full_delay{true};

  std::thread waiter([&] {
    about_to_wait.ArriveAndWait();
    completed_full_delay.store(ReaderAccess::WaitForReconnectBackoff(*reader_, 10), std::memory_order_release);
  });

  ASSERT_TRUE(about_to_wait.WaitUntilArrived(std::chrono::seconds(2)));
  about_to_wait.Release();
  ReaderAccess::ShouldStop(*reader_).store(true, std::memory_order_release);
  ReaderAccess::QueueCv(*reader_).notify_all();
  waiter.join();

  EXPECT_FALSE(completed_full_delay.load(std::memory_order_acquire));
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
}

TEST_F(BinlogReaderFixture, StopFlagAlwaysWakesAWorkerWaitingInPopEvent) {
  constexpr int kRounds = 500;
  for (int round = 0; round < kRounds; ++round) {
    ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
    std::promise<void> returned;
    auto returned_future = returned.get_future();
    std::thread worker([&] {
      EXPECT_EQ(ReaderAccess::PopEvent(*reader_), nullptr);
      returned.set_value();
    });
    ReaderAccess::ShouldStop(*reader_).store(true, std::memory_order_release);
    ReaderAccess::WakeQueueWaiters(*reader_);
    const bool woke = returned_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    if (!woke) {
      // Release the stranded worker so the failure is reported instead of hanging the suite.
      ReaderAccess::WakeQueueWaiters(*reader_);
    }
    worker.join();
    ASSERT_TRUE(woke) << "worker stayed blocked in PopEvent in round " << round;
  }
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
}

TEST_F(BinlogReaderFixture, RepeatedProcessingFailureAtSameGtidStopsOnThirdReplay) {
  std::string last_failure_gtid;
  int consecutive_failures = 0;

  EXPECT_FALSE(ReaderAccess::ShouldStopForRepeatedProcessingFailure("ffffffff-0000-0000-0000-000000000001:42",
                                                                    last_failure_gtid, consecutive_failures));
  EXPECT_EQ(consecutive_failures, 1);
  EXPECT_FALSE(ReaderAccess::ShouldStopForRepeatedProcessingFailure("ffffffff-0000-0000-0000-000000000001:42",
                                                                    last_failure_gtid, consecutive_failures));
  EXPECT_EQ(consecutive_failures, 2);
  EXPECT_TRUE(ReaderAccess::ShouldStopForRepeatedProcessingFailure("ffffffff-0000-0000-0000-000000000001:42",
                                                                   last_failure_gtid, consecutive_failures));
  EXPECT_EQ(consecutive_failures, 3);

  EXPECT_FALSE(ReaderAccess::ShouldStopForRepeatedProcessingFailure("ffffffff-0000-0000-0000-000000000001:43",
                                                                    last_failure_gtid, consecutive_failures));
  EXPECT_EQ(consecutive_failures, 1) << "a newly applied GTID starts a new retry budget";
}

TEST_F(BinlogReaderFixture, UnsupportedRuntimeEventsStopBeforeGtidAdvance) {
  using mygramdb::mysql::test::BinlogEventBuilder;
  const std::array unsupported_types{
      mybinlog::EventType::kTransactionPayloadEvent,
      mybinlog::EventType::kPartialUpdateRowsEvent,
      mybinlog::EventType::kXaPrepareLogEvent,
      mybinlog::EventType::kMariaDBWriteRowsCompressedEvent,
  };

  for (const auto expected_type : unsupported_types) {
    SCOPED_TRACE(mybinlog::EventTypeName(expected_type));
    auto wire_event = BinlogEventBuilder::BuildHeader(expected_type);
    BinlogEventBuilder::AppendLittleEndian32(wire_event, 0);
    BinlogEventBuilder::FixEventSizeWithChecksum(wire_event);
    const auto decoded_type = static_cast<mybinlog::EventType>(wire_event[4]);

    ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
    reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-17");
    ASSERT_TRUE(ReaderAccess::RejectUnsupportedRuntimeEvent(*reader_, decoded_type));
    EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-17");
    EXPECT_FALSE(reader_->GetLastError().empty());
    // The code is what SYNC reads to decide it must restart past the event
    // rather than replay it; a generic binlog error would be replayed forever.
    EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
    const std::string last_error = reader_->GetLastError();
    // Turning the producing setting off leaves the event in place, so a
    // remediation that stops at the setting describes a recovery that does not
    // work.
    EXPECT_NE(last_error.find("stays in the binlog"), std::string::npos) << last_error;
    EXPECT_NE(last_error.find("SYNC for every replicated table"), std::string::npos) << last_error;
  }
}

TEST(ReplicationPositionStateTest, ReceivedAppliedAndCommittedPositionsRemainDistinct) {
  ReplicationPositionState state;
  state.ObserveReceivedGTID("ffffffff-0000-0000-0000-000000000001:41", true, false);

  EXPECT_EQ(state.received_gtid(), "ffffffff-0000-0000-0000-000000000001:41");
  EXPECT_TRUE(state.reader_transaction_open());
  EXPECT_TRUE(state.ResolveCommitGTID("").empty())
      << "A received GTID must never become committed before a mutation or explicit commit";

  state.RecordAppliedMutation("ffffffff-0000-0000-0000-000000000001:41");
  EXPECT_EQ(state.ResolveCommitGTID(""), "ffffffff-0000-0000-0000-000000000001:41");
  state.ClearPendingAppliedGTID();
  EXPECT_TRUE(state.ResolveCommitGTID("").empty());

  state.ObserveReceivedGTID("1-2-9", false, true);
  EXPECT_TRUE(state.mariadb_standalone_group_open());
  state.CloseMariaDBStandaloneGroup();
  EXPECT_FALSE(state.mariadb_standalone_group_open());
  EXPECT_EQ(state.ResolveCommitGTID("1-2-9"), "1-2-9");
}

TEST_F(BinlogReaderFixture, StreamStartClearsReceivedGtidWithoutReplacingMultiUuidPosition) {
  const std::string applied_position =
      "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50";
  reader_->SetCurrentGTID(applied_position);

  ReaderAccess::PositionState(*reader_).ObserveReceivedGTID("cccccccc-cccc-cccc-cccc-cccccccccccc:7", true, false);
  ReaderAccess::PositionState(*reader_).ResetReceived();

  EXPECT_TRUE(ReaderAccess::PositionState(*reader_).received_gtid().empty());
  EXPECT_FALSE(ReaderAccess::PositionState(*reader_).reader_transaction_open());
  EXPECT_EQ(reader_->GetCurrentGTID(), applied_position)
      << "a saved multi-source position must not become a received transaction GTID";
}

TEST_F(BinlogReaderFixture, ReestablishedConnectionIsNotClosedBeforeNextStreamOpen) {
  EXPECT_FALSE(ReaderAccess::ShouldCloseStreamAfterReadLoop(true));
  EXPECT_TRUE(ReaderAccess::ShouldCloseStreamAfterReadLoop(false));
}

namespace {

/// TABLE_MAP_EVENT whose columns carry no metadata bytes (LONG and unknown codes).
std::vector<uint8_t> BuildBareTableMap(uint64_t table_id, const std::string& database, const std::string& table,
                                       const std::vector<uint8_t>& column_types,
                                       const std::vector<uint8_t>& optional_metadata = {}) {
  using test::BinlogEventBuilder;
  auto buf = BinlogEventBuilder::BuildHeader(mybinlog::EventType::kTableMapEvent);
  BinlogEventBuilder::AppendTableId(buf, table_id);
  BinlogEventBuilder::AppendLittleEndian16(buf, 0);  // flags
  buf.push_back(static_cast<uint8_t>(database.size()));
  buf.insert(buf.end(), database.begin(), database.end());
  buf.push_back(0);
  buf.push_back(static_cast<uint8_t>(table.size()));
  buf.insert(buf.end(), table.begin(), table.end());
  buf.push_back(0);
  BinlogEventBuilder::AppendPackedInt(buf, column_types.size());
  buf.insert(buf.end(), column_types.begin(), column_types.end());
  BinlogEventBuilder::AppendPackedInt(buf, 0);                 // metadata block
  buf.insert(buf.end(), (column_types.size() + 7) / 8, 0x00);  // NULL bitmap
  buf.insert(buf.end(), optional_metadata.begin(), optional_metadata.end());
  BinlogEventBuilder::AppendLittleEndian32(buf, 0);  // checksum placeholder
  BinlogEventBuilder::FixEventSizeWithChecksum(buf);
  return buf;
}

/// TABLE_MAP_EVENT for app.audit_log with an INT and a JSON column (4-byte length prefix).
std::vector<uint8_t> BuildIntJsonTableMap(uint64_t table_id) {
  auto event = BuildBareTableMap(table_id, "app", "audit_log",
                                 {static_cast<uint8_t>(ColumnType::kLong), static_cast<uint8_t>(ColumnType::kJson)});
  // Replace the empty metadata block before the one-byte NULL bitmap and CRC32.
  auto metadata_length = event.end() - sizeof(uint32_t) - 2;
  *metadata_length = 1;
  event.insert(metadata_length + 1, uint8_t{4});  // JSON payload length prefix width
  test::BinlogEventBuilder::FixEventSizeWithChecksum(event);
  test::BinlogEventBuilder::FixChecksum(event);
  return event;
}

/// SIGNEDNESS and COLUMN_NAME blocks for a single signed INT column named "id".
std::vector<uint8_t> SingleIntColumnRowMetadata() {
  constexpr uint8_t kSignedness = 1;
  constexpr uint8_t kColumnName = 4;
  return {kSignedness, 1, 0x00, kColumnName, 3, 2, 'i', 'd'};
}

std::vector<unsigned char> BuildRowsEventHeader(uint64_t table_id) {
  std::vector<unsigned char> event(mygram::constants::kBinlogEventHeaderLen + 6, 0);
  event[4] = static_cast<unsigned char>(mybinlog::EventType::kWriteRowsEvent);
  for (int i = 0; i < 6; ++i) {
    event[mygram::constants::kBinlogEventHeaderLen + i] = static_cast<unsigned char>((table_id >> (i * 8)) & 0xFF);
  }
  return event;
}

}  // namespace

/**
 * @brief A DDL that redefines the configured table does not stop replication by itself.
 *
 * The next TABLE_MAP of the table carries the new column names, signedness and
 * ENUM labels, so nothing is cached on the reader thread to invalidate.
 */
TEST_F(BinlogReaderFixture, ConfiguredTableRedefinitionDdlDoesNotStopReplication) {
  const std::vector<std::string> redefinitions = {
      "CREATE TABLE articles (id BIGINT UNSIGNED PRIMARY KEY, state ENUM('a','b'))",
      "DROP TABLE articles",
      "RENAME TABLE staging TO articles",
      "ALTER TABLE articles MODIFY id BIGINT UNSIGNED",
  };
  for (const auto& query : redefinitions) {
    SCOPED_TRACE(query);
    const auto event = BinlogEvent::CreateDDL(table_config_, query, "ffffffff-0000-0000-0000-000000000001:5");
    ASSERT_NE(event.ddl_type, DDLType::kUnknown);
    EXPECT_TRUE(ReaderAccess::ObserveConfiguredTableDdl(*reader_, event));
    EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  }
}

/**
 * @brief DDL that changes rows without row events stops with the code SYNC restarts past.
 */
TEST_F(BinlogReaderFixture, RowsReplacingDdlStopsWithTheUndecodableCode) {
  const std::vector<std::string> queries = {
      "ALTER TABLE articles DROP PARTITION p0",
      "ALTER TABLE articles TRUNCATE PARTITION p0",
      "ALTER TABLE staging EXCHANGE PARTITION p0 WITH TABLE articles",
      "CREATE OR REPLACE TABLE articles (id BIGINT PRIMARY KEY)",
  };
  for (const auto& query : queries) {
    SCOPED_TRACE(query);
    ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
    reader_->SetCurrentGTID("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-17");
    const auto event = BinlogEvent::CreateDDL(table_config_, query, "3e11fa47-71ca-11e1-9e33-c80aa9429562:18");
    ASSERT_EQ(event.ddl_type, DDLType::kRowsReplaced);

    EXPECT_FALSE(ReaderAccess::ObserveConfiguredTableDdl(*reader_, event));
    EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
    EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
    EXPECT_NE(reader_->GetLastError().find("SYNC for every replicated table"), std::string::npos);
    EXPECT_FALSE(reader_->HasSchemaIncompatibleError());
    EXPECT_EQ(reader_->GetCurrentGTID(), "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-17");
    EXPECT_EQ(reader_->GetQueueSize(), 0U);
  }
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);

  // A table whose SYNC snapshot already covers the DDL replays past it.
  ReaderAccess::LegacyTableContext(*reader_).replay_watermark->snapshot_gtid =
      "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-20";
  const auto covered = BinlogEvent::CreateDDL(table_config_, "ALTER TABLE articles DROP PARTITION p0",
                                              "3e11fa47-71ca-11e1-9e33-c80aa9429562:18");
  EXPECT_TRUE(ReaderAccess::ObserveConfiguredTableDdl(*reader_, covered));
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
}

/**
 * @brief A table id reused by an unreplicated table no longer decodes as the replicated one.
 *
 * Table ids are only unique within one server run, so after a reconnect an
 * unmonitored table can receive an id a monitored table held. Its rows must not
 * be decoded with the monitored table's schema and applied to its index.
 */
TEST_F(BinlogReaderFixture, ReusedTableIdForUnmonitoredTableDropsTheReplicatedMapping) {
  constexpr uint64_t kTableId = 42;
  TableMetadata monitored;
  monitored.table_id = kTableId;
  monitored.database_name = "app";
  monitored.table_name = table_config_.name;
  monitored.columns.resize(1);
  ReaderAccess::SchemaCache(*reader_).RecordTableMap(monitored);
  const auto rows = BuildRowsEventHeader(kTableId);
  ASSERT_TRUE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                             rows.data(), rows.size()));

  const auto table_map = BuildBareTableMap(kTableId, "app", "audit_log", {0x03});
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, table_map.data(), table_map.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);

  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(kTableId), nullptr);
  EXPECT_FALSE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                              rows.data(), rows.size()));
}

/**
 * @brief A JSON column in an unmonitored table neither stops replication nor blocks the next monitored row.
 */
TEST_F(BinlogReaderFixture, UnmonitoredTableWithJsonColumnIsSkippedSilently) {
  using test::BinlogEventBuilder;
  constexpr uint64_t kUnmonitoredTableId = 67;
  constexpr uint64_t kMonitoredTableId = 68;
  table_config_.text_source.column = "id";
  table_config_.required_filters.clear();
  table_config_.filters.clear();
  ResetReader();

  const auto parse_rows = [this](const auto& frame) {
    return BinlogEventParser::ParseBinlogEvent(frame.data(), frame.size(), "ffffffff-0000-0000-0000-000000000001:2",
                                               ReaderAccess::SchemaCache(*reader_).table_maps(),
                                               ReaderAccess::TableContexts(*reader_), nullptr, true);
  };
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto unmonitored = BuildIntJsonTableMap(kUnmonitoredTableId);
  ASSERT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unmonitored.data(), unmonitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(kUnmonitoredTableId), nullptr);

  // Non-NULL INT 7 and binary JSON literal true.
  auto unmonitored_rows = BinlogEventBuilder::BuildWriteRowsV2(kUnmonitoredTableId, 0, 2, {}, 2, {0x03},
                                                               {0x00, 7, 0, 0, 0, 2, 0, 0, 0, 0x04, 0x01});
  BinlogEventBuilder::FixChecksum(unmonitored_rows);
  EXPECT_TRUE(parse_rows(unmonitored_rows).empty());
  EXPECT_FALSE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                              unmonitored_rows.data(), unmonitored_rows.size()));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kSuccess);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_FALSE(reader_->HasSchemaIncompatibleError());

  auto monitored = BuildBareTableMap(kMonitoredTableId, "app", table_config_.name,
                                     {static_cast<uint8_t>(ColumnType::kLong)}, SingleIntColumnRowMetadata());
  BinlogEventBuilder::FixChecksum(monitored);
  ASSERT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, monitored.data(), monitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  auto monitored_rows = BinlogEventBuilder::BuildWriteRowsV2(kMonitoredTableId, 0, 2, {}, 1, {0x01}, {0, 8, 0, 0, 0});
  BinlogEventBuilder::FixChecksum(monitored_rows);
  const auto events = parse_rows(monitored_rows);
  ASSERT_EQ(events.size(), 1U);
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, events.front()));
  EXPECT_TRUE(doc_store_.GetDocId("8").has_value());
  EXPECT_FALSE(doc_store_.GetDocId("7").has_value());
}

/**
 * @brief A monitored TABLE_MAP without full row metadata stops replication naming the setting.
 *
 * The event stays in the binlog as written, so a reconnect would hit the same
 * map: the stop carries the undecodable code and does not retry.
 */
TEST_F(BinlogReaderFixture, MonitoredTableMapWithoutRowMetadataStopsNamingTheSetting) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto bare = BuildBareTableMap(61, "app", table_config_.name, {0x03});

  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, bare.data(), bare.size(), &failure_kind),
            ReaderAccess::TableMapAction::kStop);
  EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
  EXPECT_NE(reader_->GetLastError().find("binlog_row_metadata=FULL"), std::string::npos) << reader_->GetLastError();
  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(61), nullptr);

  // A table that is not replicated needs no metadata.
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
  const auto unmonitored = BuildBareTableMap(62, "app", "audit_log", {0x03});
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unmonitored.data(), unmonitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
}

/**
 * @brief Optional row metadata that does not parse stops a monitored table and is ignored for the rest.
 *
 * The frame has passed its checksum, so reconnecting would deliver the same
 * bytes again: a monitored table stops with the undecodable code instead.
 */
TEST_F(BinlogReaderFixture, UnparsableRowMetadataStopsOnlyAMonitoredTable) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const std::vector<uint8_t> broken = {4};  // COLUMN_NAME type byte without a length

  const auto unmonitored = BuildBareTableMap(65, "app", "audit_log", {0x03}, broken);
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unmonitored.data(), unmonitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));

  const auto monitored = BuildBareTableMap(66, "app", table_config_.name, {0x03}, broken);
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, monitored.data(), monitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kStop);
  EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
}

/**
 * @brief Column names and signedness come from the TABLE_MAP itself.
 */
TEST_F(BinlogReaderFixture, MonitoredTableMapWithFullRowMetadataIsRecordedFromTheEvent) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto full = BuildBareTableMap(63, "app", table_config_.name, {0x03}, SingleIntColumnRowMetadata());

  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, full.data(), full.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  const TableMetadata* recorded = ReaderAccess::SchemaCache(*reader_).table_maps().Get(63);
  ASSERT_NE(recorded, nullptr);
  EXPECT_EQ(recorded->columns[0].name, "id");
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
}

/**
 * @brief TABLE_MAP names are folded by the source, so the match follows lower_case_table_names.
 */
TEST_F(BinlogReaderFixture, TableMapNamesMatchCaseInsensitivelyOnlyWhenTheSourceFoldsCase) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto folded = BuildBareTableMap(64, "app", "ARTICLES", {0x03}, SingleIntColumnRowMetadata());

  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, folded.data(), folded.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(64), nullptr);

  reader_config_.table_names_case_insensitive = true;
  ResetReader();
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, folded.data(), folded.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_NE(ReaderAccess::SchemaCache(*reader_).table_maps().Get(64), nullptr);

  // A missing row map is only a parse failure for a table the reader recognizes.
  const auto rows = BuildRowsEventHeader(64);
  EXPECT_TRUE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                             rows.data(), rows.size()));
}

/**
 * @brief A position a source or a dump reported is used as written, so a hole below a transaction stays open.
 *
 * Taking "uuid:7" for "uuid:1-7" would skip 1 to 6 when they arrive later.
 */
TEST_F(BinlogReaderFixture, APositionWithAHoleIsUsedAsWritten) {
  const std::string source_a = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
  const std::string source_b = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
  const std::string snapshot = source_a + ":1-100," + source_b + ":7";

  reader_->SetCurrentGTID(snapshot);
  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), snapshot);
  reader_config_.start_gtid = snapshot;
  ResetReader();
  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), snapshot);

  for (int sequence = 1; sequence <= 6; ++sequence) {
    SCOPED_TRACE(sequence);
    BinlogEvent event = MakeEvent(BinlogEventType::INSERT, std::to_string(sequence), 1, "text");
    event.gtid = source_b + ":" + std::to_string(sequence);
    const auto covered = GtidPositionCovers(event.gtid, ReaderAccess::TakeResumePosition(*reader_));
    ASSERT_TRUE(covered);
    EXPECT_FALSE(*covered) << "the source would not send it";
    ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, event));
    BinlogEvent commit;
    commit.type = BinlogEventType::COMMIT;
    commit.gtid = event.gtid;
    ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit));
    EXPECT_TRUE(doc_store_.GetDocId(std::to_string(sequence)).has_value());
  }
  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), source_a + ":1-100," + source_b + ":1-7");
}

/**
 * @brief A reopen starts from the applied position with nothing left over from the previous stream.
 *
 * Events still queued would be delivered a second time by the new stream, and a
 * pending partial transaction would trip the commit check of the replay.
 */
TEST_F(BinlogReaderFixture, ReopenDiscardsWhatThePreviousStreamQueued) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  BinlogEvent applied = MakeEvent(BinlogEventType::INSERT, "51", 1, "text");
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, applied));  // leaves 51 pending its COMMIT
  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "52", 1, "text")));
  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "53", 1, "text")));
  ASSERT_EQ(reader_->GetQueueSize(), 2U);

  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), "ffffffff-0000-0000-0000-000000000001:1-50");

  EXPECT_EQ(reader_->GetQueueSize(), 0U);
  // The replay of transaction 52 commits cleanly: nothing of 51 is pending.
  BinlogEvent replay = MakeEvent(BinlogEventType::INSERT, "52", 1, "text");
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, replay));
  BinlogEvent commit;
  commit.type = BinlogEventType::COMMIT;
  commit.gtid = replay.gtid;
  EXPECT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50:52");
}

/**
 * @brief Every stream (re)open forgets table ids.
 */
TEST_F(BinlogReaderFixture, SchemaCacheResetForgetsEveryTableId) {
  TableMetadata monitored;
  monitored.table_id = 7;
  monitored.database_name = "app";
  monitored.table_name = table_config_.name;
  ReaderAccess::SchemaCache(*reader_).RecordTableMap(monitored);
  ReaderAccess::SchemaCache(*reader_).RecordSuppressedTableMap(8);

  ReaderAccess::SchemaCache(*reader_).Reset();

  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Size(), 0U);
  EXPECT_FALSE(ReaderAccess::SchemaCache(*reader_).IsSuppressed(8));
}

/**
 * @brief An intact TABLE_MAP with an unsizable column stops with 2017; a malformed one reconnects with 2008.
 */
TEST_F(BinlogReaderFixture, UnsizableTableMapStopsAndMalformedTableMapReconnects) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;

  const auto unsizable = BuildBareTableMap(51, "app", table_config_.name, {0x03, 0x63});
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unsizable.data(), unsizable.size(), &failure_kind),
            ReaderAccess::TableMapAction::kStop);
  EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
  EXPECT_NE(reader_->GetLastError().find("type code 99"), std::string::npos) << reader_->GetLastError();
  EXPECT_NE(reader_->GetLastError().find("SYNC for every replicated table"), std::string::npos);
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);

  auto truncated = BuildBareTableMap(52, "app", table_config_.name, {0x03, 0x03});
  truncated.resize(mygram::constants::kBinlogEventHeaderLen + 12);
  test::BinlogEventBuilder::FixEventSize(truncated);
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, truncated.data(), truncated.size(), &failure_kind),
            ReaderAccess::TableMapAction::kReconnect);
  EXPECT_EQ(failure_kind, ReaderAccess::ProcessingFailureKind::kDeterministic);
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLBinlogError);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
}

/**
 * @brief Verify Start cleans up stale stopping state
 *
 * When the reader thread self-exits (should_stop_=true, running_=true),
 * Start() should clean up stale state and proceed (failing later at
 * connection validation since there's no real MySQL connection).
 * After failure, running_ must be false so a subsequent Start() can retry.
 */
TEST_F(BinlogReaderFixture, StartCleansUpStaleStoppingState) {
  // Simulate stale stopping state: reader thread self-exited
  ReaderAccess::Running(*reader_) = true;
  ReaderAccess::ShouldStop(*reader_) = true;
  // Threads that already returned still have to be joined before they are dropped.
  ReaderAccess::ReaderThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::WorkerThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::MetadataConnection(*reader_) = std::make_unique<Connection>(connection_config_);

  // Start cleans up stale state, then fails at connection validation
  auto result = reader_->Start();
  EXPECT_FALSE(result);

  // running_ must be false after failed Start() to allow retry
  EXPECT_FALSE(ReaderAccess::Running(*reader_).load());
  EXPECT_EQ(ReaderAccess::ReaderThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::WorkerThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::MetadataConnection(*reader_), nullptr);
}

/**
 * @brief Verify Stop resets should_stop_ flag after completion
 *
 * After Stop() completes, should_stop_ should be reset to false
 * so that subsequent Start() calls work correctly.
 */
TEST_F(BinlogReaderFixture, StopResetsShouldStopFlag) {
  // Simulate running state
  ReaderAccess::Running(*reader_) = true;
  // Threads that already returned still have to be joined before they are dropped.
  ReaderAccess::ReaderThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::WorkerThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::MetadataConnection(*reader_) = std::make_unique<Connection>(connection_config_);

  // Stop should set should_stop_ temporarily and then reset it
  reader_->Stop();

  // After Stop completes, both flags should be false
  EXPECT_FALSE(ReaderAccess::Running(*reader_).load());
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load());
  EXPECT_EQ(ReaderAccess::ReaderThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::WorkerThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::MetadataConnection(*reader_), nullptr);
}

/**
 * @brief Exercise queue push/pop helpers without worker threads
 */
TEST_F(BinlogReaderFixture, PushAndPopEvents) {
  auto first = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1));
  ReaderAccess::PushEvent(*reader_, std::move(first));
  EXPECT_EQ(reader_->GetQueueSize(), 1);

  auto popped = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped, nullptr);
  EXPECT_EQ(popped->primary_key, "1");
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

TEST(BinlogReaderDDLTest, ClassifyTruncateOnlyForTruncateTableStatement) {
  const auto articles = MakeDefaultTableConfig();
  EXPECT_EQ(BinlogEvent::ClassifyDDL("TRUNCATE TABLE articles", articles), DDLType::kTruncate);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("truncate table `articles`", articles), DDLType::kTruncate);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles CHANGE old_col truncate_data TEXT", articles),
            DDLType::kAlter);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles DROP COLUMN truncate_data", articles), DDLType::kAlter);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("SET @noop = 1; DROP TABLE articles", articles), DDLType::kDrop);
  // The type comes from the first statement naming the table, not the first DDL.
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE users ADD COLUMN x INT; DROP TABLE articles", articles),
            DDLType::kDrop);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("TRUNCATE TABLE users", articles), DDLType::kUnknown);
}

TEST(BinlogReaderDDLTest, ClassifyAlterTableRenameAsRename) {
  const auto articles = MakeDefaultTableConfig();
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE staging RENAME TO articles", articles), DDLType::kRename);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles RENAME AS articles_old", articles), DDLType::kRename);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles RENAME COLUMN a TO b", articles), DDLType::kAlter);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles ADD COLUMN c TEXT DEFAULT 'RENAME TO x'", articles),
            DDLType::kAlter);
}

/**
 * @brief Verify PushEvent blocks when queue is full until space becomes available
 */
TEST_F(BinlogReaderFixture, PushBlocksWhenQueueFull) {
  ReaderAccess::Config(*reader_).queue_size = 1;
  auto first = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1));
  ReaderAccess::PushEvent(*reader_, std::move(first));

  std::atomic<bool> second_pushed{false};
  std::thread producer([&] {
    auto second = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1));
    ReaderAccess::PushEvent(*reader_, std::move(second));
    second_pushed.store(true);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_FALSE(second_pushed.load());

  auto popped = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped, nullptr);
  producer.join();
  EXPECT_TRUE(second_pushed.load());

  // Drain queue for subsequent tests
  popped = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped, nullptr);
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

/**
 * @brief Ensure PopEvent blocks until a producer pushes data
 */
TEST_F(BinlogReaderFixture, PopBlocksUntilEventArrives) {
  std::atomic<bool> pop_completed{false};
  std::thread consumer([&] {
    auto event = ReaderAccess::PopEvent(*reader_);
    pop_completed.store(event != nullptr);
    if (event) {
      EXPECT_EQ(event->primary_key, "7");
    }
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_FALSE(pop_completed.load());

  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "7", 1)));
  consumer.join();
  EXPECT_TRUE(pop_completed.load());
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

/**
 * @brief Confirm PopEvent unblocks and returns nullptr when reader is stopped
 */
TEST_F(BinlogReaderFixture, PopReturnsFalseWhenStopping) {
  std::atomic<bool> pop_result{true};
  std::thread consumer([&] {
    auto event = ReaderAccess::PopEvent(*reader_);
    pop_result.store(event == nullptr);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  ReaderAccess::ShouldStop(*reader_) = true;
  ReaderAccess::QueueCv(*reader_).notify_all();

  consumer.join();
  EXPECT_TRUE(pop_result.load());  // Should be nullptr (true) when stopping
  ReaderAccess::ShouldStop(*reader_) = false;
}

/**
 * @brief Test BinlogReader construction
 */
TEST(BinlogReaderTest, Construction) {
  // Create dependencies
  Connection::Config conn_config;
  conn_config.host = "localhost";
  conn_config.user = "test";
  conn_config.password = "test";

  Connection conn(conn_config);

  index::Index idx(1);
  storage::DocumentStore doc_store;

  config::TableConfig table_config;
  table_config.name = "test_table";
  table_config.primary_key = "id";

  BinlogReader::Config reader_config;
  reader_config.start_gtid = "ffffffff-0000-0000-0000-000000000001:1-1";
  reader_config.queue_size = 1000;
  reader_config.server_id = 12345;  // Test server ID

  config::MysqlConfig mysql_config;  // Use default (UTC timezone)
  BinlogReader reader(conn, idx, doc_store, table_config, mysql_config, reader_config);

  // Should construct successfully
  EXPECT_FALSE(reader.IsRunning());
  EXPECT_EQ(reader.GetProcessedEvents(), 0);
  EXPECT_EQ(reader.GetQueueSize(), 0);
}

/**
 * @brief Test BinlogReader initial state
 */
TEST(BinlogReaderTest, InitialState) {
  Connection::Config conn_config;
  Connection conn(conn_config);

  index::Index idx(1);
  storage::DocumentStore doc_store;

  config::TableConfig table_config;
  table_config.name = "test_table";

  BinlogReader::Config reader_config;
  reader_config.start_gtid = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100";
  reader_config.server_id = 12345;  // Test server ID

  config::MysqlConfig mysql_config;  // Use default (UTC timezone)
  BinlogReader reader(conn, idx, doc_store, table_config, mysql_config, reader_config);

  EXPECT_FALSE(reader.IsRunning());
  EXPECT_EQ(reader.GetCurrentGTID(), "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100");
  EXPECT_EQ(reader.GetQueueSize(), 0);
  EXPECT_EQ(reader.GetProcessedEvents(), 0);
}

/**
 * @brief Test BinlogReader config
 */
TEST(BinlogReaderTest, Config) {
  BinlogReader::Config config;

  // Default values
  EXPECT_EQ(config.queue_size, 10000);
  EXPECT_EQ(config.reconnect_delay_ms, 1000);
  EXPECT_EQ(config.server_id, 0);  // Default server_id is 0 (invalid for replication)

  // Custom values
  config.start_gtid = "test:123";
  config.queue_size = 5000;
  config.reconnect_delay_ms = 500;
  config.server_id = 12345;

  EXPECT_EQ(config.start_gtid, "test:123");
  EXPECT_EQ(config.queue_size, 5000);
  EXPECT_EQ(config.reconnect_delay_ms, 500);
  EXPECT_EQ(config.server_id, 12345);
}

/**
 * @brief Test clean shutdown sequence without threads running
 *
 * Verifies that Stop() can be called safely even when threads are not running,
 * and that internal connection cleanup happens in the correct order.
 */
TEST_F(BinlogReaderFixture, CleanShutdownWithoutThreads) {
  // Stop should be safe even when not running
  EXPECT_FALSE(reader_->IsRunning());
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());

  // Multiple stops should be safe
  reader_->Stop();
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Test shutdown sequence with active queue operations
 *
 * This test simulates threads blocked on queue operations and verifies
 * that Stop() properly unblocks them and allows clean shutdown.
 */
TEST_F(BinlogReaderFixture, ShutdownUnblocksQueueOperations) {
  std::atomic<bool> pop_finished{false};
  std::atomic<bool> push_finished{false};

  // Start thread blocked on Pop (queue is empty)
  std::thread pop_thread([&] {
    auto event = ReaderAccess::PopEvent(*reader_);  // Should block since queue is empty
    pop_finished.store(event != nullptr);
  });

  // Give pop thread time to block on empty queue
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_FALSE(pop_finished.load());

  // Fill queue to capacity
  ReaderAccess::Config(*reader_).queue_size = 1;
  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1)));

  // Wait for pop thread to consume the item
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // Start thread blocked on Push (queue should fill up again)
  std::thread push_thread([&] {
    ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1)));
    push_finished.store(true);
  });

  // Give push thread time to complete (queue has space)
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // Stop should unblock any remaining operations
  reader_->Stop();

  pop_thread.join();
  push_thread.join();

  EXPECT_TRUE(pop_finished.load());
  EXPECT_TRUE(push_finished.load());

  // Reset state for cleanup
  ReaderAccess::ShouldStop(*reader_) = false;
}

/**
 * @brief Test that binlog_connection_ is properly cleaned up
 *
 * Verifies the critical shutdown sequence fix: threads must complete
 * (including mysql_binlog_close) before mysql_close is called.
 */
TEST_F(BinlogReaderFixture, BinlogConnectionCleanupOrder) {
  // Create a mock scenario where binlog_connection_ exists and reader is running
  Connection::Config binlog_config = connection_config_;
  ReaderAccess::BinlogConnection(*reader_) = std::make_unique<Connection>(binlog_config);
  ReaderAccess::Running(*reader_) = true;  // Simulate running state

  // Verify connection exists
  EXPECT_NE(ReaderAccess::BinlogConnection(*reader_), nullptr);

  // Call Stop - this should properly clean up the connection
  // without double-free or use-after-free errors
  reader_->Stop();

  // Connection should be destroyed
  EXPECT_EQ(ReaderAccess::BinlogConnection(*reader_), nullptr);
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Test rapid start/stop cycles
 *
 * Verifies that the reader can handle rapid start/stop sequences
 * without deadlocks or memory corruption.
 */
TEST_F(BinlogReaderFixture, RapidStartStopCycles) {
  // Rapid stop calls (without start)
  for (int i = 0; i < 5; i++) {
    reader_->Stop();
    EXPECT_FALSE(reader_->IsRunning());
  }

  // Should still be in a valid state
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

/**
 * @brief Test destructor cleanup
 *
 * Verifies that BinlogReader destructor properly calls Stop()
 * and cleans up all resources.
 */
TEST(BinlogReaderTest, DestructorCallsStop) {
  Connection::Config conn_config;
  Connection conn(conn_config);

  index::Index idx(1);
  storage::DocumentStore doc_store;

  config::TableConfig table_config;
  table_config.name = "test_table";

  BinlogReader::Config reader_config;
  reader_config.start_gtid = "ffffffff-0000-0000-0000-000000000001:1-1";
  reader_config.server_id = 12345;  // Test server ID

  // Create reader in a scope
  {
    config::MysqlConfig mysql_config;  // Use default (UTC timezone)
    BinlogReader reader(conn, idx, doc_store, table_config, mysql_config, reader_config);
    EXPECT_FALSE(reader.IsRunning());

    // Simulate having a binlog connection
    Connection::Config binlog_config = conn_config;
    ReaderAccess::BinlogConnection(reader) = std::make_unique<Connection>(binlog_config);

    // Destructor will be called here and should clean up properly
  }

  // If we reach here without crash/hang, the test passes
  SUCCEED();
}

TEST_F(BinlogReaderFixture, MySqlCurrentGtidTracksAllUuids) {
  reader_->SetCurrentGTID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:51"));
  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-51");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "cccccccc-cccc-cccc-cccc-cccccccccccc:7"));
  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-51,"
            "cccccccc-cccc-cccc-cccc-cccccccccccc:7");
}

TEST_F(BinlogReaderFixture, MySqlCurrentGtidPromotesSingleGtidToSet) {
  reader_->SetCurrentGTID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:7"));

  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:7");
}

TEST_F(BinlogReaderFixture, MySqlCurrentGtidMergesTaggedGtidWithoutDroppingUuids) {
  reader_->SetCurrentGTID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "cccccccc-cccc-cccc-cccc-cccccccccccc:release_2026:7"));

  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50,"
            "cccccccc-cccc-cccc-cccc-cccccccccccc:release_2026:7");
}

TEST_F(BinlogReaderFixture, MariaDbCurrentGtidTracksAllDomains) {
  reader_->SetCurrentGTID("0-1-10,1-2-20");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "1-2-21"));
  EXPECT_EQ(reader_->GetCurrentGTID(), "0-1-10,1-2-21");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "2-3-5"));
  EXPECT_EQ(reader_->GetCurrentGTID(), "0-1-10,1-2-21,2-3-5");
}

TEST_F(BinlogReaderFixture, MariaDbCurrentGtidDoesNotRegressDomainSequence) {
  reader_->SetCurrentGTID("0-1-10,1-2-20");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "0-1-9"));

  EXPECT_EQ(reader_->GetCurrentGTID(), "0-1-10,1-2-20");
}

TEST_F(BinlogReaderFixture, InvalidGtidMergeReturnsErrorWithoutAdvancingAppliedPosition) {
  const std::string initial = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50";
  reader_->SetCurrentGTID(initial);

  auto result = ReaderAccess::UpdateCurrentGTID(*reader_, "not-a-gtid");

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidGTID);
  EXPECT_EQ(reader_->GetCurrentGTID(), initial);
}

// ===========================================================================
// Tests moved from binlog_reader_bug_fixes_test.cpp
// ===========================================================================

/**
 * @brief An uninterrupted reconnect wait tells the reader loop to keep going
 *
 * The reader loop only leaves its reconnection cycle when a stop was requested.
 * A backoff that simply elapses reports that the loop should continue, so an
 * idle connection cannot end replication.
 */
TEST_F(BinlogReaderFixture, ReaderThreadContinuesOnNormalIdle) {
  ReaderAccess::Config(*reader_).reconnect_delay_ms = 20;
  ASSERT_FALSE(ReaderAccess::ShouldStop(*reader_).load());

  const auto started = std::chrono::steady_clock::now();
  const bool keep_going = ReaderAccess::WaitForReconnectBackoff(*reader_, 1);
  const auto elapsed = std::chrono::steady_clock::now() - started;

  EXPECT_TRUE(keep_going) << "an elapsed backoff must not end the reader loop";
  EXPECT_GE(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count(), 20)
      << "the backoff returned before the configured delay";

  // A stop request answers the same call with "leave the loop".
  ReaderAccess::ShouldStop(*reader_) = true;
  EXPECT_FALSE(ReaderAccess::WaitForReconnectBackoff(*reader_, 1)) << "a requested stop must end the reader loop";
  ReaderAccess::ShouldStop(*reader_) = false;
}

/**
 * @brief GTID is not updated when ProcessEvent fails
 *
 * When ProcessEvent() returns false, the GTID should NOT be updated.
 * This prevents data loss on reconnect.
 */
TEST_F(BinlogReaderFixture, GtidNotUpdatedOnProcessEventFailure) {
  reader_config_.queue_size = 100;
  ResetReader();

  // Set initial GTID
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-100");
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-100");

  // Create an event with GTID "ffffffff-0000-0000-0000-000000000001:101"
  auto event = MakeEvent(BinlogEventType::INSERT, "101", 1, "test text");
  event.gtid = "ffffffff-0000-0000-0000-000000000001:101";

  // Call ProcessEvent
  bool result = ReaderAccess::ProcessEvent(*reader_, event);

  // If ProcessEvent failed, GTID should remain at original value
  if (!result) {
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-100")
        << "GTID was updated despite ProcessEvent failure";
  }
}

/**
 * @brief Worker thread only updates GTID on successful event processing
 *
 * Simulates the worker thread behavior and verifies that GTID is only
 * updated on successful event processing.
 */
TEST_F(BinlogReaderFixture, WorkerThreadGtidUpdateOnlyOnSuccess) {
  reader_config_.queue_size = 100;
  ResetReader();

  // Set initial state
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  uint64_t initial_processed = reader_->GetProcessedEvents();

  // Create and push a test event
  auto event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "51", 0, "text"));
  event->gtid = "ffffffff-0000-0000-0000-000000000001:51";

  // Push event to queue
  ReaderAccess::PushEvent(*reader_, std::move(event));
  EXPECT_EQ(reader_->GetQueueSize(), 1);

  // Pop and process manually (simulating worker thread)
  auto popped_event = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped_event, nullptr);

  // Process the event. DML success is not enough to advance GTID; the worker
  // waits for the transaction commit marker.
  bool success = ReaderAccess::ProcessQueuedEvent(*reader_, *popped_event);

  if (success) {
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");
    EXPECT_EQ(reader_->GetProcessedEvents(), initial_processed + 1);

    BinlogEvent commit_event;
    commit_event.type = BinlogEventType::COMMIT;
    commit_event.gtid = popped_event->gtid;
    EXPECT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit_event));
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
  } else {
    // Should NOT update GTID
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50")
        << "GTID should not be updated on ProcessEvent failure";
    EXPECT_EQ(reader_->GetProcessedEvents(), initial_processed)
        << "processed_events should not be incremented on failure";
  }
}

TEST_F(BinlogReaderFixture, DmlGtidAdvancesOnlyAtCommitBoundary) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  uint64_t initial_processed = reader_->GetProcessedEvents();

  BinlogEvent event = MakeEvent(BinlogEventType::INSERT, "51", 1, "text");
  event.gtid = "ffffffff-0000-0000-0000-000000000001:51";

  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, event));
  EXPECT_EQ(reader_->GetProcessedEvents(), initial_processed + 1);
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");

  BinlogEvent commit_event;
  commit_event.type = BinlogEventType::COMMIT;
  commit_event.gtid = "ffffffff-0000-0000-0000-000000000001:51";
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit_event));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
}

TEST_F(BinlogReaderFixture, MismatchedCommitDoesNotDiscardPendingAppliedPosition) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  BinlogEvent event = MakeEvent(BinlogEventType::INSERT, "51", 1, "text");
  event.gtid = "ffffffff-0000-0000-0000-000000000001:51";
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, event));

  BinlogEvent mismatched_commit;
  mismatched_commit.type = BinlogEventType::COMMIT;
  mismatched_commit.gtid = "ffffffff-0000-0000-0000-000000000001:52";
  EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, mismatched_commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");

  BinlogEvent matching_commit;
  matching_commit.type = BinlogEventType::COMMIT;
  matching_commit.gtid = "ffffffff-0000-0000-0000-000000000001:51";
  EXPECT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, matching_commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
}

TEST_F(BinlogReaderFixture, PendingCommitPositionIsSerializedWithExplicitPositionReset) {
  BinlogEvent event = MakeEvent(BinlogEventType::DELETE, "missing", 1, "text");
  std::atomic<bool> processing_succeeded{true};

  std::thread worker([&] {
    for (int sequence = 1; sequence <= 20; ++sequence) {
      event.gtid = "ffffffff-0000-0000-0000-000000000001:" + std::to_string(sequence);
      if (!ReaderAccess::ProcessQueuedEvent(*reader_, event)) {
        processing_succeeded.store(false, std::memory_order_release);
        return;
      }
    }
  });
  std::thread position_resetter([&] {
    for (int sequence = 1000; sequence < 1020; ++sequence) {
      reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-" + std::to_string(sequence));
    }
  });
  worker.join();
  position_resetter.join();
  ASSERT_TRUE(processing_succeeded.load(std::memory_order_acquire));

  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-2000");
  BinlogEvent commit;
  commit.type = BinlogEventType::COMMIT;
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-2000")
      << "SetCurrentGTID must atomically clear any worker-owned pending transaction";
}

TEST_F(BinlogReaderFixture, DdlGtidAdvancesImmediatelyAfterSuccess) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");

  BinlogEvent ddl_event = BinlogEvent::CreateDDL(table_config_, "TRUNCATE TABLE articles");
  ddl_event.gtid = "ffffffff-0000-0000-0000-000000000001:51";

  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, ddl_event));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
}

TEST_F(BinlogReaderFixture, UnsafeDdlDoesNotAdvanceGtidAndRequiresExplicitRecovery) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  BinlogEvent ddl_event = BinlogEvent::CreateDDL(table_config_, "RENAME TABLE articles TO articles_v2");
  ddl_event.gtid = "ffffffff-0000-0000-0000-000000000001:51";

  EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, ddl_event));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");
  EXPECT_TRUE(reader_->HasSchemaIncompatibleError());
  EXPECT_NE(reader_->GetLastError().find("SCHEMA_INCOMPATIBLE"), std::string::npos);

  auto restart_without_rebuild = reader_->Start();
  EXPECT_FALSE(restart_without_rebuild);
  EXPECT_NE(reader_->GetLastError().find("requires SYNC"), std::string::npos);

  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-60");
  EXPECT_FALSE(reader_->HasSchemaIncompatibleError());
  EXPECT_TRUE(reader_->GetLastError().empty());
}

TEST_F(BinlogReaderFixture, AlterOnAConfiguredTableIsComparedAgainstTheStartupBaseline) {
  ReaderAccess::ConfiguredSchemaBaselines(*reader_).emplace(table_config_.name, ConfiguredTableSchema{});

  BinlogEvent later = BinlogEvent::CreateDDL(table_config_, "ALTER TABLE articles ADD COLUMN note INT");
  later.gtid = "ffffffff-0000-0000-0000-000000000001:61";

  // The comparison itself needs the metadata connection, which this fixture has not opened.
  EXPECT_EQ(ReaderAccess::ValidateSchemaAfterDDL(*reader_, later), ReaderAccess::DDLSchemaCheck::kRetryableFailure);
  EXPECT_FALSE(reader_->HasSchemaIncompatibleError());
}

TEST_F(BinlogReaderFixture, DroppedDatabaseStopsLikeADroppedTable) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  config::TableConfig in_app = table_config_;
  in_app.database = "app";
  BinlogEvent ddl_event = BinlogEvent::CreateDDL(in_app, "DROP SCHEMA IF EXISTS app");
  ASSERT_EQ(ddl_event.ddl_type, DDLType::kDropDatabase);
  ddl_event.gtid = "ffffffff-0000-0000-0000-000000000001:51";

  EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, ddl_event));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");
  EXPECT_TRUE(reader_->HasSchemaIncompatibleError());
  EXPECT_NE(reader_->GetLastError().find("database was dropped"), std::string::npos) << reader_->GetLastError();
}

/**
 * @brief ALTER TABLE ... RENAME in either direction halts replication as a rename.
 *
 * Swapping another table in under the configured name must not be treated as a
 * compatible ALTER, and renaming the configured table away must report the
 * rename rather than a failed schema read of a table that no longer exists.
 */
TEST_F(BinlogReaderFixture, AlterTableRenameHaltsWithTheRenameDiagnosticInBothDirections) {
  const std::vector<std::string> queries = {
      "ALTER TABLE staging RENAME TO articles",
      "ALTER TABLE staging ADD COLUMN marker INT, RENAME AS articles",
      "ALTER TABLE articles RENAME TO articles_old",
      "alter table `articles` rename `articles_old`",
  };

  for (const auto& query : queries) {
    reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
    auto buffer = test::BinlogEventBuilder::BuildQueryEvent("testdb", query);
    TableMetadataCache cache;
    const std::unordered_map<std::string, server::TableContext*> table_contexts;
    auto events =
        BinlogEventParser::ParseBinlogEvent(buffer.data(), buffer.size(), "ffffffff-0000-0000-0000-000000000001:51",
                                            cache, table_contexts, &table_config_, false);
    ASSERT_EQ(events.size(), 1U) << query;
    ASSERT_EQ(events[0].ddl_type, DDLType::kRename) << query;

    EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, events[0])) << query;
    EXPECT_TRUE(reader_->HasSchemaIncompatibleError()) << query;
    EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLInvalidSchema) << query;
    EXPECT_NE(reader_->GetLastError().find("configured table was renamed"), std::string::npos)
        << query << ": " << reader_->GetLastError();
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50") << query;
  }
}

TEST(BinlogReaderQueryErrors, TransientServerQueryErrorsAreRetriedNotLatchedIncompatible) {
  using mygramdb::mysql::internal::ClassifyQueryErrorCode;

  for (const unsigned int native_error : {1053U, 1152U, 1158U, 1159U, 1160U, 1161U, 1927U, 4031U, 1317U, 1213U}) {
    EXPECT_TRUE(mygramdb::mysql::IsTransientSourceError(ClassifyQueryErrorCode(native_error))) << native_error;
  }
  EXPECT_FALSE(mygramdb::mysql::IsTransientSourceError(ClassifyQueryErrorCode(1146)));
}

TEST_F(BinlogReaderFixture, ProcessingFailureClassificationPreservesTransportFailures) {
  using ErrorCode = mygram::utils::ErrorCode;
  using FailureKind = ReaderAccess::ProcessingFailureKind;

  EXPECT_EQ(ReaderAccess::ClassifyProcessingFailure(ErrorCode::kMySQLConnectionFailed),
            FailureKind::kTransientTransport);
  EXPECT_EQ(ReaderAccess::ClassifyProcessingFailure(ErrorCode::kMySQLDisconnected), FailureKind::kTransientTransport);
  EXPECT_EQ(ReaderAccess::ClassifyProcessingFailure(ErrorCode::kMySQLTimeout), FailureKind::kTransientTransport);
  EXPECT_EQ(ReaderAccess::ClassifyProcessingFailure(ErrorCode::kMySQLQueryFailed), FailureKind::kDeterministic);
  EXPECT_EQ(ReaderAccess::ClassifyProcessingFailure(ErrorCode::kInternalError), FailureKind::kDeterministic);
}

TEST_F(BinlogReaderFixture, TransientProcessingFailuresDoNotConsumeDeterministicReplayBudget) {
  using FailureKind = ReaderAccess::ProcessingFailureKind;
  std::string last_failure_gtid;
  int consecutive_failures = 0;

  EXPECT_FALSE(ReaderAccess::ShouldStopForProcessingFailure(
      FailureKind::kDeterministic, "ffffffff-0000-0000-0000-000000000001:10", last_failure_gtid, consecutive_failures));
  EXPECT_FALSE(ReaderAccess::ShouldStopForProcessingFailure(
      FailureKind::kDeterministic, "ffffffff-0000-0000-0000-000000000001:10", last_failure_gtid, consecutive_failures));
  for (int attempt = 0; attempt < 5; ++attempt) {
    EXPECT_FALSE(ReaderAccess::ShouldStopForProcessingFailure(FailureKind::kTransientTransport,
                                                              "ffffffff-0000-0000-0000-000000000001:10",
                                                              last_failure_gtid, consecutive_failures));
  }
  EXPECT_EQ(last_failure_gtid, "ffffffff-0000-0000-0000-000000000001:10");
  EXPECT_EQ(consecutive_failures, 2);

  EXPECT_TRUE(ReaderAccess::ShouldStopForProcessingFailure(
      FailureKind::kDeterministic, "ffffffff-0000-0000-0000-000000000001:10", last_failure_gtid, consecutive_failures));
}

TEST_F(BinlogReaderFixture, ProcessingRecoveryBackoffResetsOnlyAfterAppliedGtidProgress) {
  std::string last_recovery_gtid = "ffffffff-0000-0000-0000-000000000001:10";
  int reconnect_attempt = 4;

  ReaderAccess::ResetProcessingBackoffAfterProgress("ffffffff-0000-0000-0000-000000000001:10", last_recovery_gtid,
                                                    reconnect_attempt);
  EXPECT_EQ(reconnect_attempt, 4);

  ReaderAccess::ResetProcessingBackoffAfterProgress("ffffffff-0000-0000-0000-000000000001:11", last_recovery_gtid,
                                                    reconnect_attempt);
  EXPECT_EQ(last_recovery_gtid, "ffffffff-0000-0000-0000-000000000001:11");
  EXPECT_EQ(reconnect_attempt, 0);
}

TEST_F(BinlogReaderFixture, PublishedDeterministicFailureIsNotDowngradedByTransientFailure) {
  using FailureKind = ReaderAccess::ProcessingFailureKind;

  ReaderAccess::PublishProcessingFailure(*reader_, FailureKind::kDeterministic);
  ReaderAccess::PublishProcessingFailure(*reader_, FailureKind::kTransientTransport);

  EXPECT_EQ(ReaderAccess::ProcessingFailureReconnectRequested(*reader_).load(std::memory_order_acquire),
            FailureKind::kDeterministic);
}

/**
 * @brief Pending events are processed during shutdown
 *
 * When Stop() is called, the worker thread processes all remaining events
 * in the queue before exiting.
 */
TEST_F(BinlogReaderFixture, PendingEventsProcessedDuringShutdown) {
  reader_config_.queue_size = 100;
  ResetReader();

  auto event1 = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1, "text1"));
  auto event2 = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1, "text2"));
  auto event3 = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "3", 1, "text3"));

  ReaderAccess::PushEvent(*reader_, std::move(event1));
  ReaderAccess::PushEvent(*reader_, std::move(event2));
  ReaderAccess::PushEvent(*reader_, std::move(event3));
  EXPECT_EQ(reader_->GetQueueSize(), 3);

  ReaderAccess::ShouldStop(*reader_) = true;

  // PopEvent should still return events when queue is not empty during shutdown
  auto popped1 = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped1, nullptr);
  EXPECT_EQ(popped1->primary_key, "1");

  auto popped2 = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped2, nullptr);
  EXPECT_EQ(popped2->primary_key, "2");

  auto popped3 = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped3, nullptr);
  EXPECT_EQ(popped3->primary_key, "3");

  // Now queue is empty and should_stop is true: PopEvent returns nullptr
  auto popped4 = ReaderAccess::PopEvent(*reader_);
  EXPECT_EQ(popped4, nullptr);
}

/**
 * @brief Multiple Stop() calls are handled safely without use-after-free
 */
TEST_F(BinlogReaderFixture, MultipleStopCallsSafe) {
  reader_->Stop();
  reader_->Stop();
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Concurrent Stop() calls from multiple threads are safe
 */
TEST_F(BinlogReaderFixture, ConcurrentStopCallsSafe) {
  std::vector<std::thread> threads;
  const int num_threads = 10;
  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([this]() { reader_->Stop(); });
  }
  for (auto& t : threads) {
    t.join();
  }
  EXPECT_FALSE(reader_->IsRunning());
}

// ===========================================================================
// ConvertSingleGtidToRange tests
// ===========================================================================

/**
 * @brief Test ConvertSingleGtidToRange with single GTID
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeBasic) {
  // Single GTID "ffffffff-0000-0000-0000-000000000001:101" should be converted to
  // "ffffffff-0000-0000-0000-000000000001:1-101"
  std::string result = BinlogReader::ConvertSingleGtidToRange("61d5b289-bccc-11f0-b921-cabbb4ee51f6:101");
  EXPECT_EQ(result, "61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-101");
}

/**
 * @brief Test ConvertSingleGtidToRange with range GTID (no conversion)
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWithRange) {
  // Range GTID should pass through unchanged
  std::string result = BinlogReader::ConvertSingleGtidToRange("61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-100");
  EXPECT_EQ(result, "61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-100");
}

/**
 * @brief Test ConvertSingleGtidToRange with multi-UUID GTID of ranges
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWithMultiUuid) {
  // Every entry is already a range, so each passes through unchanged
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:1-100,uuid2:1-50");
  EXPECT_EQ(result, "uuid1:1-100,uuid2:1-50");
}

/**
 * @brief Test ConvertSingleGtidToRange converts each entry of a multi-UUID set
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeConvertsEveryMultiUuidEntry) {
  // Single transaction numbers become ranges entry by entry; already-range
  // entries in the same set keep their value
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:101,uuid2:1-50,uuid3:7");
  EXPECT_EQ(result, "uuid1:1-101,uuid2:1-50,uuid3:1-7");
}

/**
 * @brief Test ConvertSingleGtidToRange with empty string
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeEmpty) {
  std::string result = BinlogReader::ConvertSingleGtidToRange("");
  EXPECT_EQ(result, "");
}

/**
 * @brief Test ConvertSingleGtidToRange with transaction 1
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeTransaction1) {
  // Edge case: transaction 1 -> "ffffffff-0000-0000-0000-000000000001:1-1"
  std::string result = BinlogReader::ConvertSingleGtidToRange("00000000-0000-0000-0000-000000000001:1");
  EXPECT_EQ(result, "00000000-0000-0000-0000-000000000001:1-1");
}

/**
 * @brief Test ConvertSingleGtidToRange with multi-UUID where entries need conversion
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeMultiUuidWithSingleGno) {
  // Multi-UUID GTID where individual entries are single GNOs should be converted
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:101,uuid2:50");
  EXPECT_EQ(result, "uuid1:1-101,uuid2:1-50");
}

/**
 * @brief Test ConvertSingleGtidToRange with multi-UUID mixed entries
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeMultiUuidMixed) {
  // Mix of range and single GNO entries
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:1-100,uuid2:50");
  EXPECT_EQ(result, "uuid1:1-100,uuid2:1-50");
}

/**
 * @brief A bare tagged GTID (UUID:TAG:GNO) means "up to GNO", like an untagged one
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWidensTaggedEntries) {
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:101,uuid2:tag1:50");
  EXPECT_EQ(result, "uuid1:1-101,uuid2:tag1:1-50");
}

/**
 * @brief Test ConvertSingleGtidToRange with multiple intervals (no conversion)
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWithMultipleIntervals) {
  // Multiple intervals use colon separator - should pass through
  std::string result = BinlogReader::ConvertSingleGtidToRange("61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-3:5-7");
  EXPECT_EQ(result, "61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-3:5-7");
}

TEST_F(BinlogReaderFixture, ProcessingFailureRequestsReconnectAndDropsQueuedEvents) {
  server::TableContext broken_context;
  broken_context.name = "broken";
  broken_context.config = table_config_;
  broken_context.config.name = "broken";
  broken_context.index.reset();
  broken_context.doc_store.reset();

  ReaderAccess::TableContexts(*reader_)["broken"] = &broken_context;
  ReaderAccess::CurrentGtid(*reader_) = "ffffffff-0000-0000-0000-000000000001:1";

  auto failing_event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1));
  failing_event->table_name = "broken";
  failing_event->gtid = "ffffffff-0000-0000-0000-000000000001:2";
  auto later_event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "3", 1));
  later_event->table_name = "broken";
  later_event->gtid = "ffffffff-0000-0000-0000-000000000001:3";

  {
    std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
    ReaderAccess::EventQueue(*reader_).push(std::move(failing_event));
    ReaderAccess::EventQueue(*reader_).push(std::move(later_event));
  }
  ReaderAccess::QueueCv(*reader_).notify_one();

  std::thread worker([this]() { ReaderAccess::WorkerThreadFunc(*reader_); });

  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (ReaderAccess::ProcessingFailureReconnectRequested(*reader_).load(std::memory_order_acquire) ==
             ReaderAccess::ProcessingFailureKind::kNone &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  EXPECT_EQ(ReaderAccess::ProcessingFailureReconnectRequested(*reader_).load(std::memory_order_acquire),
            ReaderAccess::ProcessingFailureKind::kDeterministic);
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1");
  EXPECT_EQ(reader_->GetQueueSize(), 0U);

  ReaderAccess::ShouldStop(*reader_) = true;
  ReaderAccess::QueueCv(*reader_).notify_all();
  worker.join();
  ReaderAccess::ShouldStop(*reader_) = false;
}

TEST_F(BinlogReaderFixture, WorkerThreadExceptionStopsReplicationWithoutTerminatingProcess) {
  server::TableContext broken_context;
  broken_context.name = "broken";
  broken_context.config = table_config_;
  broken_context.config.name = "broken";
  broken_context.index.reset();
  broken_context.doc_store.reset();
  ReaderAccess::TableContexts(*reader_)["broken"] = &broken_context;
  reader_->SetAfterProcessingFailurePublishedHookForTest([]() { throw std::runtime_error("injected worker failure"); });

  auto failing_event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1));
  failing_event->table_name = "broken";
  {
    std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
    ReaderAccess::EventQueue(*reader_).push(std::move(failing_event));
  }
  ReaderAccess::QueueCv(*reader_).notify_one();

  std::thread worker([this]() { ReaderAccess::WorkerThreadFunc(*reader_); });
  worker.join();
  reader_->SetAfterProcessingFailurePublishedHookForTest({});

  EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_NE(reader_->GetLastError().find("injected worker failure"), std::string::npos);
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
}

TEST_F(BinlogReaderFixture, MidTransactionFailureDoesNotAdvanceGtidToFailedTransaction) {
  server::TableContext broken_context;
  broken_context.name = "broken";
  broken_context.config = table_config_;
  broken_context.config.name = "broken";
  broken_context.index.reset();
  broken_context.doc_store.reset();

  ReaderAccess::TableContexts(*reader_)["broken"] = &broken_context;
  ReaderAccess::CurrentGtid(*reader_) = "ffffffff-0000-0000-0000-000000000001:1";

  auto first_event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1, "first row"));
  first_event->gtid = "ffffffff-0000-0000-0000-000000000001:2";

  auto failing_event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "3", 1, "second row"));
  failing_event->table_name = "broken";
  failing_event->gtid = "ffffffff-0000-0000-0000-000000000001:2";

  auto commit_event = std::make_unique<BinlogEvent>();
  commit_event->type = BinlogEventType::COMMIT;
  commit_event->gtid = "ffffffff-0000-0000-0000-000000000001:2";

  {
    std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
    ReaderAccess::EventQueue(*reader_).push(std::move(first_event));
    ReaderAccess::EventQueue(*reader_).push(std::move(failing_event));
    ReaderAccess::EventQueue(*reader_).push(std::move(commit_event));
  }
  ReaderAccess::QueueCv(*reader_).notify_one();

  std::thread worker([this]() { ReaderAccess::WorkerThreadFunc(*reader_); });

  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (ReaderAccess::ProcessingFailureReconnectRequested(*reader_).load(std::memory_order_acquire) ==
             ReaderAccess::ProcessingFailureKind::kNone &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  EXPECT_EQ(ReaderAccess::ProcessingFailureReconnectRequested(*reader_).load(std::memory_order_acquire),
            ReaderAccess::ProcessingFailureKind::kDeterministic);
  EXPECT_TRUE(doc_store_.GetDocId("2").has_value()) << "first row was applied before the mid-transaction failure";
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1")
      << "failed transaction GTID must not be persisted before XID";
  EXPECT_EQ(reader_->GetQueueSize(), 0U) << "commit marker and later rows must be discarded after failure";
  {
    std::scoped_lock lock(ReaderAccess::GtidMutex(*reader_));
    EXPECT_TRUE(ReaderAccess::PositionState(*reader_).ResolveCommitGTID("").empty())
        << "a partially applied transaction must not leave a commit candidate across reconnect";
  }

  ReaderAccess::ShouldStop(*reader_) = true;
  ReaderAccess::QueueCv(*reader_).notify_all();
  worker.join();
  ReaderAccess::ShouldStop(*reader_) = false;
}

TEST_F(BinlogReaderFixture, ProcessingFailureRejectsConcurrentCommitBeforeWorkerContinues) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-1");

  mygramdb::testing::DeterministicGate failure_published;
  reader_->SetAfterProcessingFailurePublishedHookForTest([&]() { failure_published.ArriveAndWait(); });

  auto first_event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1, "first row"));
  first_event->gtid = "ffffffff-0000-0000-0000-000000000001:2";
  constexpr size_t kCodePointCount = 508401;
  constexpr std::string_view kCompatibilityCharacter = "\xEF\xB7\xBA";  // U+FDFA
  std::string oversized_source;
  oversized_source.reserve(kCodePointCount * kCompatibilityCharacter.size());
  for (size_t i = 0; i < kCodePointCount; ++i) {
    oversized_source.append(kCompatibilityCharacter);
  }
  auto failing_event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "3", 1, oversized_source));
  failing_event->gtid = "ffffffff-0000-0000-0000-000000000001:2";

  {
    std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
    ReaderAccess::EventQueue(*reader_).push(std::move(first_event));
    ReaderAccess::EventQueue(*reader_).push(std::move(failing_event));
  }
  ReaderAccess::QueueCv(*reader_).notify_one();

  std::thread worker([this]() { ReaderAccess::WorkerThreadFunc(*reader_); });
  if (!failure_published.WaitUntilArrived(std::chrono::seconds(2))) {
    failure_published.Release();
    ReaderAccess::ShouldStop(*reader_).store(true, std::memory_order_release);
    ReaderAccess::QueueCv(*reader_).notify_all();
    worker.join();
    reader_->SetAfterProcessingFailurePublishedHookForTest({});
    FAIL() << "worker did not publish the processing failure";
  }

  auto commit_event = std::make_unique<BinlogEvent>();
  commit_event->type = BinlogEventType::COMMIT;
  commit_event->gtid = "ffffffff-0000-0000-0000-000000000001:2";
  std::thread producer(
      [this, event = std::move(commit_event)]() mutable { ReaderAccess::PushEvent(*reader_, std::move(event)); });
  producer.join();

  EXPECT_EQ(reader_->GetQueueSize(), 0U) << "COMMIT must be rejected after failure publication";
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-1");
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(reader_->GetLastError().find("normalized_text length 16777233"), std::string::npos)
      << reader_->GetLastError();

  failure_published.Release();
  ReaderAccess::ShouldStop(*reader_).store(true, std::memory_order_release);
  ReaderAccess::QueueCv(*reader_).notify_all();
  worker.join();
  reader_->SetAfterProcessingFailurePublishedHookForTest({});
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);

  EXPECT_TRUE(doc_store_.GetDocId("2").has_value()) << "the transaction was partially applied before failure";
  EXPECT_FALSE(doc_store_.GetDocId("3").has_value()) << "the oversized afterimage must not be inserted";
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-1")
      << "rejected COMMIT must not advance the failed transaction GTID";
}

#endif  // USE_MYSQL
