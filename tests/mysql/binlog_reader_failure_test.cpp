/**
 * @file binlog_reader_failure_test.cpp
 * @brief Unit tests for the failures and the DDL that stop or repeat the stream of the binlog reader
 */

#include <array>
#include <chrono>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "binlog_event_builder.h"
#include "binlog_test_fixtures.h"
#include "mysql/binlog_event_parser.h"
#include "support/deterministic_gate.h"

#ifdef USE_MYSQL

using namespace binlog_test;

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
      "ALTER TABLE articles DISCARD TABLESPACE",
      "ALTER TABLE articles IMPORT TABLESPACE",
      "ALTER IGNORE TABLE articles ADD UNIQUE (code)",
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

/// Such a failure does not count towards the repeat limit, so it must not be named as its cause.
TEST_F(BinlogReaderFixture, ATransientWorkerFailureIsNotKeptForTheRepeatLimit) {
  ReaderAccess::ConfiguredSchemaBaselines(*reader_).emplace(table_config_.name, ConfiguredTableSchema{});
  auto alter =
      std::make_unique<BinlogEvent>(BinlogEvent::CreateDDL(table_config_, "ALTER TABLE articles ADD COLUMN note INT"));
  alter->gtid = "ffffffff-0000-0000-0000-000000000001:61";
  {
    std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
    ReaderAccess::EventQueue(*reader_).push(std::move(alter));
  }
  // The comparison needs the metadata connection, which this fixture has not opened.
  reader_->SetAfterProcessingFailurePublishedHookForTest(
      [this]() { ReaderAccess::ShouldStop(*reader_).store(true, std::memory_order_release); });
  std::thread worker([this]() { ReaderAccess::WorkerThreadFunc(*reader_); });
  worker.join();
  reader_->SetAfterProcessingFailurePublishedHookForTest({});

  EXPECT_EQ(ReaderAccess::ProcessingFailureReconnectRequested(*reader_).load(std::memory_order_acquire),
            ReaderAccess::ProcessingFailureKind::kTransientTransport);
  EXPECT_FALSE(ReaderAccess::WorkerFailure(*reader_).has_value());
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
}

TEST_F(BinlogReaderFixture, ADropStopsReplicationAndKeepsTheIndexedRows) {
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, MakeEvent(BinlogEventType::INSERT, "50", 1)));
  ASSERT_EQ(index_.SearchAnd({"he"}).size(), 1U);
  config::TableConfig in_app = table_config_;
  in_app.database = "app";
  const struct {
    const char* query;
    DDLType type;
    const char* reason;
  } cases[] = {{"DROP TABLE app.articles", DDLType::kDrop, "configured table was dropped"},
               {"DROP SCHEMA IF EXISTS app", DDLType::kDropDatabase, "database was dropped"}};
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.query);
    reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
    BinlogEvent ddl_event = BinlogEvent::CreateDDL(in_app, test_case.query);
    ASSERT_EQ(ddl_event.ddl_type, test_case.type);
    ddl_event.gtid = "ffffffff-0000-0000-0000-000000000001:51";

    EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, ddl_event));
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");
    EXPECT_TRUE(reader_->HasSchemaIncompatibleError());
    EXPECT_NE(reader_->GetLastError().find(test_case.reason), std::string::npos) << reader_->GetLastError();
    EXPECT_EQ(doc_store_.Size(), 1U);
    EXPECT_EQ(index_.SearchAnd({"he"}).size(), 1U);
  }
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
  {
    std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
    const auto& failure = ReaderAccess::WorkerFailure(*reader_);
    const auto recorded = failure.value_or(ReaderAccess::FailedEvent{});
    EXPECT_EQ(recorded.table, table_config_.name);
    EXPECT_EQ(recorded.error.code(), mygram::utils::ErrorCode::kStorageWriteError);
    EXPECT_EQ(recorded.error.message(), reader_->GetLastError());
  }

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
