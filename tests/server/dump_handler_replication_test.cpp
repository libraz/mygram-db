/**
 * @file dump_handler_replication_test.cpp
 * @brief DUMP SAVE and DUMP LOAD around replication: stop, GTID, source check, restart
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "dump_handler_test_fixture.h"
#include "mock_binlog_reader.h"
#include "server/handlers/search_handler.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"

namespace mygramdb::server {

#ifdef USE_MYSQL
namespace {

class DumpHandlerGtidTest : public DumpHandlerTest {
 protected:
  enum class EmptyGtidDumpFormat {
    kV1,
    kV2,
  };

  void SetUp() override {
    DumpHandlerTest::SetUp();
    handler_ctx_->binlog_reader = mock_binlog_reader_.get();
    test_filepath_ = (test_dump_dir_ / ("gtid_test_" + std::to_string(getpid()) + ".dmp")).string();
  }

  void AddTestData() override {
    auto doc_id = table_ctx_->doc_store->AddDocument("pk1", {{"content", "test document one"}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id), "test document one");
    table_ctx_->doc_store->SetNormalizedText(*doc_id, "test document one");
  }

  mygram::utils::Expected<void, mygram::utils::Error> WriteEmptyGtidDump(const std::string& filepath,
                                                                         EmptyGtidDumpFormat format) {
    index::Index dump_index(2);
    storage::DocumentStore dump_store;
    auto dump_doc_id = dump_store.AddDocument("dump-only", {{"content", "dump payload"}});
    if (!dump_doc_id) {
      return mygram::utils::MakeUnexpected(dump_doc_id.error());
    }
    dump_store.SetNormalizedText(*dump_doc_id, "dump payload");
    if (!dump_index.AddDocument(static_cast<index::DocId>(*dump_doc_id), "dump payload")) {
      return mygram::utils::MakeUnexpected(
          mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageDumpWriteError, "Failed to prepare dump index"));
    }

    std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>> dump_contexts;
    dump_contexts["test_table"] = {&dump_index, &dump_store};
    if (format == EmptyGtidDumpFormat::kV1) {
      return storage::dump_v1::WriteDumpV1(filepath, "", *config_, dump_contexts);
    }
    return storage::dump_v2::WriteDump(filepath, "", *config_, dump_contexts);
  }

  void ExpectEmptyGtidRejectedWithoutMutation(EmptyGtidDumpFormat format) {
    const std::string format_name = format == EmptyGtidDumpFormat::kV1 ? "v1" : "v2";
    const std::string filepath = (test_dump_dir_ / ("empty_gtid_" + format_name + ".dmp")).string();
    auto write_result = WriteEmptyGtidDump(filepath, format);
    ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

    auto live_doc_id = table_ctx_->doc_store->AddDocument("live-only", {{"content", "live sentinel"}});
    ASSERT_TRUE(live_doc_id.has_value()) << live_doc_id.error().message();
    table_ctx_->doc_store->SetNormalizedText(*live_doc_id, "live sentinel");
    ASSERT_TRUE(table_ctx_->index->AddDocument(static_cast<index::DocId>(*live_doc_id), "live sentinel"));

    auto* const index_before = table_ctx_->index.get();
    auto* const store_before = table_ctx_->doc_store.get();
    const auto doc_ids_before = store_before->GetAllDocIds();
    const auto primary_keys_before = store_before->GetPrimaryKeysBatch(doc_ids_before);
    const size_t terms_before = index_before->TermCount();
    const uint64_t live_term_count_before = index_before->Count("li");
    const uint64_t dump_term_count_before = index_before->Count("du");
    constexpr std::string_view kWatermark = "live-watermark:42";
    {
      std::lock_guard<std::mutex> lock(table_ctx_->replay_watermark->mutex);
      table_ctx_->replay_watermark->snapshot_gtid = kWatermark;
    }

    const std::string previous_gtid = "previous-gtid:99";
    mock_binlog_reader_->SetGtidForTest(previous_gtid);
    mock_binlog_reader_->SetRunningForTest(true);
    mock_binlog_reader_->ResetTestFlags();

    query::Query load_query;
    load_query.type = query::QueryType::DUMP_LOAD;
    load_query.filepath = filepath;
    const std::string response = handler_->Handle(load_query, conn_ctx_);

    EXPECT_TRUE(response.find("ERROR") == 0) << response;
    EXPECT_NE(response.find("loaded GTID=''"), std::string::npos) << response;
    EXPECT_NE(response.find("previous GTID='" + previous_gtid + "'"), std::string::npos) << response;
    EXPECT_EQ(table_ctx_->index.get(), index_before);
    EXPECT_EQ(table_ctx_->doc_store.get(), store_before);
    EXPECT_EQ(store_before->GetAllDocIds(), doc_ids_before);
    EXPECT_EQ(store_before->GetPrimaryKeysBatch(doc_ids_before), primary_keys_before);
    EXPECT_EQ(index_before->TermCount(), terms_before);
    EXPECT_EQ(index_before->Count("li"), live_term_count_before);
    EXPECT_EQ(index_before->Count("du"), dump_term_count_before);
    {
      std::lock_guard<std::mutex> lock(table_ctx_->replay_watermark->mutex);
      EXPECT_EQ(table_ctx_->replay_watermark->snapshot_gtid, kWatermark);
    }
    EXPECT_EQ(mock_binlog_reader_->GetCurrentGTID(), previous_gtid);
    EXPECT_FALSE(mock_binlog_reader_->WasSetGtidCalled());
    EXPECT_TRUE(mock_binlog_reader_->WasStopCalled());
    EXPECT_TRUE(mock_binlog_reader_->WasStartCalled());
    EXPECT_TRUE(mock_binlog_reader_->IsRunning());
    EXPECT_FALSE(replication_paused_for_dump_.load());
    EXPECT_FALSE(dump_load_in_progress_.load());
  }

  void ExpectEmptyGtidAllowedForEmptyCurrent(EmptyGtidDumpFormat format) {
    const std::string format_name = format == EmptyGtidDumpFormat::kV1 ? "v1" : "v2";
    const std::string filepath = (test_dump_dir_ / ("empty_current_" + format_name + ".dmp")).string();
    auto write_result = WriteEmptyGtidDump(filepath, format);
    ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

    mock_binlog_reader_->SetGtidForTest("");
    mock_binlog_reader_->SetRunningForTest(true);
    mock_binlog_reader_->ResetTestFlags();

    query::Query load_query;
    load_query.type = query::QueryType::DUMP_LOAD;
    load_query.filepath = filepath;
    const std::string response = handler_->Handle(load_query, conn_ctx_);

    EXPECT_TRUE(response.find("OK LOADED") == 0) << response;
    const auto loaded_doc_ids = table_ctx_->doc_store->GetAllDocIds();
    ASSERT_EQ(loaded_doc_ids.size(), 1u);
    EXPECT_EQ(table_ctx_->doc_store->GetPrimaryKey(loaded_doc_ids.front()), std::optional<std::string>("dump-only"));
    EXPECT_EQ(table_ctx_->index->Count("du"), 1u);
    EXPECT_EQ(mock_binlog_reader_->GetCurrentGTID(), "");
    EXPECT_FALSE(mock_binlog_reader_->WasSetGtidCalled());
    EXPECT_TRUE(mock_binlog_reader_->WasStopCalled());
    EXPECT_TRUE(mock_binlog_reader_->WasStartCalled());
    EXPECT_TRUE(mock_binlog_reader_->IsRunning());
  }

  std::unique_ptr<MockBinlogReader> mock_binlog_reader_ = std::make_unique<MockBinlogReader>();
};

}  // namespace

/**
 * @brief Test that DUMP SAVE captures current GTID
 */
TEST_F(DumpHandlerGtidTest, DumpSaveCapturesGtid) {
  const std::string test_gtid = "uuid:12345";
  mock_binlog_reader_->SetGtidForTest(test_gtid);

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;

  std::string response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(response.find("OK SAVED") == 0) << "Response: " << response;

  // Verify GTID was stored in dump by checking DUMP INFO
  query::Query info_query;
  info_query.type = query::QueryType::DUMP_INFO;
  info_query.filepath = test_filepath_;

  std::string info_response = handler_->Handle(info_query, conn_ctx_);
  EXPECT_TRUE(info_response.find(test_gtid) != std::string::npos)
      << "GTID should be present in dump info. Response: " << info_response;
}

/**
 * @brief Test that DUMP LOAD restores GTID even when replication was NOT running
 *
 * GTID is restored regardless of replication state, enabling manual REPLICATION START after DUMP LOAD.
 */
TEST_F(DumpHandlerGtidTest, DumpLoadRestoresGtidWhenReplicationNotRunning) {
  const std::string original_gtid = "uuid:99999";

  // Save a dump with a GTID
  mock_binlog_reader_->SetGtidForTest(original_gtid);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  // Clear the GTID and ensure replication is NOT running
  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(false);
  mock_binlog_reader_->ResetTestFlags();

  // Load the dump
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  // Verify that SetCurrentGTID was called with the saved GTID
  EXPECT_TRUE(mock_binlog_reader_->WasSetGtidCalled())
      << "SetCurrentGTID should be called even when replication is not running";
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), original_gtid)
      << "GTID should be restored to the value from the dump file";

  // Verify replication was NOT started (since it wasn't running before)
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled())
      << "Replication should NOT be auto-started when it wasn't running before";
}

/**
 * @brief Test that DUMP LOAD restores GTID and restarts replication when it was running
 */
TEST_F(DumpHandlerGtidTest, DumpLoadRestoresGtidAndRestartsReplication) {
  const std::string original_gtid = "uuid:88888";

  // Save a dump with a GTID
  mock_binlog_reader_->SetGtidForTest(original_gtid);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  // Set replication as running before load
  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();

  // Load the dump
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  // Verify GTID was restored
  EXPECT_TRUE(mock_binlog_reader_->WasSetGtidCalled()) << "SetCurrentGTID should be called";
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), original_gtid)
      << "GTID should be restored to the value from the dump file";

  // Verify replication was stopped then restarted
  EXPECT_TRUE(mock_binlog_reader_->WasStopCalled()) << "Replication should be stopped before load";
  EXPECT_TRUE(mock_binlog_reader_->WasStartCalled()) << "Replication should be restarted after load";
}

TEST_F(DumpHandlerGtidTest, DumpLoadRejectsMismatchedMySQLSourceFields) {
  const config::MysqlConfig original_mysql = config_->mysql;
  mock_binlog_reader_->SetGtidForTest("uuid:mysql-source-check");

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  const std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << save_response;

  mock_binlog_reader_->SetRunningForTest(false);

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;

  const std::vector<std::pair<std::string, std::function<void(config::MysqlConfig&)>>> mismatches = {
      {"host", [](config::MysqlConfig& mysql) { mysql.host += "-different"; }},
      {"port", [](config::MysqlConfig& mysql) { ++mysql.port; }},
      {"database", [](config::MysqlConfig& mysql) { mysql.database += "_different"; }},
  };
  for (const auto& [field, mutate] : mismatches) {
    SCOPED_TRACE(field);
    config_->mysql = original_mysql;
    mutate(config_->mysql);
    mock_binlog_reader_->ResetTestFlags();

    const std::string response = handler_->Handle(load_query, conn_ctx_);

    EXPECT_TRUE(response.find("ERROR") == 0) << response;
    EXPECT_NE(response.find("configured host/port/database"), std::string::npos) << response;
    EXPECT_FALSE(mock_binlog_reader_->WasStopCalled());
    EXPECT_FALSE(mock_binlog_reader_->WasStartCalled());
    EXPECT_FALSE(dump_load_in_progress_.load());
  }
  config_->mysql = original_mysql;
}

TEST_F(DumpHandlerGtidTest, DumpLoadRejectsMissingMySQLSourceServerUuid) {
  mock_binlog_reader_->SetGtidForTest("uuid:missing-source-uuid-check");
  mock_binlog_reader_->SetSourceServerUUIDForTest("");

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  ASSERT_TRUE(handler_->Handle(save_query, conn_ctx_).find("OK SAVED") == 0);

  mock_binlog_reader_->SetSourceServerUUIDForTest("running-source-server");
  mock_binlog_reader_->SetRunningForTest(false);
  mock_binlog_reader_->ResetTestFlags();

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  const std::string response = handler_->Handle(load_query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0) << response;
  EXPECT_NE(response.find("does not record its MySQL source server UUID"), std::string::npos) << response;
  EXPECT_FALSE(mock_binlog_reader_->WasStopCalled());
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled());
  EXPECT_FALSE(dump_load_in_progress_.load());
}

TEST_F(DumpHandlerGtidTest, DumpLoadRejectsMismatchedMySQLSourceServerUuid) {
  mock_binlog_reader_->SetGtidForTest("uuid:source-uuid-check");
  mock_binlog_reader_->SetSourceServerUUIDForTest("source-server-a");

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  ASSERT_TRUE(handler_->Handle(save_query, conn_ctx_).find("OK SAVED") == 0);

  mock_binlog_reader_->SetSourceServerUUIDForTest("source-server-b");
  mock_binlog_reader_->SetRunningForTest(false);
  mock_binlog_reader_->ResetTestFlags();

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  const std::string response = handler_->Handle(load_query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0) << response;
  EXPECT_NE(response.find("source server UUID"), std::string::npos) << response;
  EXPECT_FALSE(mock_binlog_reader_->WasStopCalled());
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled());
  EXPECT_FALSE(dump_load_in_progress_.load());
}

TEST_F(DumpHandlerGtidTest, DumpLoadReportsErrorWhenReplicationRestartFails) {
  const std::string original_gtid = "uuid:restart-failure";
  size_t callback_count = 0;
  handler_ctx_->initial_data.mark_table_initialized = [&callback_count](const std::string&) { ++callback_count; };

  mock_binlog_reader_->SetGtidForTest(original_gtid);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  ASSERT_TRUE(handler_->Handle(save_query, conn_ctx_).find("OK SAVED") == 0);

  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();
  mock_binlog_reader_->SetStartErrorForTest(mygram::utils::MakeError(
      mygram::utils::ErrorCode::kMySQLBinlogError, "Setting the binlog checksum to CRC32 failed: Access denied"));
  ASSERT_TRUE(table_ctx_->doc_store->AddDocument("live-only").has_value());

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  const std::string response = handler_->Handle(load_query, conn_ctx_);

  EXPECT_EQ(response, "ERROR 2008 Loaded dump from " + std::filesystem::canonical(test_filepath_).string() +
                          ", but replication could not be restarted: "
                          "Setting the binlog checksum to CRC32 failed: Access denied");
  EXPECT_TRUE(table_ctx_->doc_store->GetDocId("pk1").has_value());
  EXPECT_FALSE(table_ctx_->doc_store->GetDocId("live-only").has_value());
  EXPECT_TRUE(mock_binlog_reader_->WasStopCalled());
  EXPECT_TRUE(mock_binlog_reader_->WasStartCalled());
  EXPECT_FALSE(mock_binlog_reader_->IsRunning());
  EXPECT_FALSE(replication_paused_for_dump_.load());
  EXPECT_FALSE(dump_load_in_progress_.load());
  EXPECT_EQ(callback_count, 1U) << "data was restored even though replication restart failed";
}

TEST_F(DumpHandlerGtidTest, DumpLoadV1RejectsEmptyGtidWithoutMutatingLiveState) {
  ExpectEmptyGtidRejectedWithoutMutation(EmptyGtidDumpFormat::kV1);
}

TEST_F(DumpHandlerGtidTest, DumpLoadV2RejectsEmptyGtidWithoutMutatingLiveState) {
  ExpectEmptyGtidRejectedWithoutMutation(EmptyGtidDumpFormat::kV2);
}

TEST_F(DumpHandlerGtidTest, DumpLoadV1AllowsEmptyGtidWhenCurrentGtidIsEmpty) {
  ExpectEmptyGtidAllowedForEmptyCurrent(EmptyGtidDumpFormat::kV1);
}

TEST_F(DumpHandlerGtidTest, DumpLoadV2AllowsEmptyGtidWhenCurrentGtidIsEmpty) {
  ExpectEmptyGtidAllowedForEmptyCurrent(EmptyGtidDumpFormat::kV2);
}

TEST_F(DumpHandlerGtidTest, DumpSaveDoesNotRestartReplicationStoppedAfterPauseAcquire) {
  const std::string original_gtid = "uuid:77771";
  mock_binlog_reader_->SetGtidForTest(original_gtid);
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->StopAfterNextTrueIsRunningForTest();

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  EXPECT_FALSE(mock_binlog_reader_->WasStopCalled())
      << "DUMP SAVE must not Stop() a reader already stopped by operator";
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled())
      << "DUMP SAVE must not restart replication when it was stopped after pause acquisition";
  EXPECT_FALSE(replication_paused_for_dump_.load(std::memory_order_acquire));
}

TEST_F(DumpHandlerGtidTest, DumpLoadDoesNotRestartReplicationStoppedAfterPauseAcquire) {
  const std::string original_gtid = "uuid:77772";

  mock_binlog_reader_->SetGtidForTest(original_gtid);
  mock_binlog_reader_->SetRunningForTest(false);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();
  mock_binlog_reader_->StopAfterNextTrueIsRunningForTest();

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  ASSERT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  EXPECT_TRUE(mock_binlog_reader_->WasSetGtidCalled()) << "DUMP LOAD should still restore the dump GTID";
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), original_gtid);
  EXPECT_FALSE(mock_binlog_reader_->WasStopCalled())
      << "DUMP LOAD must not Stop() a reader already stopped by operator";
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled())
      << "DUMP LOAD must not restart replication when it was stopped after pause acquisition";
  EXPECT_FALSE(replication_paused_for_dump_.load(std::memory_order_acquire));
}

/**
 * @brief Test that DUMP SAVE without a valid GTID fails
 */
TEST_F(DumpHandlerGtidTest, DumpSaveWithoutGtidFails) {
  // Save a dump WITHOUT a GTID (clear it first)
  mock_binlog_reader_->SetGtidForTest("");
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  // Note: DUMP SAVE requires GTID, so this will fail
  EXPECT_TRUE(save_response.find("ERROR") == 0) << "Should fail without GTID: " << save_response;
}

/**
 * @brief Test full replication recovery cycle: SAVE with replication running,
 *        then LOAD with replication running - verifies auto-restart behavior
 */
TEST_F(DumpHandlerGtidTest, FullReplicationRecoveryCycle) {
  const std::string original_gtid = "uuid:77777";

  // Setup: replication running with known GTID
  mock_binlog_reader_->SetGtidForTest(original_gtid);
  mock_binlog_reader_->SetRunningForTest(true);

  // Step 1: DUMP SAVE (should stop replication, save, then restart)
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  // Verify replication was stopped for consistency during save
  EXPECT_TRUE(mock_binlog_reader_->WasStopCalled()) << "Replication should be stopped during DUMP SAVE";
  // Verify replication was auto-restarted after save
  EXPECT_TRUE(mock_binlog_reader_->WasStartCalled()) << "Replication should be auto-restarted after DUMP SAVE";

  // Reset test flags and simulate time passing (replication continues)
  mock_binlog_reader_->ResetTestFlags();
  const std::string advanced_gtid = "uuid:77800";  // Replication advanced
  mock_binlog_reader_->SetGtidForTest(advanced_gtid);
  mock_binlog_reader_->SetRunningForTest(true);

  // Step 2: DUMP LOAD (should stop replication, restore GTID from dump, then restart)
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  // Verify replication was stopped before load
  EXPECT_TRUE(mock_binlog_reader_->WasStopCalled()) << "Replication should be stopped before DUMP LOAD";

  // Verify GTID was restored to the value from the dump file (not the advanced value)
  EXPECT_TRUE(mock_binlog_reader_->WasSetGtidCalled()) << "SetCurrentGTID should be called during DUMP LOAD";
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), original_gtid)
      << "GTID should be restored to dump's GTID, not the advanced position";

  // Verify replication was auto-restarted after load
  EXPECT_TRUE(mock_binlog_reader_->WasStartCalled())
      << "Replication should be auto-restarted after DUMP LOAD when it was running before";
}

/**
 * @brief Test fresh server scenario: replication NOT running, DUMP LOAD,
 *        then manual REPLICATION START - verifies GTID is available for manual start
 */
TEST_F(DumpHandlerGtidTest, FreshServerDumpLoadThenManualStart) {
  const std::string saved_gtid = "uuid:66666";

  // Step 1: Create a dump with GTID
  mock_binlog_reader_->SetGtidForTest(saved_gtid);
  mock_binlog_reader_->SetRunningForTest(true);  // Temporarily running to save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  // Step 2: Simulate fresh server restart (no GTID, replication not running)
  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(false);
  mock_binlog_reader_->ResetTestFlags();

  // Step 3: DUMP LOAD on fresh server
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  // Verify GTID was restored (critical for manual REPLICATION START)
  EXPECT_TRUE(mock_binlog_reader_->WasSetGtidCalled())
      << "SetCurrentGTID MUST be called even on fresh server for manual REPLICATION START";
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), saved_gtid)
      << "GTID should be restored from dump to enable manual REPLICATION START";

  // Verify replication was NOT auto-started (was not running before)
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled())
      << "Replication should NOT auto-start if it wasn't running before DUMP LOAD";

  // Step 4: Simulate manual REPLICATION START
  // The GTID should now be available in binlog_reader
  EXPECT_EQ(mock_binlog_reader_->GetCurrentGTID(), saved_gtid)
      << "After DUMP LOAD, GTID should be available for manual REPLICATION START";
}

/**
 * @brief Test that tokenizer-affecting config mismatch rejects DUMP LOAD
 *
 * The dump file stores tokenizer settings from the time of save. Loading that
 * data under different tokenizer settings would make postings and queries
 * disagree, so DUMP LOAD must fail loudly instead of applying dump config or
 * silently accepting incompatible data.
 */
TEST_F(DumpHandlerGtidTest, TokenizerConfigMismatchRejectsDumpLoad) {
  const std::string saved_gtid = "uuid:55555";

  // Setup: Save a dump with current config (ngram_size = 2)
  mock_binlog_reader_->SetGtidForTest(saved_gtid);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  // Simulate config change: ngram_size changed from 2 to 3
  // (In real scenario, this happens by editing config file and restarting server)
  const int new_ngram_size = 3;
  config_->tables[0].ngram_size = new_ngram_size;
  table_ctx_->config.ngram_size = new_ngram_size;

  // DUMP LOAD should reject the incompatible dump
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("ERROR") == 0) << "Load should fail: " << load_response;
  EXPECT_TRUE(load_response.find("ngram_size mismatch") != std::string::npos) << load_response;

  // Verify config was NOT overwritten by dump
  EXPECT_EQ(config_->tables[0].ngram_size, new_ngram_size)
      << "Config should NOT be overwritten by dump - server config takes precedence";
  EXPECT_EQ(table_ctx_->config.ngram_size, new_ngram_size) << "TableContext config should NOT be overwritten by dump";
}

TEST_F(DumpHandlerGtidTest, NormalizeConfigMismatchRejectsDumpLoad) {
  const std::string saved_gtid = "uuid:55556";

  mock_binlog_reader_->SetGtidForTest(saved_gtid);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_dump_dir_.string() + "/normalize_config_test.dmp";
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  config_->memory.normalize.lower = !config_->memory.normalize.lower;

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_dump_dir_.string() + "/normalize_config_test.dmp";
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("ERROR") == 0) << "Load should fail: " << load_response;
  EXPECT_TRUE(load_response.find("memory.normalize.lower mismatch") != std::string::npos) << load_response;
}

TEST_F(DumpHandlerGtidTest, VerifyTextConfigMismatchRejectsDumpLoad) {
  mock_binlog_reader_->SetGtidForTest("uuid:55557");
  const std::string filepath = test_dump_dir_.string() + "/verify_text_config_test.dmp";
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = filepath;
  ASSERT_TRUE(handler_->Handle(save_query, conn_ctx_).find("OK SAVED") == 0);

  config_->memory.verify_text = "all";

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = filepath;
  const std::string response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << response;
  EXPECT_NE(response.find("memory.verify_text mismatch"), std::string::npos) << response;
}

/**
 * @brief Test multiple DUMP LOAD operations maintain GTID consistency
 */
TEST_F(DumpHandlerGtidTest, MultipleDumpLoadsWithDifferentGtids) {
  // Create first dump with GTID-1
  const std::string gtid1 = "uuid:11111";
  mock_binlog_reader_->SetGtidForTest(gtid1);
  query::Query save1;
  save1.type = query::QueryType::DUMP_SAVE;
  save1.filepath = test_dump_dir_.string() + "/dump1.dmp";
  ASSERT_TRUE(handler_->Handle(save1, conn_ctx_).find("OK") == 0);

  // Create second dump with GTID-2
  const std::string gtid2 = "uuid:22222";
  mock_binlog_reader_->SetGtidForTest(gtid2);
  query::Query save2;
  save2.type = query::QueryType::DUMP_SAVE;
  save2.filepath = test_dump_dir_.string() + "/dump2.dmp";
  ASSERT_TRUE(handler_->Handle(save2, conn_ctx_).find("OK") == 0);

  // Load dump1 - should restore GTID-1
  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(false);
  mock_binlog_reader_->ResetTestFlags();

  query::Query load1;
  load1.type = query::QueryType::DUMP_LOAD;
  load1.filepath = test_dump_dir_.string() + "/dump1.dmp";
  ASSERT_TRUE(handler_->Handle(load1, conn_ctx_).find("OK") == 0);
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), gtid1);

  // Load dump2 - should restore GTID-2
  mock_binlog_reader_->ResetTestFlags();
  query::Query load2;
  load2.type = query::QueryType::DUMP_LOAD;
  load2.filepath = test_dump_dir_.string() + "/dump2.dmp";
  ASSERT_TRUE(handler_->Handle(load2, conn_ctx_).find("OK") == 0);
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), gtid2);

  // Load dump1 again - should restore GTID-1 again
  mock_binlog_reader_->ResetTestFlags();
  ASSERT_TRUE(handler_->Handle(load1, conn_ctx_).find("OK") == 0);
  EXPECT_EQ(mock_binlog_reader_->GetLastSetGtid(), gtid1);
}

/**
 * @brief Test that dump_load_in_progress remains true during replication restart
 *
 * The loading guard should stay active through the entire success path, including
 * replication restart and BM25 rebuild. The flag is only cleared after all
 * post-load steps complete successfully.
 */
TEST_F(DumpHandlerGtidTest, LoadingFlagActiveDuringReplicationRestart) {
  const std::string test_gtid = "uuid:44444";

  // Save a dump with a GTID
  mock_binlog_reader_->SetGtidForTest(test_gtid);
  mock_binlog_reader_->SetRunningForTest(true);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_dump_dir_.string() + "/flag_order_test.dmp";
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  bool loading_at_start = false;
  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(true);  // Replication was running
  mock_binlog_reader_->ResetTestFlags();
  mock_binlog_reader_->SetOnStart([&] { loading_at_start = dump_load_in_progress_; });

  // Load the dump - loading flag should remain true during Start()
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_dump_dir_.string() + "/flag_order_test.dmp";
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  // Verify Start() was called
  ASSERT_TRUE(mock_binlog_reader_->WasStartCalled()) << "Replication should be restarted after DUMP LOAD";

  // Verify dump_load_in_progress was still true when Start() was called.
  // The flag stays active through replication restart and BM25 rebuild,
  // and is only cleared after all post-load steps complete.
  EXPECT_TRUE(loading_at_start) << "dump_load_in_progress must be true during replication restart. "
                                   "The flag should only be cleared after the entire load operation "
                                   "(including post-load steps) completes successfully.";

  // Verify flag is false after successful completion
  EXPECT_FALSE(dump_load_in_progress_);
}

TEST_F(DumpHandlerGtidTest, TableLockIsFreeDuringReplicationRestart) {
  mock_binlog_reader_->SetGtidForTest("uuid:44445");
  mock_binlog_reader_->SetRunningForTest(true);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  ASSERT_EQ(handler_->Handle(save_query, conn_ctx_).find("OK SAVED"), 0U);

  bool lock_free_at_start = false;
  std::string search_response_at_start;
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();
  mock_binlog_reader_->SetOnStart([&] {
    // Statistics take the lock from another thread
    std::thread([&] {
      const std::shared_lock<mygram::utils::WriterTurnMutex> lock(*table_ctx_->generation_mutex, std::try_to_lock);
      lock_free_at_start = lock.owns_lock();
    }).join();
    query::Query search_query;
    search_query.type = query::QueryType::SEARCH;
    search_query.table = "test_table";
    search_query.search_text = "test";
    search_response_at_start = SearchHandler(*handler_ctx_).Handle(search_query, conn_ctx_);
  });

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  const std::string response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_EQ(response.find("OK LOADED"), 0U) << response;
  ASSERT_TRUE(mock_binlog_reader_->WasStartCalled());
  EXPECT_TRUE(lock_free_at_start) << "INFO and the metrics would wait for the MySQL connection";
  EXPECT_EQ(search_response_at_start.find("ERROR 6028"), 0U) << search_response_at_start;
}

TEST_F(DumpHandlerGtidTest, Bm25StatsRebuiltBeforeReplicationRestart) {
  const std::string test_gtid = "uuid:55555";

  mock_binlog_reader_->SetGtidForTest(test_gtid);
  mock_binlog_reader_->SetRunningForTest(true);
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_dump_dir_.string() + "/bm25_order_test.dmp";
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  table_ctx_->bm25_stats.total_doc_length.store(0, std::memory_order_relaxed);
  table_ctx_->bm25_stats.doc_count.store(0, std::memory_order_relaxed);

  uint64_t total_length_at_start = 0;
  uint64_t doc_count_at_start = 0;
  mock_binlog_reader_->SetGtidForTest("");
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();
  mock_binlog_reader_->SetOnStart([this, &total_length_at_start, &doc_count_at_start]() {
    total_length_at_start = table_ctx_->bm25_stats.total_doc_length.load(std::memory_order_relaxed);
    doc_count_at_start = table_ctx_->bm25_stats.doc_count.load(std::memory_order_relaxed);
  });

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_dump_dir_.string() + "/bm25_order_test.dmp";
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  ASSERT_TRUE(mock_binlog_reader_->WasStartCalled());
  EXPECT_EQ(total_length_at_start, 17u);
  EXPECT_EQ(doc_count_at_start, 1u);
}

// ============================================================================
// DUMP LOAD must restore replication on early-return
// error paths (empty filepath, path-traversal validation, ReadDump failure)
// and clear the dump_load_in_progress flag.
// ============================================================================

/**
 * @brief DUMP LOAD with empty filepath must NOT stop replication.
 *
 * Validation runs BEFORE any replication state mutation, so an
 * empty filepath fails fast with replication still running.
 */
TEST_F(DumpHandlerGtidTest, DumpLoadEmptyFilepathDoesNotStopReplication) {
  // Configure: replication is running.
  mock_binlog_reader_->SetGtidForTest("uuid:300");
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = "";  // Explicitly empty - fails validation

  std::string response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Empty filepath should be rejected. Response: " << response;

  // Replication must NOT have been stopped or restarted (validation runs first).
  EXPECT_FALSE(mock_binlog_reader_->WasStopCalled())
      << "Replication must not be stopped before filepath validation succeeds";
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled()) << "Start should not be called when Stop was never called";

  // Replication is still running.
  EXPECT_TRUE(mock_binlog_reader_->IsRunning());
  EXPECT_FALSE(replication_paused_for_dump_.load())
      << "replication_paused_for_dump must remain false after a fast-fail validation error";

  // Loading flag must not have been left set.
  EXPECT_FALSE(dump_load_in_progress_.load()) << "dump_load_in_progress must not leak into true on validation failure";
}

/**
 * @brief DUMP LOAD with a path-traversal filepath must NOT stop
 *        replication.
 *
 * Same pattern as the empty-filepath test but exercising the
 * ResolveDumpPath rejection branch instead of the empty() branch.
 */
TEST_F(DumpHandlerGtidTest, DumpLoadInvalidFilepathDoesNotStopReplication) {
  mock_binlog_reader_->SetGtidForTest("uuid:301");
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = "../../../etc/passwd";  // path-traversal

  std::string response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Path traversal must be rejected. Response: " << response;

  EXPECT_FALSE(mock_binlog_reader_->WasStopCalled())
      << "Replication must not be stopped before filepath validation succeeds";
  EXPECT_FALSE(mock_binlog_reader_->WasStartCalled());
  EXPECT_TRUE(mock_binlog_reader_->IsRunning());
  EXPECT_FALSE(replication_paused_for_dump_.load());
  EXPECT_FALSE(dump_load_in_progress_.load());
}

/**
 * @brief DUMP LOAD whose ReadDump fails (file does not exist) must
 *        restart replication on the way out.
 *
 * Filepath validation succeeds (the path is inside dump_dir and does not
 * traverse), but the file itself is missing so ReadDump returns an error.
 * A ScopeGuard restarts replication on every error
 * path past the validation gate.
 */
TEST_F(DumpHandlerGtidTest, DumpLoadRestartsReplicationOnReadFailure) {
  mock_binlog_reader_->SetGtidForTest("uuid:302");
  mock_binlog_reader_->SetRunningForTest(true);
  mock_binlog_reader_->ResetTestFlags();

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  // Valid path inside dump_dir but the file does not exist on disk.
  load_query.filepath = "definitely_not_present_" + std::to_string(getpid()) + ".dmp";

  std::string response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Missing dump must produce an error. Response: " << response;

  // Replication was running, so Stop() was called for consistency, and the
  // ScopeGuard must have called Start() on the failure path.
  EXPECT_TRUE(mock_binlog_reader_->WasStopCalled()) << "Replication should be stopped during DUMP LOAD setup";
  EXPECT_TRUE(mock_binlog_reader_->WasStartCalled())
      << "Replication must be restarted by the ScopeGuard on ReadDump failure";
  EXPECT_TRUE(mock_binlog_reader_->IsRunning()) << "Mock should report running after Start() was invoked";

  // Flags must be cleared by the guards.
  EXPECT_FALSE(replication_paused_for_dump_.load())
      << "replication_paused_for_dump must be cleared on the failure path";
  EXPECT_FALSE(dump_load_in_progress_.load()) << "dump_load_in_progress must be cleared on the failure path";
}

/**
 * @brief DUMP LOAD failure must clear the loading flag.
 *
 * Mirrors the prior test but focuses on the dump_load_in_progress flag in
 * isolation (the AtomicFlagGuard contract). A subsequent DUMP LOAD attempt
 * after a failure should not be blocked by a stuck loading flag.
 */
TEST_F(DumpHandlerGtidTest, DumpLoadClearsLoadingFlagOnError) {
  mock_binlog_reader_->SetGtidForTest("uuid:303");
  mock_binlog_reader_->SetRunningForTest(false);
  mock_binlog_reader_->ResetTestFlags();

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = "another_missing_dump_" + std::to_string(getpid()) + ".dmp";

  std::string response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;

  EXPECT_FALSE(dump_load_in_progress_.load())
      << "Loading flag must be released so a follow-up DUMP LOAD is not blocked";

  // A subsequent DUMP LOAD with another missing file should also fail with
  // the same error class, not be blocked by a stuck flag.
  query::Query retry_query;
  retry_query.type = query::QueryType::DUMP_LOAD;
  retry_query.filepath = "yet_another_missing_" + std::to_string(getpid()) + ".dmp";
  std::string retry_response = handler_->Handle(retry_query, conn_ctx_);
  EXPECT_TRUE(retry_response.find("ERROR") == 0)
      << "Follow-up DUMP LOAD should produce a normal failure, not a 'load already in progress' error. Response: "
      << retry_response;
  EXPECT_TRUE(retry_response.find("another DUMP LOAD is in progress") == std::string::npos)
      << "Follow-up DUMP LOAD must not be blocked by a leaked dump_load_in_progress flag";
}

/**
 * @brief Verify DumpSaveWorker stops replication before capturing GTID
 *
 * Capturing the GTID before Stop() would race with event processing and
 * leave the captured GTID stale.
 */
TEST_F(DumpHandlerTest, DumpSaveStopsReplicationBeforeCapturingGtid) {
  // Add test documents
  auto doc_id_result = table_ctx_->doc_store->AddDocument("doc1", {});
  ASSERT_TRUE(doc_id_result.has_value());
  table_ctx_->index->AddDocument(*doc_id_result, "test document");

  // Create and configure mock binlog reader
  auto mock_reader = std::make_unique<MockBinlogReader>();
  mock_reader->SetRunningForTest(true);
  mock_reader->SetGtidForTest("uuid:100");

  // Set binlog reader in handler context
  handler_ctx_->binlog_reader = mock_reader.get();

  // Create handler and execute DUMP SAVE
  DumpHandler handler(*handler_ctx_);
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  ConnectionContext conn_ctx;
  handler.Handle(query, conn_ctx);

  // Verify call order: Stop must come before the GTID capture call.
  // The handler calls GetCurrentGTID() twice: once for validation (before Stop)
  // and once for capture (after Stop). We verify the capture call follows Stop.
  const auto& log = mock_reader->GetCallLog();

  auto stop_it = std::find(log.begin(), log.end(), "Stop");
  ASSERT_NE(stop_it, log.end()) << "Stop() should have been called";

  // Find GetCurrentGTID() call AFTER Stop - this is the capture call
  auto gtid_after_stop = std::find(stop_it, log.end(), "GetCurrentGTID");
  ASSERT_NE(gtid_after_stop, log.end()) << "GetCurrentGTID() should have been called after Stop()";
  EXPECT_LT(stop_it, gtid_after_stop) << "Stop() must be called before the GTID capture call";

  // Cleanup
  handler_ctx_->binlog_reader = nullptr;
}
#endif  // USE_MYSQL

}  // namespace mygramdb::server
