/**
 * @file dump_handler_test.cpp
 * @brief Unit tests for DumpHandler (DUMP commands)
 */

#include "server/handlers/dump_handler.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>

#include "dump_handler_test_fixture.h"

namespace mygramdb::server {

// ============================================================================
// DUMP_SAVE Tests
// ============================================================================

TEST_F(DumpHandlerTest, DumpSaveBasic) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = test_filepath_;

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK SAVED") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find(test_filepath_) != std::string::npos);
  // File is saved in dump_dir, so check the full path
  std::filesystem::path full_path = test_dump_dir_ / test_filepath_;
  EXPECT_TRUE(std::filesystem::exists(full_path));
}

TEST_F(DumpHandlerTest, DumpSaveWithDefaultFilepath) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  // No filepath - should generate default

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK SAVED") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("dump_") != std::string::npos);
  EXPECT_TRUE(response.find(".dmp") != std::string::npos);

  // Extract filepath from response using the actual dump_dir prefix
  // (avoids hardcoding "/tmp/" which doesn't match on macOS where /tmp → /private/tmp)
  std::string dump_prefix = test_dump_dir_.string();
  size_t start = response.find(dump_prefix);
  if (start != std::string::npos) {
    std::string filepath = response.substr(start);
    // Remove trailing newline/carriage return
    filepath.erase(std::remove(filepath.begin(), filepath.end(), '\r'), filepath.end());
    filepath.erase(std::remove(filepath.begin(), filepath.end(), '\n'), filepath.end());
    EXPECT_TRUE(std::filesystem::exists(filepath));
    std::filesystem::remove(filepath);
  }
}

/**
 * @brief The path DUMP SAVE prints is one DUMP LOAD accepts, with a relative dump.dir too
 */
TEST_F(DumpHandlerTest, DefaultSavePathLoadsBackWithRelativeDumpDir) {
  handler_ctx_->dump_dir = std::filesystem::relative(test_dump_dir_).string();
  ASSERT_TRUE(std::filesystem::path(handler_ctx_->dump_dir).is_relative());

  query::Query save;
  save.type = query::QueryType::DUMP_SAVE;
  const std::string saved = handler_->Handle(save, conn_ctx_);
  const std::string prefix = "OK SAVED ";
  ASSERT_EQ(saved.rfind(prefix, 0), 0U) << saved;

  query::Query load;
  load.type = query::QueryType::DUMP_LOAD;
  load.filepath = saved.substr(prefix.size());
  const std::string loaded = handler_->Handle(load, conn_ctx_);
  EXPECT_EQ(loaded, "OK LOADED " + load.filepath);
}

// Requested names with control characters are refused, but the directory is configured and may hold them.
TEST_F(DumpHandlerTest, DumpSaveRepliesOnOneLineWhenTheDumpDirHoldsControlCharacters) {
  const auto dir = std::filesystem::canonical(test_dump_dir_) / "a\tb\rc\nd";
  std::filesystem::create_directory(dir);
  handler_ctx_->dump_dir = dir.string();
  const std::string printed_dir = (std::filesystem::canonical(test_dump_dir_) / "a b c d").string();

  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = "sync.dmp";
  EXPECT_EQ(handler_->Handle(query, conn_ctx_), "OK SAVED " + printed_dir + "/sync.dmp");
  EXPECT_TRUE(std::filesystem::exists(dir / "sync.dmp"));

  DumpProgress progress;
  handler_ctx_->dump_progress = &progress;
  query.filepath = "async.dmp";
  EXPECT_EQ(handler_->Handle(query, conn_ctx_), "OK DUMP_STARTED " + printed_dir + "/async.dmp");
  progress.JoinWorker();
  handler_ctx_->dump_progress = nullptr;
  EXPECT_TRUE(std::filesystem::exists(dir / "async.dmp"));
}

TEST_F(DumpHandlerTest, DumpSaveWithRelativePath) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = "relative_test.dmp";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK SAVED") == 0) << "Response: " << response;
  // File is saved in dump_dir, not /tmp
  std::filesystem::path expected_path = test_dump_dir_ / "relative_test.dmp";
  EXPECT_TRUE(std::filesystem::exists(expected_path));
  // No need to remove - TearDown will clean up test_dump_dir_
}

TEST_F(DumpHandlerTest, DumpSaveSetsReadOnlyMode) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = test_filepath_;

  EXPECT_FALSE(dump_save_in_progress_);
  std::string response = handler_->Handle(query, conn_ctx_);
  // Should be false after completion
  EXPECT_FALSE(dump_save_in_progress_);
}

// ============================================================================
// DUMP_VERIFY Tests
// ============================================================================

TEST_F(DumpHandlerTest, DumpVerifyValidFile) {
  // First save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  handler_->Handle(save_query, conn_ctx_);

  // Verify
  query::Query verify_query;
  verify_query.type = query::QueryType::DUMP_VERIFY;
  verify_query.filepath = test_filepath_;

  std::string response = handler_->Handle(verify_query, conn_ctx_);

  EXPECT_TRUE(response.find("OK DUMP_VERIFIED") == 0) << "Response: " << response;
}

TEST_F(DumpHandlerTest, DumpVerifyRequiresFilepath) {
  query::Query query;
  query.type = query::QueryType::DUMP_VERIFY;
  // No filepath

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0);
  EXPECT_TRUE(response.find("requires a filepath") != std::string::npos);
}

TEST_F(DumpHandlerTest, DumpVerifyNonExistentFile) {
  query::Query query;
  query.type = query::QueryType::DUMP_VERIFY;
  query.filepath = "/tmp/nonexistent.dmp";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0);
}

TEST_F(DumpHandlerTest, DumpVerifyCorruptedFile) {
  // First save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  handler_->Handle(save_query, conn_ctx_);

  // Corrupt the file (must use full path in dump_dir)
  std::filesystem::path full_path = test_dump_dir_ / test_filepath_;
  std::fstream file(full_path, std::ios::binary | std::ios::in | std::ios::out);
  file.seekp(100);
  file.put(static_cast<char>(0xFF));
  file.close();

  // Verify
  query::Query verify_query;
  verify_query.type = query::QueryType::DUMP_VERIFY;
  verify_query.filepath = test_filepath_;

  std::string response = handler_->Handle(verify_query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0);
  EXPECT_TRUE(response.find("verification failed") != std::string::npos);
}

// ============================================================================
// DUMP_INFO Tests
// ============================================================================

TEST_F(DumpHandlerTest, DumpInfoBasic) {
  // First save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  handler_->Handle(save_query, conn_ctx_);

  // Get info
  query::Query info_query;
  info_query.type = query::QueryType::DUMP_INFO;
  info_query.filepath = test_filepath_;

  std::string response = handler_->Handle(info_query, conn_ctx_);

  EXPECT_TRUE(response.find("OK DUMP_INFO") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("version:") != std::string::npos);
  EXPECT_TRUE(response.find("gtid:") != std::string::npos);
  EXPECT_TRUE(response.find("tables:") != std::string::npos);
  EXPECT_TRUE(response.find("file_size:") != std::string::npos);
  EXPECT_TRUE(response.find("timestamp:") != std::string::npos);
  EXPECT_TRUE(response.find("END") != std::string::npos);
}

TEST_F(DumpHandlerTest, DumpInfoRequiresFilepath) {
  query::Query query;
  query.type = query::QueryType::DUMP_INFO;
  // No filepath

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0);
  EXPECT_TRUE(response.find("requires a filepath") != std::string::npos);
}

TEST_F(DumpHandlerTest, DumpInfoNonExistentFile) {
  query::Query query;
  query.type = query::QueryType::DUMP_INFO;
  query.filepath = "/tmp/nonexistent.dmp";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0);
}

// ============================================================================
// DUMP_STATUS Tests
// ============================================================================

TEST_F(DumpHandlerTest, DumpStatusBasicIdle) {
  query::Query query;
  query.type = query::QueryType::DUMP_STATUS;

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK DUMP_STATUS") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("save_in_progress: false") != std::string::npos);
  EXPECT_TRUE(response.find("load_in_progress: false") != std::string::npos);
  EXPECT_TRUE(response.find("replication_paused_for_dump: false") != std::string::npos);
  EXPECT_TRUE(response.find("status: IDLE") != std::string::npos);
  EXPECT_TRUE(response.find("END") != std::string::npos);
}

TEST_F(DumpHandlerTest, DumpStatusDuringSave) {
  // Simulate DUMP SAVE in progress
  dump_save_in_progress_ = true;

  query::Query query;
  query.type = query::QueryType::DUMP_STATUS;

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK DUMP_STATUS") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("save_in_progress: true") != std::string::npos);
  EXPECT_TRUE(response.find("load_in_progress: false") != std::string::npos);
  EXPECT_TRUE(response.find("status: SAVE_IN_PROGRESS") != std::string::npos);

  // Clean up
  dump_save_in_progress_ = false;
}

TEST_F(DumpHandlerTest, DumpStatusDuringLoad) {
  // Simulate DUMP LOAD in progress
  dump_load_in_progress_ = true;

  query::Query query;
  query.type = query::QueryType::DUMP_STATUS;

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK DUMP_STATUS") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("save_in_progress: false") != std::string::npos);
  EXPECT_TRUE(response.find("load_in_progress: true") != std::string::npos);
  EXPECT_TRUE(response.find("status: LOAD_IN_PROGRESS") != std::string::npos);

  // Clean up
  dump_load_in_progress_ = false;
}

TEST_F(DumpHandlerTest, DumpStatusReplicationPaused) {
  // Simulate replication paused for dump
  replication_paused_for_dump_ = true;

  query::Query query;
  query.type = query::QueryType::DUMP_STATUS;

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK DUMP_STATUS") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("replication_paused_for_dump: true") != std::string::npos);

  // Clean up
  replication_paused_for_dump_ = false;
}

TEST_F(DumpHandlerTest, DumpStatusSanitizesDelimitedProgressFields) {
  DumpProgress progress;
  handler_ctx_->dump_progress = &progress;
  progress.Reset(DumpStatus::LOADING, "bad\r\nEND\r\nfile.dmp", 1);
  progress.UpdateTable("table\r\nEND\r\nname", 0);
  progress.Fail("failed\r\nEND\r\nnow");

  query::Query query;
  query.type = query::QueryType::DUMP_STATUS;

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("OK DUMP_STATUS") == 0) << "Response: " << response;
  EXPECT_EQ(response.find("bad\r\nEND"), std::string::npos);
  EXPECT_EQ(response.find("table\r\nEND"), std::string::npos);
  EXPECT_EQ(response.find("failed\r\nEND"), std::string::npos);
  EXPECT_EQ(response.rfind("END"), response.size() - 3);
}

// ============================================================================
// GTID Tests (Critical for Replication)
// ============================================================================

TEST_F(DumpHandlerTest, GtidPreservationAcrossSaveLoad) {
  // Note: Full GTID restoration testing via BinlogReader is verified through
  // manual integration tests (requires MySQL connection).
  //
  // DUMP LOAD sets GTID on BinlogReader regardless of whether
  // replication was running before, enabling manual REPLICATION START after LOAD.
  //
  // For now, verify that GTID is empty when no binlog_reader is present.

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  handler_->Handle(save_query, conn_ctx_);

  query::Query info_query;
  info_query.type = query::QueryType::DUMP_INFO;
  info_query.filepath = test_filepath_;
  std::string info_response = handler_->Handle(info_query, conn_ctx_);

  // GTID should be empty since no binlog_reader
  EXPECT_TRUE(info_response.find("gtid:") != std::string::npos);
}

// ============================================================================
// Integrity Tests
// ============================================================================

TEST_F(DumpHandlerTest, SaveLoadRoundTripPreservesAllData) {
  // Add more test data
  for (int i = 4; i <= 100; ++i) {
    std::string content = "document " + std::to_string(i);
    auto doc_id = table_ctx_->doc_store->AddDocument(std::to_string(i), {{"content", content}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id), content);
  }

  // Save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(save_response.find("OK SAVED") == 0);

  // Get original stats
  size_t original_doc_count = table_ctx_->doc_store->Size();
  auto original_stats = table_ctx_->index->GetStatistics();

  // Clear data
  table_ctx_->index = std::make_unique<index::Index>(2);
  table_ctx_->doc_store = std::make_unique<storage::DocumentStore>();
  table_contexts_["test_table"] = table_ctx_.get();

  // Load
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0);

  // Verify all data is preserved
  EXPECT_EQ(table_ctx_->doc_store->Size(), original_doc_count);
  auto loaded_stats = table_ctx_->index->GetStatistics();
  EXPECT_EQ(loaded_stats.total_terms, original_stats.total_terms);
  EXPECT_EQ(loaded_stats.total_postings, original_stats.total_postings);

  // Verify specific documents are present
  for (int i = 1; i <= 100; ++i) {
    auto doc_id = table_ctx_->doc_store->GetDocId(std::to_string(i));
    ASSERT_TRUE(doc_id.has_value()) << "Document " << i << " not found";
    EXPECT_EQ(static_cast<storage::DocId>(i), doc_id.value()) << "Document " << i << " has wrong ID";
  }
}

// ============================================================================
// Null Config Tests
// ============================================================================

TEST_F(DumpHandlerTest, DumpSaveWithNullConfig) {
  // Create handler context with null config
  auto null_config_ctx = mygramdb::testing::MakeHandlerContext(*stats_, /*full_config=*/nullptr, "/tmp",
                                                               dump_load_in_progress_, dump_save_in_progress_,
                                                               optimization_in_progress_, replication_paused_for_dump_);
  null_config_ctx.table_catalog = table_catalog_.get();
  null_config_ctx.replication_pause_counter = &replication_pause_counter_;

  DumpHandler null_config_handler(null_config_ctx);

  // Try to save dump
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = test_filepath_;

  std::string response = null_config_handler.Handle(query, conn_ctx_);

  // Should return error
  EXPECT_TRUE(response.find("ERROR") == 0);
  EXPECT_TRUE(response.find("configuration is not available") != std::string::npos);
}

// ============================================================================
// Exception Safety Tests
// ============================================================================

TEST_F(DumpHandlerTest, ReadOnlyFlagResetOnException) {
  // Save a valid dump first
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(save_response.find("OK SAVED") == 0);

  // Verify read_only is false after successful save
  EXPECT_FALSE(dump_save_in_progress_);

  // Try to save to an invalid path (should trigger exception or error)
  query::Query invalid_query;
  invalid_query.type = query::QueryType::DUMP_SAVE;
  invalid_query.filepath = "/invalid/path/that/does/not/exist/test.dmp";

  std::string error_response = handler_->Handle(invalid_query, conn_ctx_);

  // Even if error occurs, read_only should be reset to false
  EXPECT_FALSE(dump_save_in_progress_) << "read_only flag should be reset even on error";
  EXPECT_TRUE(error_response.find("ERROR") == 0 || error_response.find("Failed") != std::string::npos);
}

#ifdef USE_MYSQL
TEST_F(DumpHandlerTest, DumpSaveWarnsButAllowedDuringSyncOperation) {
  // Note: This test runs with sync_manager = nullptr
  // The actual SYNC warning logic is tested in integration tests
  // where SyncOperationManager is properly initialized

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);

  // DUMP SAVE should succeed
  EXPECT_TRUE(save_response.find("OK SAVED") == 0) << "Dump save should succeed";
}

TEST_F(DumpHandlerTest, DumpLoadBlockedDuringSyncOperation) {
  // Note: This test runs with sync_manager = nullptr
  // The actual SYNC blocking logic is tested in integration tests
  // where SyncOperationManager is properly initialized

  // First create a dump file to load
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(save_response.find("OK SAVED") == 0);

  // Try to load dump (should succeed since sync_manager is nullptr)
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);

  // Should succeed (SYNC check is skipped when sync_manager is nullptr)
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Dump load should succeed when sync_manager is not configured";
}
#endif

TEST_F(DumpHandlerTest, DumpSaveRefusedWhileInitialDataIsNotReady) {
  bool initial_data_ready = false;
  handler_ctx_->initial_data.is_ready = [&initial_data_ready]() { return initial_data_ready; };

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string refused = handler_->Handle(save_query, conn_ctx_);

  EXPECT_EQ(refused.rfind("ERROR 6029 ", 0), 0U) << "Response: " << refused;
  EXPECT_FALSE(dump_save_in_progress_.load());
  EXPECT_FALSE(replication_paused_for_dump_.load());
  EXPECT_TRUE(std::filesystem::is_empty(test_dump_dir_));

  initial_data_ready = true;
  std::string saved = handler_->Handle(save_query, conn_ctx_);
  EXPECT_EQ(saved.rfind("OK SAVED", 0), 0U) << "Response: " << saved;
  EXPECT_TRUE(std::filesystem::exists(test_dump_dir_ / test_filepath_));
}

}  // namespace mygramdb::server
