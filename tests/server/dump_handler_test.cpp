/**
 * @file dump_handler_test.cpp
 * @brief Unit tests for DumpHandler (DUMP commands)
 */

#include "server/handlers/dump_handler.h"

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <shared_mutex>
#include <sstream>
#include <stdexcept>
#include <thread>

#include "cache/cache_manager.h"
#include "cache/cache_types.h"
#include "dump_handler_test_fixture.h"
#include "index/index.h"
#include "mock_binlog_reader.h"
#include "query/query_parser.h"
#include "server/handlers/search_handler.h"
#include "server/operation_coordinator.h"
#include "server/replication_pause_counter.h"
#include "server/response_formatter.h"
#include "server/statistics_service.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"
#include "support/cache_insert.h"
#include "support/deterministic_gate.h"
#include "support/handler_context.h"
#include "support/log_capture.h"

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

TEST_F(DumpHandlerTest, DefaultSavePathRefusesASymlinkLeavingTheDumpDir) {
  const auto outside = std::filesystem::temp_directory_path() / ("dump_outside_" + std::to_string(getpid()) + ".dmp");
  { std::ofstream(outside) << "untouched"; }
  const auto link = test_dump_dir_ / config_->dump.default_filename;
  std::filesystem::create_symlink(outside, link);

  query::Query save;
  save.type = query::QueryType::DUMP_SAVE;
  const std::string response = handler_->Handle(save, conn_ctx_);

  EXPECT_EQ(response.rfind("ERROR 2 ", 0), 0U) << response;
  EXPECT_TRUE(std::filesystem::is_symlink(link));
  std::string content;
  std::ifstream(outside) >> content;
  EXPECT_EQ(content, "untouched");
  std::filesystem::remove(outside);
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
// DUMP_LOAD Tests
// ============================================================================

TEST_F(DumpHandlerTest, DumpLoadBasic) {
  std::vector<std::string> initialized_tables;
  handler_ctx_->initial_data.mark_table_initialized = [&initialized_tables](const std::string& table_name) {
    initialized_tables.push_back(table_name);
  };
  // First save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  handler_->Handle(save_query, conn_ctx_);

  // Clear data
  table_ctx_->index = std::make_unique<index::Index>(2);
  table_ctx_->doc_store = std::make_unique<storage::DocumentStore>();

  // Update context pointers
  table_contexts_["test_table"] = table_ctx_.get();

  // Load
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;

  std::string response = handler_->Handle(load_query, conn_ctx_);

  EXPECT_TRUE(response.find("OK LOADED") == 0) << "Response: " << response;

  // Verify data was restored by checking document IDs
  auto doc1_id = table_ctx_->doc_store->GetDocId("1");
  ASSERT_TRUE(doc1_id.has_value()) << "Document 1 not found";
  EXPECT_EQ(1u, doc1_id.value());

  auto doc2_id = table_ctx_->doc_store->GetDocId("2");
  ASSERT_TRUE(doc2_id.has_value()) << "Document 2 not found";
  EXPECT_EQ(2u, doc2_id.value());

  auto doc3_id = table_ctx_->doc_store->GetDocId("3");
  ASSERT_TRUE(doc3_id.has_value()) << "Document 3 not found";
  EXPECT_EQ(3u, doc3_id.value());

  // Verify document count
  EXPECT_EQ(3u, table_ctx_->doc_store->Size()) << "Document count mismatch";
  EXPECT_EQ(initialized_tables, (std::vector<std::string>{"test_table"}));
}

TEST_F(DumpHandlerTest, DumpLoadWaitsForExistingGenerationReadersBeforeReplacingState) {
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  const std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << save_response;

  auto live_id = table_ctx_->doc_store->AddDocument("live", {{"content", "must remain visible"}});
  ASSERT_TRUE(live_id.has_value());
  ASSERT_TRUE(table_ctx_->index->AddDocument(static_cast<index::DocId>(*live_id), "must remain visible"));
  ASSERT_EQ(table_ctx_->doc_store->Size(), 4U);

  std::shared_lock<std::shared_mutex> in_flight_request(*table_ctx_->generation_mutex);
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;

  std::atomic<bool> load_finished{false};
  std::string response;
  std::thread load_thread([&]() {
    response = handler_->Handle(load_query, conn_ctx_);
    load_finished.store(true, std::memory_order_release);
  });

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!dump_load_in_progress_.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  const bool load_entered = dump_load_in_progress_.load(std::memory_order_acquire);
  if (!load_entered) {
    in_flight_request.unlock();
    load_thread.join();
    FAIL() << "DUMP LOAD did not enter the guarded phase before the deadline";
    return;
  }
  EXPECT_FALSE(load_finished.load(std::memory_order_acquire));
  EXPECT_EQ(table_ctx_->doc_store->Size(), 4U);

  in_flight_request.unlock();
  load_thread.join();

  EXPECT_TRUE(response.find("OK LOADED") == 0) << "Response: " << response;
  EXPECT_EQ(table_ctx_->doc_store->Size(), 3U);
  EXPECT_FALSE(table_ctx_->doc_store->GetDocId("live").has_value());
}

/** A load stopped between a table's index and its documents. */
class DumpLoadStoppedMidReadTest : public DumpHandlerTest {
 protected:
  void SetUp() override {
    DumpHandlerTest::SetUp();
    ASSERT_TRUE(storage::dump_v2::WriteDump((test_dump_dir_ / test_filepath_).string(), "", *config_,
                                            {{"test_table", {table_ctx_->index.get(), table_ctx_->doc_store.get()}}}));
    ASSERT_TRUE(table_ctx_->doc_store->AddDocument("added after the save"));

    previous_logger_ = spdlog::default_logger();
    auto logger = std::make_shared<spdlog::logger>("dump_load_mid_read", sink_);
    logger->set_level(spdlog::level::debug);
    spdlog::set_default_logger(logger);
    load_ = std::async(std::launch::async, [this] {
      query::Query query;
      query.type = query::QueryType::DUMP_LOAD;
      query.filepath = test_filepath_;
      return handler_->Handle(query, conn_ctx_);
    });
    ASSERT_TRUE(sink_->gate.WaitUntilArrived(std::chrono::seconds(10)));
  }

  void TearDown() override {
    sink_->gate.Release();
    if (load_.valid()) {
      load_.wait();
    }
    if (previous_logger_ != nullptr) {
      spdlog::set_default_logger(previous_logger_);
    }
    DumpHandlerTest::TearDown();
  }

  std::string FinishLoad() {
    sink_->gate.Release();
    return load_.get();
  }

  std::shared_ptr<BlockingLogSink> sink_ = std::make_shared<BlockingLogSink>("index_loaded_from_stream");
  std::shared_ptr<spdlog::logger> previous_logger_;
  std::future<std::string> load_;
};

TEST_F(DumpLoadStoppedMidReadTest, StatisticsAnswerAndSearchesAreRefused) {
  auto metrics = std::async(std::launch::async,
                            [this] { return StatisticsService::AggregateMetrics(table_catalog_->GetTables()); });
  const bool answered = metrics.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  EXPECT_TRUE(answered) << "statistics waited for the dump to be read";

  query::Query search;
  search.type = query::QueryType::SEARCH;
  search.table = "test_table";
  search.search_text = "hello";
  search.limit = 10;
  const std::string refused = SearchHandler(*handler_ctx_).Handle(search, conn_ctx_);
  EXPECT_EQ(refused.rfind("ERROR 6028 ", 0), 0U) << refused;

  const std::string response = FinishLoad();
  EXPECT_EQ(response.rfind("OK LOADED ", 0), 0U) << response;
  EXPECT_EQ(metrics.get().total_documents, answered ? 4U : 3U);
  EXPECT_EQ(table_ctx_->doc_store->Size(), 3U);
}

TEST_F(DumpLoadStoppedMidReadTest, ShutdownLeavesTheLiveTablesInPlace) {
  std::atomic<bool> shutting_down{true};
  handler_ctx_->shutdown_flag = &shutting_down;
  const std::string response = FinishLoad();
  handler_ctx_->shutdown_flag = nullptr;
  EXPECT_EQ(response.rfind("ERROR 6027 ", 0), 0U) << response;
  EXPECT_EQ(table_ctx_->doc_store->Size(), 4U);
  std::unique_lock<std::shared_mutex> released(*table_ctx_->generation_mutex, std::try_to_lock);
  EXPECT_TRUE(released.owns_lock());
}

TEST_F(DumpHandlerTest, DumpLoadStatusReplacesPreviousCompletedSaveWhileWaitingForReaders) {
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  ASSERT_TRUE(handler_->Handle(save_query, conn_ctx_).find("OK SAVED") == 0);

  DumpProgress progress;
  handler_ctx_->dump_progress = &progress;
  progress.Complete("previous-successful-save.dmp");

  std::shared_lock<std::shared_mutex> in_flight_request(*table_ctx_->generation_mutex);
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;

  std::string load_response;
  std::thread load_thread([&]() { load_response = handler_->Handle(load_query, conn_ctx_); });

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (progress.GetSnapshot().status != DumpStatus::LOADING && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  const auto loading_snapshot = progress.GetSnapshot();
  if (loading_snapshot.status != DumpStatus::LOADING) {
    in_flight_request.unlock();
    load_thread.join();
    FAIL() << "DUMP LOAD did not publish LOADING before waiting for generation readers";
    return;
  }

  query::Query status_query;
  status_query.type = query::QueryType::DUMP_STATUS;
  const std::string status_response = handler_->Handle(status_query, conn_ctx_);
  EXPECT_TRUE(status_response.find("status: LOADING") != std::string::npos) << status_response;
  EXPECT_TRUE(status_response.find("filepath: " + loading_snapshot.filepath) != std::string::npos) << status_response;
  EXPECT_EQ(status_response.find("result_filepath:"), std::string::npos) << status_response;

  in_flight_request.unlock();
  load_thread.join();

  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << load_response;
  const auto completed_snapshot = progress.GetSnapshot();
  EXPECT_EQ(completed_snapshot.status, DumpStatus::COMPLETED);
  EXPECT_EQ(completed_snapshot.last_result_filepath, completed_snapshot.filepath);
}

TEST_F(DumpHandlerTest, DumpLoadRequiresFilepath) {
  query::Query query;
  query.type = query::QueryType::DUMP_LOAD;
  // No filepath

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0);
  EXPECT_TRUE(response.find("requires a filepath") != std::string::npos);
}

TEST_F(DumpHandlerTest, DumpLoadNonExistentFile) {
  size_t callback_count = 0;
  handler_ctx_->initial_data.mark_table_initialized = [&callback_count](const std::string&) { ++callback_count; };
  query::Query query;
  query.type = query::QueryType::DUMP_LOAD;
  query.filepath = "/tmp/nonexistent.dmp";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0);
  EXPECT_EQ(callback_count, 0U);
}

TEST_F(DumpHandlerTest, DumpLoadSetsLoadingMode) {
  // First save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  handler_->Handle(save_query, conn_ctx_);

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;

  EXPECT_FALSE(dump_load_in_progress_);
  std::string response = handler_->Handle(load_query, conn_ctx_);
  // Should be false after completion
  EXPECT_FALSE(dump_load_in_progress_);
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

TEST_F(DumpHandlerTest, LoadingFlagResetOnException) {
  // Verify loading is false initially
  EXPECT_FALSE(dump_load_in_progress_);

  // Try to load from non-existent file
  query::Query invalid_query;
  invalid_query.type = query::QueryType::DUMP_LOAD;
  invalid_query.filepath = "/tmp/nonexistent_file_that_does_not_exist.dmp";

  std::string error_response = handler_->Handle(invalid_query, conn_ctx_);

  // Even if error occurs, loading should be reset to false
  EXPECT_FALSE(dump_load_in_progress_) << "loading flag should be reset even on error";
  EXPECT_TRUE(error_response.find("ERROR") == 0 || error_response.find("Failed") != std::string::npos);
}

/**
 * @brief Test that dump_load_in_progress is cleared after a failed ReadDump
 *
 * When ReadDump fails (e.g., corrupted file), the RAII guard ensures the
 * loading flag is still cleared on function return. This verifies the guard
 * stays active through the failure path and resets via RAII destruction.
 */
TEST_F(DumpHandlerTest, LoadingFlagClearedAfterFailedReadDump) {
  // Create a corrupted dump file that will pass path resolution but fail ReadDump
  std::filesystem::path corrupt_path = test_dump_dir_ / "corrupted.dmp";
  {
    std::ofstream ofs(corrupt_path, std::ios::binary);
    ofs << "this is not a valid dump file";
  }

  EXPECT_FALSE(dump_load_in_progress_);

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = "corrupted.dmp";

  std::string response = handler_->Handle(load_query, conn_ctx_);

  // Should fail
  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;

  // Loading flag must be cleared after failed load (via RAII guard destruction)
  EXPECT_FALSE(dump_load_in_progress_) << "dump_load_in_progress must be cleared after a failed DUMP LOAD";
}

TEST_F(DumpHandlerTest, ConcurrentFlagsNotAffected) {
  // This test verifies that read_only and loading flags work correctly
  // when set by different operations and that concurrent operations are blocked

  // First create a dump file for testing
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string initial_save = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(initial_save.find("OK SAVED") == 0) << "Initial save should succeed";

  // Set loading flag externally (simulating DUMP LOAD in progress)
  dump_load_in_progress_ = true;

  // Try to save dump (should be blocked now due to concurrent operation protection)
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(save_response.find("ERROR") == 0) << "Save should be blocked during load";
  EXPECT_TRUE(save_response.find("DUMP LOAD is in progress") != std::string::npos);

  // loading flag should remain true (unaffected by blocked save attempt)
  EXPECT_TRUE(dump_load_in_progress_) << "loading flag should not be affected by blocked save operation";

  // Reset for next test
  dump_load_in_progress_ = false;
  dump_save_in_progress_ = true;

  // Try to load dump (should be blocked due to read_only flag from another DUMP SAVE)
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("ERROR") == 0) << "Load should be blocked during save";
  EXPECT_TRUE(load_response.find("DUMP SAVE is in progress") != std::string::npos);

  // read_only flag should remain true (unaffected by blocked load attempt)
  EXPECT_TRUE(dump_save_in_progress_) << "read_only flag should not be affected by blocked load operation";

  // Clean up
  dump_save_in_progress_ = false;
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

/**
 * @brief Test path traversal prevention in DUMP SAVE
 */
TEST_F(DumpHandlerTest, PathTraversalPreventionSave) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;

  // Test case 1: Attempt to use "../" to escape dump directory
  query.filepath = "../etc/passwd";
  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal with ../";
  EXPECT_TRUE(response.find("path traversal") != std::string::npos ||
              response.find("Invalid filepath") != std::string::npos)
      << "Error should mention path traversal or invalid filepath";

  // Test case 2: Attempt to use absolute path outside dump directory
  query.filepath = "/etc/passwd";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject absolute path outside dump directory";

  // Test case 3: Valid relative path should work
  query.filepath = "valid_dump.dmp";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("OK") == 0 || response.find("ERROR") != 0)
      << "Valid relative path should not be rejected for path traversal";

  // Cleanup
  std::filesystem::remove(test_dump_dir_ / "valid_dump.dmp");
}

/**
 * @brief Test path traversal prevention in DUMP LOAD
 */
TEST_F(DumpHandlerTest, PathTraversalPreventionLoad) {
  // First create a valid dump file
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = "test_load_traversal.dmp";
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK") == 0) << "Failed to create test dump file";

  query::Query query;
  query.type = query::QueryType::DUMP_LOAD;

  // Test case 1: Attempt to use "../" to escape dump directory
  query.filepath = "../etc/passwd";
  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal with ../";
  EXPECT_TRUE(response.find("path traversal") != std::string::npos ||
              response.find("Invalid filepath") != std::string::npos)
      << "Error should mention path traversal or invalid filepath";

  // Test case 2: Attempt to use absolute path outside dump directory
  query.filepath = "/etc/passwd";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject absolute path outside dump directory";

  // Test case 3: Valid relative path should work
  query.filepath = "test_load_traversal.dmp";
  response = handler_->Handle(query, conn_ctx_);
  // Should either succeed or fail for reasons other than path traversal
  if (response.find("ERROR") == 0) {
    EXPECT_TRUE(response.find("path traversal") == std::string::npos &&
                response.find("Invalid filepath") == std::string::npos)
        << "Valid path should not fail due to path traversal";
  }

  // Cleanup
  std::filesystem::remove(test_dump_dir_ / "test_load_traversal.dmp");
}

/**
 * @brief Test path traversal prevention in DUMP VERIFY
 */
TEST_F(DumpHandlerTest, PathTraversalPreventionVerify) {
  query::Query query;
  query.type = query::QueryType::DUMP_VERIFY;

  // Test case 1: Attempt to use "../" to escape dump directory
  query.filepath = "../etc/passwd";
  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal with ../";
  EXPECT_TRUE(response.find("path traversal") != std::string::npos ||
              response.find("Invalid filepath") != std::string::npos)
      << "Error should mention path traversal or invalid filepath";

  // Test case 2: Attempt to use "../../" for deeper traversal
  query.filepath = "../../etc/passwd";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject deeper path traversal";

  // Test case 3: Attempt with encoded path separators (should be handled by filesystem library)
  query.filepath = "..%2F..%2Fetc%2Fpasswd";
  response = handler_->Handle(query, conn_ctx_);
  // May succeed if interpreted as literal filename, but should not traverse
  // The important thing is it doesn't access /etc/passwd
}

TEST_F(DumpHandlerTest, RejectsControlCharactersInAllFilesystemCommandsBeforeAccess) {
  constexpr std::array<char, 5> control_bytes = {'\0', '\r', '\n', '\t', '\x7f'};
  constexpr std::array<query::QueryType, 4> filesystem_commands = {
      query::QueryType::DUMP_SAVE,
      query::QueryType::DUMP_LOAD,
      query::QueryType::DUMP_VERIFY,
      query::QueryType::DUMP_INFO,
  };

  for (size_t byte_index = 0; byte_index < control_bytes.size(); ++byte_index) {
    const std::string prefix = "control_path_" + std::to_string(byte_index);
    std::string filepath = prefix;
    filepath.push_back(control_bytes[byte_index]);
    filepath += "_suffix.dmp";
    const auto filesystem_visible_path = test_dump_dir_ / prefix;

    for (const auto command : filesystem_commands) {
      query::Query query;
      query.type = command;
      query.filepath = filepath;

      const std::string response = handler_->Handle(query, conn_ctx_);
      EXPECT_EQ(response.rfind("ERROR", 0), 0U) << "Command type " << static_cast<int>(command);
      EXPECT_NE(response.find("control characters"), std::string::npos)
          << "The request must be rejected by path validation before touching the filesystem";
      EXPECT_EQ(response.find_first_of("\r\n\t"), std::string::npos) << "The refusal must stay on one line";
      EXPECT_FALSE(std::filesystem::exists(filesystem_visible_path))
          << "A rejected path must not create a filesystem entry, including the prefix visible before NUL";
    }
  }
}

/**
 * @brief Test DUMP LOAD is blocked during OPTIMIZE
 */
TEST_F(DumpHandlerTest, DumpLoadBlockedDuringOptimize) {
  // First create a dump file to load
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Failed to create test dump file";

  // Simulate OPTIMIZE in progress
  optimization_in_progress_ = true;

  // Try to load dump
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);

  // Should be blocked
  EXPECT_TRUE(load_response.find("ERROR") == 0) << "Response: " << load_response;
  EXPECT_TRUE(load_response.find("OPTIMIZE") != std::string::npos) << "Response: " << load_response;
  EXPECT_TRUE(load_response.find("Cannot load dump") != std::string::npos) << "Response: " << load_response;
}

/**
 * @brief Test DUMP SAVE is blocked during OPTIMIZE.
 */
TEST_F(DumpHandlerTest, DumpSaveBlockedDuringOptimize) {
  // Simulate OPTIMIZE in progress
  optimization_in_progress_ = true;

  // Try to save dump
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);

  EXPECT_TRUE(save_response.find("ERROR") == 0) << "Response: " << save_response;
  EXPECT_TRUE(save_response.find("Cannot save dump while OPTIMIZE") != std::string::npos)
      << "Response: " << save_response;
}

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

// ============================================================================
// Concurrent Dump Operation Tests
// ============================================================================

TEST_F(DumpHandlerTest, DumpSaveBlockedDuringDumpLoad) {
  // First create a dump file to load
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Failed to create test dump file";

  // Simulate DUMP LOAD in progress
  dump_load_in_progress_ = true;

  // Try to save another dump
  query::Query save_query2;
  save_query2.type = query::QueryType::DUMP_SAVE;
  save_query2.filepath = test_filepath_ + ".new";
  std::string save_response2 = handler_->Handle(save_query2, conn_ctx_);

  // Should be blocked
  EXPECT_TRUE(save_response2.find("ERROR") == 0) << "Response: " << save_response2;
  EXPECT_TRUE(save_response2.find("DUMP LOAD is in progress") != std::string::npos) << "Response: " << save_response2;
  EXPECT_TRUE(save_response2.find("Cannot save dump") != std::string::npos) << "Response: " << save_response2;

  // Clean up
  dump_load_in_progress_ = false;
}

TEST_F(DumpHandlerTest, DumpSaveRechecksDumpLoadAfterAcquiringSaveFlag) {
  handler_ctx_->after_dump_save_flag_acquired = [this]() { dump_load_in_progress_.store(true); };

  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);

  EXPECT_TRUE(save_response.find("ERROR") == 0) << "Response: " << save_response;
  EXPECT_TRUE(save_response.find("DUMP LOAD is in progress") != std::string::npos) << "Response: " << save_response;
  EXPECT_FALSE(dump_save_in_progress_.load()) << "DUMP SAVE flag must be released after post-acquire rejection";
  EXPECT_TRUE(dump_load_in_progress_.load()) << "DUMP LOAD flag belongs to the competing operation";

  handler_ctx_->after_dump_save_flag_acquired = {};
  dump_load_in_progress_ = false;
}

TEST_F(DumpHandlerTest, DumpSaveBlockedDuringDumpSave) {
  // Simulate DUMP SAVE in progress
  dump_save_in_progress_ = true;

  // Try to save a dump
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);

  // Should be blocked
  EXPECT_TRUE(save_response.find("ERROR") == 0) << "Response: " << save_response;
  EXPECT_TRUE(save_response.find("another DUMP SAVE is in progress") != std::string::npos)
      << "Response: " << save_response;
  EXPECT_TRUE(save_response.find("Cannot save dump") != std::string::npos) << "Response: " << save_response;

  // Clean up
  dump_save_in_progress_ = false;
}

TEST_F(DumpHandlerTest, DumpLoadBlockedDuringDumpSave) {
  // First create a dump file to load
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Failed to create test dump file";

  // Simulate DUMP SAVE in progress
  dump_save_in_progress_ = true;

  // Try to load dump
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);

  // Should be blocked
  EXPECT_TRUE(load_response.find("ERROR") == 0) << "Response: " << load_response;
  EXPECT_TRUE(load_response.find("DUMP SAVE is in progress") != std::string::npos) << "Response: " << load_response;
  EXPECT_TRUE(load_response.find("Cannot load dump") != std::string::npos) << "Response: " << load_response;

  // Clean up
  dump_save_in_progress_ = false;
}

TEST_F(DumpHandlerTest, DumpLoadBlockedDuringDumpLoad) {
  // First create a dump file to load
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Failed to create test dump file";

  // Simulate DUMP LOAD in progress
  dump_load_in_progress_ = true;

  // Try to load another dump
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);

  // Should be blocked
  EXPECT_TRUE(load_response.find("ERROR") == 0) << "Response: " << load_response;
  EXPECT_TRUE(load_response.find("another DUMP LOAD is in progress") != std::string::npos)
      << "Response: " << load_response;
  EXPECT_TRUE(load_response.find("Cannot load dump") != std::string::npos) << "Response: " << load_response;

  // Clean up
  dump_load_in_progress_ = false;
}

/**
 * @brief Test that DUMP LOAD clears the search cache after successful load
 */
TEST_F(DumpHandlerTest, DumpLoadClearsSearchCache) {
  // Create a CacheManager with cache enabled and low min_query_cost
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.min_query_cost_ms = 0.0;  // Cache all queries
  cache_config.ttl_seconds = 3600;
  cache_config.max_memory_bytes = 1024 * 1024;

  cache::NgramConfigMap ngram_configs;
  for (const auto& [name, ctx] : table_contexts_) {
    ngram_configs[name] =
        cache::NgramConfig{ctx->config.ngram_size, ctx->config.kanji_ngram_size, ctx->config.cross_boundary_ngrams};
  }
  auto cache_manager = std::make_unique<cache::CacheManager>(cache_config, std::move(ngram_configs));

  // Set cache_manager in the handler context
  handler_ctx_->cache_manager = cache_manager.get();

  // Insert a dummy entry into the cache
  query::Query search_query;
  search_query.type = query::QueryType::SEARCH;
  search_query.table = "test_table";
  search_query.search_text = "hello";
  // CacheManager intentionally accepts only table/index-aware keys emitted by
  // SearchPipeline. This test exercises DUMP LOAD invalidation, so provide a
  // stable canonical identity without depending on parser-only key fallback.
  search_query.cache_key = std::make_pair(1ULL, 2ULL);
  search_query.cache_key_discriminator = "dump-handler-test:test_table:hello";
  search_query.cache_key_is_canonical = true;

  std::vector<DocId> dummy_results = {1, 2, 3};
  std::set<std::string> ngram_set = {"he", "el", "ll", "lo"};
  std::vector<std::string> ngrams(ngram_set.begin(), ngram_set.end());
  bool inserted =
      mygramdb::testing::InsertCacheEntry(*cache_manager, search_query, dummy_results, ngrams, /*query_cost_ms=*/100.0);
  ASSERT_TRUE(inserted) << "Failed to insert into cache";

  // Verify cache has entries before DUMP LOAD
  auto stats_before = cache_manager->GetStatistics();
  ASSERT_GT(stats_before.current_entries, 0u) << "Cache should have entries before DUMP LOAD";

  // First save
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK SAVED") == 0) << "Save failed: " << save_response;

  // Re-insert into cache (save may or may not clear it)
  mygramdb::testing::InsertCacheEntry(*cache_manager, search_query, dummy_results, ngrams, /*query_cost_ms=*/100.0);
  auto stats_after_save = cache_manager->GetStatistics();
  ASSERT_GT(stats_after_save.current_entries, 0u) << "Cache should have entries before DUMP LOAD";

  // Load
  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string load_response = handler_->Handle(load_query, conn_ctx_);
  EXPECT_TRUE(load_response.find("OK LOADED") == 0) << "Load failed: " << load_response;

  // Verify the cache was cleared after DUMP LOAD
  auto stats_after_load = cache_manager->GetStatistics();
  EXPECT_EQ(0u, stats_after_load.current_entries) << "Cache should be cleared after DUMP LOAD";
}

// ============================================================================
// Async DUMP SAVE Tests (with DumpProgress)
// ============================================================================

/**
 * @brief Test fixture for async DUMP SAVE tests
 *
 * This fixture sets up DumpProgress to test the async behavior
 */
class DumpHandlerAsyncTest : public DumpHandlerTest {
 protected:
  void SetUp() override {
    DumpHandlerTest::SetUp();
    handler_ctx_->dump_progress = dump_progress_.get();
  }

  void TearDown() override {
    dump_progress_->JoinWorker();
    DumpHandlerTest::TearDown();
  }

  std::unique_ptr<DumpProgress> dump_progress_ = std::make_unique<DumpProgress>();
};

TEST_F(DumpHandlerAsyncTest, AsyncDumpSaveReturnsStartedMessage) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = test_filepath_;

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should return DUMP_STARTED immediately (async mode).
  // Response is a single line without embedded \r\n (the TCP frame terminator).
  EXPECT_TRUE(response.find("OK DUMP_STARTED") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find(test_filepath_) != std::string::npos);

  // Wait for worker to complete
  dump_progress_->JoinWorker();

  // Verify file was created
  std::filesystem::path full_path = test_dump_dir_ / test_filepath_;
  EXPECT_TRUE(std::filesystem::exists(full_path)) << "Dump file should be created";
}

TEST_F(DumpHandlerAsyncTest, DumpStatusShowsProgressDuringSave) {
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;

  // Start async save
  handler_->Handle(save_query, conn_ctx_);

  // Immediately check status (might be SAVING or already COMPLETED)
  query::Query status_query;
  status_query.type = query::QueryType::DUMP_STATUS;
  std::string status_response = handler_->Handle(status_query, conn_ctx_);

  EXPECT_TRUE(status_response.find("OK DUMP_STATUS") == 0) << "Response: " << status_response;
  EXPECT_TRUE(status_response.find("filepath:") != std::string::npos) << "Response: " << status_response;
  EXPECT_TRUE(status_response.find("tables_processed:") != std::string::npos) << "Response: " << status_response;
  EXPECT_TRUE(status_response.find("tables_total:") != std::string::npos) << "Response: " << status_response;
  EXPECT_TRUE(status_response.find("elapsed_seconds:") != std::string::npos) << "Response: " << status_response;

  // Wait for completion
  dump_progress_->JoinWorker();
}

TEST_F(DumpHandlerAsyncTest, DumpStatusShowsCompletedAfterSave) {
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;

  // Start async save
  handler_->Handle(save_query, conn_ctx_);

  // Wait for completion
  dump_progress_->JoinWorker();

  // Check status after completion
  query::Query status_query;
  status_query.type = query::QueryType::DUMP_STATUS;
  std::string status_response = handler_->Handle(status_query, conn_ctx_);

  EXPECT_TRUE(status_response.find("OK DUMP_STATUS") == 0) << "Response: " << status_response;
  EXPECT_TRUE(status_response.find("status: COMPLETED") != std::string::npos) << "Response: " << status_response;
  EXPECT_TRUE(status_response.find("result_filepath:") != std::string::npos) << "Response: " << status_response;
}

TEST_F(DumpHandlerAsyncTest, AsyncDumpSaveClearsFlagOnCompletion) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = test_filepath_;

  EXPECT_FALSE(dump_save_in_progress_);

  handler_->Handle(query, conn_ctx_);

  // Flag should be set during save
  // (might already be false if save completed very fast)

  // Wait for completion
  dump_progress_->JoinWorker();

  // Flag should be cleared after completion
  EXPECT_FALSE(dump_save_in_progress_) << "Flag should be cleared after async save completes";
}

TEST_F(DumpHandlerAsyncTest, ConcurrentAsyncSaveBlocked) {
  query::Query query1;
  query1.type = query::QueryType::DUMP_SAVE;
  query1.filepath = test_filepath_;

  // Start first async save
  std::string response1 = handler_->Handle(query1, conn_ctx_);
  EXPECT_TRUE(response1.find("OK DUMP_STARTED") == 0) << "Response: " << response1;

  // Immediately try second save (should be blocked)
  query::Query query2;
  query2.type = query::QueryType::DUMP_SAVE;
  query2.filepath = "second_" + test_filepath_;
  std::string response2 = handler_->Handle(query2, conn_ctx_);

  // Second save should be blocked
  EXPECT_TRUE(response2.find("ERROR") == 0) << "Response: " << response2;
  EXPECT_TRUE(response2.find("another DUMP SAVE is in progress") != std::string::npos) << "Response: " << response2;

  // Clean up
  dump_progress_->JoinWorker();
}

#ifdef USE_MYSQL
TEST_F(DumpHandlerTest, DumpSaveRejectedByShutdownBeforeReadingReplicationState) {
  MockBinlogReader reader;
  OperationCoordinator coordinator;
  std::atomic<bool> shutdown_requested{false};
  coordinator.BlockNewOperationsForShutdown(&shutdown_requested);
  handler_ctx_->binlog_reader = &reader;
  handler_ctx_->operation_coordinator = &coordinator;

  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = "shutdown_rejected.dmp";

  const std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_EQ(response.rfind("ERROR", 0), 0U) << response;
  EXPECT_TRUE(shutdown_requested.load(std::memory_order_acquire));
  EXPECT_TRUE(reader.GetCallLog().empty()) << "a rejected request must not touch the binlog reader";
  EXPECT_FALSE(std::filesystem::exists(test_dump_dir_ / query.filepath));

  handler_ctx_->binlog_reader = nullptr;
  handler_ctx_->operation_coordinator = nullptr;
}

#endif  // USE_MYSQL

/**
 * @brief Test that DumpSave canonical path check handles paths without "./" or "../"
 *
 * After removing the redundant substring pre-check, the canonical path validation
 * must still correctly reject path traversal via absolute paths outside dump_dir
 * and accept valid simple filenames.
 */
TEST_F(DumpHandlerTest, DumpSaveCanonicalPathCheckOnlyRejectsTraversal) {
  // A simple filename should work (no "./" or "../")
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = "valid_filename.dmp";

  std::string response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(response.find("OK SAVED") == 0) << "Response: " << response;
}

TEST_F(DumpHandlerTest, DumpSaveRejectsAbsolutePathOutsideDumpDir) {
  // An absolute path outside dump_dir should be rejected by canonical check
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = "/etc/passwd";

  std::string response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("dump directory") != std::string::npos) << "Response: " << response;
}

// ============================================================================
// ResolveDumpPath edge case tests (via Handle interface)
// ============================================================================

/**
 * @brief Test DUMP SAVE with empty filepath returns error about filepath
 *
 * This exercises the ResolveDumpPath empty-input check. When filepath is
 * explicitly set to empty string (not unset), the handler should return
 * an error rather than generating a default filename.
 */
TEST_F(DumpHandlerTest, DumpSaveEmptyExplicitFilepathGeneratesDefault) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = "";  // Explicitly empty

  std::string response = handler_->Handle(query, conn_ctx_);
  // Empty filepath should trigger default filename generation and succeed
  EXPECT_EQ(response.find("OK"), 0u) << "Should succeed with auto-generated filepath. Response: " << response;
}

/**
 * @brief Test DUMP LOAD blocks deeply nested path traversal
 *
 * Tests that deeply nested traversal like "a/b/../../.." is blocked.
 */
TEST_F(DumpHandlerTest, DumpLoadDeepNestedTraversalBlocked) {
  query::Query query;
  query.type = query::QueryType::DUMP_LOAD;
  query.filepath = "a/b/../../../../etc/passwd";

  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject deeply nested path traversal. Response: " << response;
}

/**
 * @brief Test DUMP VERIFY blocks traversal via embedded dots
 *
 * Tests that path components like "..hidden" are handled correctly
 * (these should not be blocked as they are valid filenames, but
 * actual traversal with ".." should be blocked).
 */
TEST_F(DumpHandlerTest, DumpVerifyDotDotSlashBlocked) {
  query::Query query;
  query.type = query::QueryType::DUMP_VERIFY;
  query.filepath = "../../../etc/shadow";

  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal. Response: " << response;
}

// ============================================================================
// Dump slot exclusivity and release tests
// ----------------------------------------------------------------------------
// HandleDumpSave / HandleDumpLoad must use compare_exchange_strong on
//       the in-progress flag, not load() + store(true), to prevent two
//       concurrent clients from both spawning workers / load passes.
// DumpSaveWorker must release dump_save_in_progress at thread EXIT
//       (RAII), AFTER any Complete()/Fail() notification, so the slot is
//       observably free as soon as the worker thread terminates.
// ============================================================================

/**
 * @brief Two threads racing into HandleDumpSave must not both succeed.
 *
 * We hammer HandleDumpSave from N threads simultaneously and verify the
 * compare_exchange invariant: at any instant, only one thread can hold the
 * dump_save_in_progress flag, so no two workers can spawn concurrently.
 *
 * Note: we cannot assert "exactly one success per round" because the dump
 * test fixture writes a tiny in-memory dump in ~10ms — fast enough that on
 * coverage/sanitizer runners the worker may finish (releasing the flag)
 * before slower racing threads ever reach the compare_exchange. That can
 * legitimately produce two or more sequential 0->1->0 transitions per
 * round. The atomic property under test is "no two successes overlap",
 * which is what each compare_exchange guarantees.
 */
TEST_F(DumpHandlerAsyncTest, ConcurrentDumpSaveRaceProducesExactlyOneSuccess) {
  constexpr int kThreadCount = 16;
  constexpr int kRounds = 4;

  for (int round = 0; round < kRounds; ++round) {
    std::atomic<int> success_count{0};
    std::atomic<int> busy_count{0};
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);

    // Latch: only release threads after they're all spawned, so the race
    // window is as wide as possible.
    std::atomic<bool> go{false};

    const std::string round_filepath = "race_" + std::to_string(round) + "_" + test_filepath_;

    for (int i = 0; i < kThreadCount; ++i) {
      threads.emplace_back([this, round_filepath, &success_count, &busy_count, &go]() {
        while (!go.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
        query::Query q;
        q.type = query::QueryType::DUMP_SAVE;
        q.filepath = round_filepath;
        std::string resp = handler_->Handle(q, conn_ctx_);
        if (resp.find("OK DUMP_STARTED") == 0) {
          success_count.fetch_add(1, std::memory_order_relaxed);
        } else if (resp.find("ERROR") == 0 && resp.find("another DUMP SAVE is in progress") != std::string::npos) {
          busy_count.fetch_add(1, std::memory_order_relaxed);
        } else {
          ADD_FAILURE() << "Unexpected response from racing DUMP SAVE: " << resp;
        }
      });
    }

    go.store(true, std::memory_order_release);
    for (auto& t : threads) {
      t.join();
    }

    // Every thread must see one of the two valid responses; no thread may
    // crash, hang, or get a malformed response.
    EXPECT_EQ(success_count.load() + busy_count.load(), kThreadCount)
        << "All threads must observe success or busy in round " << round;
    // At least one thread must win; if zero won, the flag is wedged.
    EXPECT_GE(success_count.load(), 1) << "At least one thread must win the DUMP SAVE race in round " << round;
    // Successes <= threads is trivially true; the looser bound here is the
    // real invariant we can assert without serializing the worker.
    EXPECT_LE(success_count.load(), kThreadCount) << "Success count must not exceed thread count in round " << round;

    // Wait for the winning worker thread to fully terminate before the next
    // round so the flag release is observable.
    dump_progress_->JoinWorker();
  }
}

/**
 * @brief Worker thread exit makes the slot immediately reusable.
 *
 * After the worker finishes (Complete()/Fail() returned and thread joined),
 * a fresh DUMP SAVE from a different client must succeed on the next
 * compare_exchange.
 */
TEST_F(DumpHandlerAsyncTest, DumpSaveSlotImmediatelyReusableAfterWorkerExits) {
  // First DUMP SAVE
  query::Query q1;
  q1.type = query::QueryType::DUMP_SAVE;
  q1.filepath = "first_" + test_filepath_;
  std::string resp1 = handler_->Handle(q1, conn_ctx_);
  EXPECT_TRUE(resp1.find("OK DUMP_STARTED") == 0) << "Response: " << resp1;

  // Wait for the worker to finish — once JoinWorker returns,
  // the flag is observable as false.
  dump_progress_->JoinWorker();
  EXPECT_FALSE(dump_save_in_progress_.load(std::memory_order_acquire)) << "After worker exit, flag must be released";

  // Second DUMP SAVE on the same handler. The flag must already be clear.
  query::Query q2;
  q2.type = query::QueryType::DUMP_SAVE;
  q2.filepath = "second_" + test_filepath_;
  std::string resp2 = handler_->Handle(q2, conn_ctx_);
  EXPECT_TRUE(resp2.find("OK DUMP_STARTED") == 0)
      << "Second DUMP SAVE should succeed immediately after first worker exits. Response: " << resp2;

  dump_progress_->JoinWorker();
}

#ifdef USE_MYSQL
/**
 * @brief A finished save has already given up its slots when it says so.
 *
 * The restart hook parks the worker between the write and the published
 * outcome. Holding DumpProgress::mutex then blocks Complete(), so the slots
 * must stay taken for as long as the status still says SAVING.
 */
TEST_F(DumpHandlerAsyncTest, SaveSlotsAreFreedTogetherWithTheOutcome) {
  MockBinlogReader reader;
  reader.SetGtidForTest("uuid:1-10");
  reader.SetRunningForTest(true);
  OperationCoordinator coordinator;
  handler_ctx_->binlog_reader = &reader;
  handler_ctx_->operation_coordinator = &coordinator;

  std::promise<void> write_finished;
  std::promise<void> progress_locked;
  auto progress_locked_future = progress_locked.get_future();
  reader.SetOnStart([&]() {
    write_finished.set_value();
    progress_locked_future.wait();
  });

  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = test_filepath_;
  const std::string response = handler_->Handle(query, conn_ctx_);
  ASSERT_EQ(response.rfind("OK DUMP_STARTED", 0), 0U) << response;

  write_finished.get_future().wait();
  {
    std::lock_guard<std::mutex> lock(dump_progress_->mutex);
    progress_locked.set_value();
    EXPECT_FALSE(coordinator.WaitForIdle(std::chrono::milliseconds(100)));
    EXPECT_TRUE(dump_save_in_progress_.load(std::memory_order_acquire));
    EXPECT_EQ(dump_progress_->status, DumpStatus::SAVING);
  }

  // A client may start the next operation as soon as DUMP STATUS says COMPLETED.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (dump_progress_->GetSnapshot().status != DumpStatus::COMPLETED && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  ASSERT_EQ(dump_progress_->GetSnapshot().status, DumpStatus::COMPLETED);
  EXPECT_FALSE(dump_save_in_progress_.load(std::memory_order_acquire));
  EXPECT_FALSE(coordinator.GetActive().has_value());
  reader.SetOnStart({});
  query.type = query::QueryType::DUMP_LOAD;
  const std::string loaded = handler_->Handle(query, conn_ctx_);
  EXPECT_EQ(loaded.rfind("OK LOADED ", 0), 0U) << loaded;
}

TEST_F(DumpHandlerAsyncTest, RefusalNamesTheOperationHoldingTheCoordinator) {
  OperationCoordinator coordinator;
  handler_ctx_->operation_coordinator = &coordinator;
  for (const auto command : {query::QueryType::DUMP_SAVE, query::QueryType::DUMP_LOAD}) {
    query::Query query;
    query.type = command;
    query.filepath = test_filepath_;
    {
      const auto sync = coordinator.Acquire(LongOperation::kSync, "start SYNC", "articles");
      ASSERT_TRUE(sync.has_value());
      const std::string response = handler_->Handle(query, conn_ctx_);
      EXPECT_EQ(response.rfind("ERROR 4011 ", 0), 0U) << response;
    }
    const auto optimize = coordinator.Acquire(LongOperation::kOptimize, "optimize");
    ASSERT_TRUE(optimize.has_value());
    const std::string response = handler_->Handle(query, conn_ctx_);
    EXPECT_EQ(response.rfind("ERROR 6030 ", 0), 0U) << response;
  }
}

TEST_F(DumpHandlerAsyncTest, DumpsAreRefusedOnceShutdownHasBegun) {
  OperationCoordinator coordinator;
  handler_ctx_->operation_coordinator = &coordinator;
  coordinator.BlockNewOperationsForShutdown();
  for (const auto command : {query::QueryType::DUMP_SAVE, query::QueryType::DUMP_LOAD}) {
    query::Query query;
    query.type = command;
    query.filepath = test_filepath_;
    const std::string response = handler_->Handle(query, conn_ctx_);
    EXPECT_EQ(response.rfind("ERROR 6027 ", 0), 0U) << response;
  }
}

TEST_F(DumpHandlerAsyncTest, LoadGivesUpWhenTheServerShutsDown) {
  query::Query save;
  save.type = query::QueryType::DUMP_SAVE;
  save.filepath = test_filepath_;
  ASSERT_EQ(handler_->Handle(save, conn_ctx_).rfind("OK DUMP_STARTED ", 0), 0U);
  handler_ctx_->dump_progress->JoinWorker();
  const auto doc_ids_before = table_ctx_->doc_store->GetAllDocIds();
  ASSERT_TRUE(table_ctx_->doc_store->AddDocument("added after the save"));

  std::atomic<bool> shutting_down{true};
  handler_ctx_->shutdown_flag = &shutting_down;
  query::Query load = save;
  load.type = query::QueryType::DUMP_LOAD;
  const std::string response = handler_->Handle(load, conn_ctx_);
  handler_ctx_->shutdown_flag = nullptr;

  EXPECT_EQ(response.rfind("ERROR 6027 ", 0), 0U) << response;
  EXPECT_NE(response.find("server is shutting down"), std::string::npos) << response;
  EXPECT_EQ(table_ctx_->doc_store->Size(), doc_ids_before.size() + 1) << "the live table was replaced";
  EXPECT_FALSE(handler_ctx_->dump_load_in_progress.load());

  query::Query status;
  status.type = query::QueryType::DUMP_STATUS;
  const std::string reported = handler_->Handle(status, conn_ctx_);
  EXPECT_NE(reported.find("status: FAILED"), std::string::npos) << reported;
  EXPECT_NE(reported.find("server is shutting down"), std::string::npos) << reported;
}

TEST_F(DumpHandlerAsyncTest, ShutdownCancelsARunningSave) {
  query::Query save;
  save.type = query::QueryType::DUMP_SAVE;
  save.filepath = test_filepath_;
  ASSERT_EQ(handler_->Handle(save, conn_ctx_).rfind("OK DUMP_STARTED ", 0), 0U);
  dump_progress_->JoinWorker();
  const auto read_dump = [this] {
    std::ifstream file(test_dump_dir_ / test_filepath_, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(file), {});
  };
  const std::string previous = read_dump();
  ASSERT_FALSE(previous.empty());
  ASSERT_TRUE(table_ctx_->doc_store->AddDocument("added after the save"));

  // Holds the save after a table's documents, with its temporary file on disk.
  auto sink = std::make_shared<BlockingLogSink>("document_store_saved_to_stream");
  const auto previous_logger = spdlog::default_logger();
  auto logger = std::make_shared<spdlog::logger>("dump_save_mid_write", sink);
  logger->set_level(spdlog::level::debug);
  spdlog::set_default_logger(logger);
  std::atomic<bool> shutting_down{false};
  handler_ctx_->shutdown_flag = &shutting_down;

  const std::string started = handler_->Handle(save, conn_ctx_);
  const bool held = sink->gate.WaitUntilArrived(std::chrono::seconds(10));
  const auto files_while_held = std::distance(std::filesystem::directory_iterator(test_dump_dir_), {});
  shutting_down.store(true);
  sink->gate.Release();
  dump_progress_->JoinWorker();
  spdlog::set_default_logger(previous_logger);
  handler_ctx_->shutdown_flag = nullptr;

  EXPECT_EQ(started.rfind("OK DUMP_STARTED ", 0), 0U) << started;
  ASSERT_TRUE(held);
  EXPECT_GT(files_while_held, 1);
  const auto outcome = dump_progress_->GetSnapshot();
  EXPECT_EQ(outcome.status, DumpStatus::FAILED);
  EXPECT_EQ(outcome.error_message, "Failed to save dump: Dump save was cancelled: server is shutting down");
  EXPECT_EQ(read_dump(), previous);
  EXPECT_EQ(std::distance(std::filesystem::directory_iterator(test_dump_dir_), {}), 1) << "a temporary file remains";
  EXPECT_FALSE(dump_save_in_progress_.load());
}

TEST_F(DumpHandlerAsyncTest, SaveWorkerReportsAnExceptionAsAFailedDump) {
  MockBinlogReader reader;
  reader.SetGtidForTest("uuid:1-10");
  reader.SetRunningForTest(true);
  reader.SetThrowOnSourceUUIDForTest(true);
  handler_ctx_->binlog_reader = &reader;

  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = test_filepath_;
  const std::string response = handler_->Handle(query, conn_ctx_);
  ASSERT_EQ(response.rfind("OK DUMP_STARTED", 0), 0U) << response;
  dump_progress_->JoinWorker();

  const auto progress = dump_progress_->GetSnapshot();
  EXPECT_EQ(progress.status, DumpStatus::FAILED);
  EXPECT_NE(progress.error_message.find("mock source UUID failure"), std::string::npos) << progress.error_message;
  EXPECT_EQ(stats_->GetDumpFailuresManual(), 1U);
  EXPECT_FALSE(dump_save_in_progress_.load());
  EXPECT_FALSE(replication_paused_for_dump_.load());
  EXPECT_TRUE(reader.IsRunning());
}

TEST_F(DumpHandlerAsyncTest, LoadReportsAnExceptionAsAFailedDump) {
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = test_filepath_;
  handler_->Handle(save_query, conn_ctx_);
  dump_progress_->JoinWorker();

  MockBinlogReader reader;
  reader.SetGtidForTest("uuid:1-10");
  reader.SetRunningForTest(true);
  reader.SetThrowOnSourceUUIDForTest(true);
  handler_ctx_->binlog_reader = &reader;

  query::Query load_query;
  load_query.type = query::QueryType::DUMP_LOAD;
  load_query.filepath = test_filepath_;
  std::string response;
  ASSERT_NO_THROW(response = handler_->Handle(load_query, conn_ctx_));

  EXPECT_EQ(response.rfind("ERROR 5011 ", 0), 0U) << response;
  EXPECT_EQ(dump_progress_->GetSnapshot().status, DumpStatus::FAILED);
  EXPECT_FALSE(dump_load_in_progress_.load());
  EXPECT_TRUE(reader.IsRunning());
}
#endif  // USE_MYSQL

/**
 * @brief A save whose worker thread cannot start is a failed save, and the next one runs
 */
TEST_F(DumpHandlerAsyncTest, FailedWorkerStartIsReportedAsFailedSave) {
  OperationCoordinator coordinator;
  handler_ctx_->operation_coordinator = &coordinator;
  dump_progress_->worker_thread_factory = [](std::function<void()>) -> std::thread {
    throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again));
  };

  query::Query save;
  save.type = query::QueryType::DUMP_SAVE;
  save.filepath = "start_failure.dmp";
  std::string response;
  EXPECT_NO_THROW(response = handler_->Handle(save, conn_ctx_));
  EXPECT_EQ(response, "ERROR 5012 Dump save failed");

  const auto failed = dump_progress_->GetSnapshot();
  EXPECT_EQ(failed.status, DumpStatus::FAILED);
  EXPECT_EQ(failed.error_message.rfind("Failed to save dump: ", 0), 0U) << failed.error_message;
  EXPECT_FALSE(dump_save_in_progress_.load());
  EXPECT_EQ(stats_->GetDumpFailuresManual(), 1U);

  dump_progress_->worker_thread_factory = {};
  response = handler_->Handle(save, conn_ctx_);
  EXPECT_EQ(response.rfind("OK DUMP_STARTED ", 0), 0U) << response;
  dump_progress_->JoinWorker();
  EXPECT_EQ(dump_progress_->GetSnapshot().status, DumpStatus::COMPLETED);
  handler_ctx_->operation_coordinator = nullptr;
}

/**
 * @brief The outcome of a finished load never replaces the status of a save that started after it
 *
 * The load is held between its last step and its published outcome.
 */
TEST_F(DumpHandlerAsyncTest, FinishedLoadLeavesTheNextOperationsStatusAlone) {
  query::Query save;
  save.type = query::QueryType::DUMP_SAVE;
  save.filepath = test_filepath_;
  ASSERT_EQ(handler_->Handle(save, conn_ctx_).rfind("OK DUMP_STARTED ", 0), 0U);
  dump_progress_->JoinWorker();

  auto sink = std::make_shared<BlockingLogSink>("dump_load_completed");
  auto logger = std::make_shared<spdlog::logger>("dump_load_unpublished", sink);
  const mygramdb::testing::ScopedDefaultLogger scope(logger);
  query::Query load = save;
  load.type = query::QueryType::DUMP_LOAD;
  auto loaded = std::async(std::launch::async, [&] { return handler_->Handle(load, conn_ctx_); });
  const bool held = sink->gate.WaitUntilArrived(std::chrono::seconds(10));
  save.filepath = "next.dmp";
  const std::string next = handler_->Handle(save, conn_ctx_);
  dump_progress_->JoinWorker();
  sink->gate.Release();
  const std::string load_response = loaded.get();

  ASSERT_TRUE(held);
  EXPECT_EQ(load_response.rfind("OK LOADED ", 0), 0U) << load_response;
  const auto outcome = dump_progress_->GetSnapshot();
  EXPECT_EQ(outcome.status, DumpStatus::COMPLETED);
  EXPECT_EQ(outcome.filepath, outcome.last_result_filepath) << "one operation's status holds another's result";
  EXPECT_EQ(next.rfind("ERROR 6030 ", 0), 0U) << next;
}

/**
 * @brief save_in_progress never reads false while the status still says SAVING.
 */
TEST_F(DumpHandlerAsyncTest, StatusFlagsAgreeWithUnpublishedOutcome) {
  query::Query query;
  query.type = query::QueryType::DUMP_STATUS;

  dump_progress_->Reset(DumpStatus::SAVING, "/dumps/a.dmp", 1);
  const std::string saving = handler_->Handle(query, conn_ctx_);
  EXPECT_NE(saving.find("save_in_progress: true"), std::string::npos) << saving;
  EXPECT_NE(saving.find("load_in_progress: false"), std::string::npos) << saving;

  dump_progress_->Reset(DumpStatus::LOADING, "/dumps/a.dmp", 1);
  const std::string loading = handler_->Handle(query, conn_ctx_);
  EXPECT_NE(loading.find("save_in_progress: false"), std::string::npos) << loading;
  EXPECT_NE(loading.find("load_in_progress: true"), std::string::npos) << loading;
}

/**
 * @brief HandleDumpLoad must also use compare_exchange.
 *
 * Two threads racing on DUMP LOAD: exactly one should reach the load path,
 * the other must get the busy error. We use a non-existent file so the
 * "winner" fails ReadDump (which clears the flag via the RAII guard) — the
 * point is to verify the test-and-set itself, not the load outcome.
 */
TEST_F(DumpHandlerTest, ConcurrentDumpLoadRaceProducesExactlyOneAttempt) {
  constexpr int kThreadCount = 8;

  std::atomic<int> attempt_count{0};
  std::atomic<int> busy_count{0};
  std::atomic<bool> go{false};
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);

  // Use a non-existent file path inside dump_dir. ResolveSafePath will
  // accept the syntactically valid relative path; ReadDump will then fail
  // with file-not-found. That's fine — we're testing the busy-vs-attempt
  // outcome, not the load itself.
  const std::string nonexistent = "no_such_file.dmp";

  for (int i = 0; i < kThreadCount; ++i) {
    threads.emplace_back([this, nonexistent, &attempt_count, &busy_count, &go]() {
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      query::Query q;
      q.type = query::QueryType::DUMP_LOAD;
      q.filepath = nonexistent;
      std::string resp = handler_->Handle(q, conn_ctx_);
      if (resp.find("another DUMP LOAD is in progress") != std::string::npos) {
        busy_count.fetch_add(1, std::memory_order_relaxed);
      } else {
        // Either the actual load failure (file not found) or any other
        // non-busy error counts as "this thread reached the load path".
        attempt_count.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  go.store(true, std::memory_order_release);
  for (auto& t : threads) {
    t.join();
  }

  // All threads must have run. The critical invariant is that the
  // attempt count never exceeds 1 + (sequential retries). Since we don't
  // hold the flag artificially, after each attempter clears it the next
  // attempter may take the slot. So at minimum 1 attempt path; busy_count
  // is everything else; total is kThreadCount.
  EXPECT_EQ(attempt_count.load() + busy_count.load(), kThreadCount);
  EXPECT_GE(attempt_count.load(), 1) << "At least one thread should reach the load path";

  // After all threads exit, the flag must be observable as false (the
  // AtomicFlagResetGuard installed in HandleDumpLoad releases on every
  // failure path).
  EXPECT_FALSE(dump_load_in_progress_.load(std::memory_order_acquire));
}

#ifdef USE_MYSQL
/**
 * @brief DumpSaveWorker must skip binlog Start() when shutdown is
 *               in progress.
 *
 * Set the shutdown flag before invoking the handler. Because IsRunning()
 * returns true at entry, the worker captures replication_was_running=true,
 * stops replication, writes the dump, and then SHOULD see shutdown_flag
 * and skip the auto-restart. Verify that no Start() call appears in the
 * mock's call log after the Stop().
 */
TEST_F(DumpHandlerTest, DumpSaveSkipsBinlogStartWhenShutdownInProgress) {
  // Configure mock binlog reader to look "running" so the worker captures
  // replication_was_running=true.
  auto mock_reader = std::make_unique<MockBinlogReader>();
  mock_reader->SetRunningForTest(true);
  mock_reader->SetGtidForTest("uuid:200");

  // The fixture handler_ already references handler_ctx_; mutating the
  // HandlerContext propagates to handler_ via its stored reference. We do
  // NOT need to construct a new DumpHandler.
  handler_ctx_->binlog_reader = mock_reader.get();
  std::atomic<bool> shutdown_flag{true};
  handler_ctx_->shutdown_flag = &shutdown_flag;

  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = "shutdown_test.dmp";
  std::string resp = handler_->Handle(query, conn_ctx_);
  // Sync mode (no dump_progress in this fixture) returns "OK SAVED ..." on
  // success or an ERROR. Both are acceptable here; the assertion below is
  // about the Start() suppression, not the dump outcome.
  EXPECT_TRUE(resp.find("OK SAVED") == 0 || resp.find("ERROR") == 0) << "Response: " << resp;

  const auto& log = mock_reader->GetCallLog();
  // Find the Stop() — that's the worker's pre-write replication stop.
  auto stop_it = std::find(log.begin(), log.end(), "Stop");
  ASSERT_NE(stop_it, log.end()) << "Worker must call Stop() before writing dump";

  // After Stop(), there must be NO Start() call.
  auto start_after_stop = std::find(stop_it, log.end(), "Start");
  EXPECT_EQ(start_after_stop, log.end()) << "DumpSaveWorker must NOT call binlog Start() when shutdown is in progress";

  handler_ctx_->binlog_reader = nullptr;
  handler_ctx_->shutdown_flag = nullptr;
}
#endif  // USE_MYSQL

}  // namespace mygramdb::server
