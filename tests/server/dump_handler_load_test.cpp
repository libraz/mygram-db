/**
 * @file dump_handler_load_test.cpp
 * @brief DUMP LOAD: replacing the tables, its loading flag, and requests during a load
 */

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "cache/cache_manager.h"
#include "cache/cache_types.h"
#include "dump_handler_test_fixture.h"
#include "server/handlers/search_handler.h"
#include "server/statistics_service.h"
#include "storage/dump_format_v2.h"
#include "support/cache_insert.h"

namespace mygramdb::server {

namespace {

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

}  // namespace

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

  std::shared_lock<mygram::utils::WriterTurnMutex> in_flight_request(*table_ctx_->generation_mutex);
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
  std::unique_lock<mygram::utils::WriterTurnMutex> released(*table_ctx_->generation_mutex, std::try_to_lock);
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

  std::shared_lock<mygram::utils::WriterTurnMutex> in_flight_request(*table_ctx_->generation_mutex);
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

}  // namespace mygramdb::server
