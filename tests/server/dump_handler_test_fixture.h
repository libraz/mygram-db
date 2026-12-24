/**
 * @file dump_handler_test_fixture.h
 * @brief Fixture of the DUMP command tests: one table with three documents and a dump directory of its own
 */

#pragma once

#include <gtest/gtest.h>
#include <spdlog/details/null_mutex.h>
#include <spdlog/sinks/base_sink.h>
#include <spdlog/spdlog.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/handlers/dump_handler.h"
#include "server/replication_pause_counter.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"
#include "support/deterministic_gate.h"
#include "support/handler_context.h"

namespace mygramdb::server {

class DumpHandlerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    spdlog::set_level(spdlog::level::debug);

    // Create test table context
    table_ctx_ = std::make_unique<TableContext>();
    table_ctx_->name = "test_table";
    table_ctx_->config.ngram_size = 2;
    table_ctx_->index = std::make_unique<index::Index>(2);
    table_ctx_->doc_store = std::make_unique<storage::DocumentStore>();

    // Setup table contexts map
    table_contexts_["test_table"] = table_ctx_.get();

    // Create handler context
    config_ = std::make_unique<config::Config>();
    // Add table config to vector
    config::TableConfig table_config;
    table_config.name = "test_table";
    table_config.ngram_size = 2;
    config_->tables.push_back(table_config);

    stats_ = std::make_unique<ServerStats>();

    // Create test dump directory (avoid /tmp which is a symlink on macOS)
    test_dump_dir_ = std::filesystem::temp_directory_path() / ("dump_handler_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(test_dump_dir_);

    table_catalog_ = std::make_unique<TableCatalog>(table_contexts_);

    handler_ctx_ = std::make_unique<HandlerContext>(mygramdb::testing::MakeHandlerContext(
        *stats_, config_.get(), test_dump_dir_.string(), dump_load_in_progress_, dump_save_in_progress_,
        optimization_in_progress_, replication_paused_for_dump_));
    handler_ctx_->table_catalog = table_catalog_.get();
    handler_ctx_->replication_pause_counter = &replication_pause_counter_;

    // Create handler
    handler_ = std::make_unique<DumpHandler>(*handler_ctx_);

    // Setup test data
    AddTestData();

    // Create unique test file path for parallel test execution
    // Use relative path (not absolute) since DumpHandler enforces dump_dir containment
    std::stringstream ss;
    ss << "test_snapshot_" << getpid() << "_" << std::hash<std::thread::id>{}(std::this_thread::get_id()) << "_"
       << std::chrono::steady_clock::now().time_since_epoch().count() << ".dmp";
    test_filepath_ = ss.str();
  }

  void TearDown() override {
    // Clean up test dump directory (will remove test_filepath_ too since it's inside)
    if (std::filesystem::exists(test_dump_dir_)) {
      std::filesystem::remove_all(test_dump_dir_);
    }
  }

  virtual void AddTestData() {
    // Add documents to index and doc_store
    auto doc_id1 = table_ctx_->doc_store->AddDocument("1", {{"content", "hello world"}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id1), "hello world");

    auto doc_id2 = table_ctx_->doc_store->AddDocument("2", {{"content", "test document"}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id2), "test document");

    auto doc_id3 = table_ctx_->doc_store->AddDocument("3", {{"content", "another test"}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id3), "another test");
  }

  std::unique_ptr<TableContext> table_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<TableCatalog> table_catalog_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<ServerStats> stats_;
  std::atomic<bool> dump_load_in_progress_{false};
  std::atomic<bool> dump_save_in_progress_{false};
  std::atomic<bool> optimization_in_progress_{false};
  std::atomic<bool> replication_paused_for_dump_{false};
  replication_pause::Counter replication_pause_counter_;
  std::unique_ptr<HandlerContext> handler_ctx_;
  std::unique_ptr<DumpHandler> handler_;
  std::string test_filepath_;
  std::filesystem::path test_dump_dir_;
  ConnectionContext conn_ctx_;
};

/** Holds the first thread that logs a message containing the marker. */
class BlockingLogSink : public spdlog::sinks::base_sink<spdlog::details::null_mutex> {
 public:
  explicit BlockingLogSink(std::string marker) : marker_(std::move(marker)) {}
  mygramdb::testing::DeterministicGate gate;

 protected:
  void sink_it_(const spdlog::details::log_msg& msg) override {
    const std::string_view text(msg.payload.data(), msg.payload.size());
    if (text.find(marker_) != std::string_view::npos && !blocked_.exchange(true)) {
      gate.ArriveAndWait();
    }
  }
  void flush_() override {}

 private:
  std::string marker_;
  std::atomic<bool> blocked_{false};
};

}  // namespace mygramdb::server
