/**
 * @file response_formatter_fixture.h
 * @brief Table context and binlog reader shared by the response formatter tests
 */

#pragma once

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>

#include "index/index.h"
#include "mysql/binlog_reader_interface.h"
#include "server/response_formatter.h"
#include "server/tcp_server.h"
#include "storage/document_store.h"

namespace mygramdb::server {

#ifdef USE_MYSQL
class MockResponseBinlogReader final : public mysql::IBinlogReader {
 public:
  mygram::utils::Expected<void, mygram::utils::Error> Start() override {
    running = true;
    return {};
  }
  void Stop() override { running = false; }
  bool IsRunning() const override { return running; }
  std::string GetCurrentGTID() const override { return current_gtid; }
  void SetCurrentGTID(const std::string& gtid) override { current_gtid = gtid; }
  std::string GetLastError() const override { return last_error; }
  uint64_t GetProcessedEvents() const override { return processed_events; }
  size_t GetQueueSize() const override { return queue_size; }
  uint64_t GetCRCErrors() const override { return crc_errors; }
  bool HasSchemaIncompatibleError() const override { return schema_incompatible; }
  mygram::utils::ErrorCode GetLastErrorCode() const override { return last_error_code; }
  int64_t GetLastAppliedUnixTime() const override { return last_applied_unixtime; }
  int64_t GetSecondsSinceLastApplied() const override { return seconds_since_last_applied; }

  bool running = false;
  std::string current_gtid = "uuid:1-10";
  std::string last_error;
  uint64_t processed_events = 42;
  size_t queue_size = 9;
  uint64_t crc_errors = 0;
  bool schema_incompatible = false;
  mygram::utils::ErrorCode last_error_code = mygram::utils::ErrorCode::kSuccess;
  int64_t last_applied_unixtime = 0;
  int64_t seconds_since_last_applied = -1;
};
#endif

class ResponseFormatterTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create table context
    auto index = std::make_unique<index::Index>(1);
    auto doc_store = std::make_unique<storage::DocumentStore>();

    table_context_.name = "test";
    table_context_.config.ngram_size = 1;
    table_context_.index = std::move(index);
    table_context_.doc_store = std::move(doc_store);

    table_contexts_["test"] = &table_context_;
  }

  TableContext table_context_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
};

}  // namespace mygramdb::server
