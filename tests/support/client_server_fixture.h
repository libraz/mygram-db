/**
 * @file client_server_fixture.h
 * @brief A running server with its client, and a scripted server that records what a client sends
 */

#pragma once

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "client/mygramclient.h"
#include "config/config.h"
#include "index/index.h"
#include "server/tcp_server.h"
#include "storage/document_store.h"
#include "support/socket_wait.h"
#include "utils/string_utils.h"

namespace mygramdb::testing {

using client::ClientConfig;
using client::MygramClient;

/**
 * @brief Loopback server that answers each command line with the next scripted reply
 *
 * Records every command it received, CRLF stripped. Commands() ends the server
 * and returns what arrived until then; neither it nor the destructor waits for a
 * client that never connects or stops sending.
 */
class WireRecorder {
 public:
  explicit WireRecorder(std::vector<std::string> replies) : replies_(std::move(replies)) {
    listener_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listener_ < 0) {
      return;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    socklen_t length = sizeof(address);
    if (::bind(listener_, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0 ||
        ::listen(listener_, 1) != 0 || ::getsockname(listener_, reinterpret_cast<sockaddr*>(&address), &length) != 0) {
      return;
    }
    port_ = ntohs(address.sin_port);
    thread_ = std::thread([this] { Serve(); });
  }

  ~WireRecorder() {
    End();
    if (listener_ >= 0) {
      ::close(listener_);
    }
  }

  WireRecorder(const WireRecorder&) = delete;
  WireRecorder& operator=(const WireRecorder&) = delete;
  WireRecorder(WireRecorder&&) = delete;
  WireRecorder& operator=(WireRecorder&&) = delete;

  [[nodiscard]] uint16_t port() const { return port_; }

  std::vector<std::string> Commands() {
    End();
    return commands_;
  }

 private:
  void End() {
    wait_.Stop();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  void Serve() {
    if (!wait_.Readable(listener_)) {
      return;
    }
    const int connection = ::accept(listener_, nullptr, nullptr);
    if (connection < 0) {
      return;
    }
    std::string pending;
    for (const auto& reply : replies_) {
      std::array<char, 256> buffer{};
      while (pending.find("\r\n") == std::string::npos) {
        const ssize_t received = wait_.Readable(connection) ? ::recv(connection, buffer.data(), buffer.size(), 0) : 0;
        if (received <= 0) {
          ::close(connection);
          return;
        }
        pending.append(buffer.data(), static_cast<size_t>(received));
      }
      const size_t end = pending.find("\r\n");
      commands_.push_back(pending.substr(0, end));
      pending.erase(0, end + 2);
      if (::send(connection, reply.data(), reply.size(), 0) != static_cast<ssize_t>(reply.size())) {
        break;
      }
    }
    ::close(connection);
  }

  std::vector<std::string> replies_;
  std::vector<std::string> commands_;
  int listener_ = -1;
  uint16_t port_ = 0;
  SocketWait wait_;
  std::thread thread_;
};

inline constexpr std::string_view kEmptyResults = "OK RESULTS 0\r\n\r\n";
inline constexpr std::string_view kCountSeven = "OK COUNT 7\r\n";

inline ClientConfig RecorderConfig(const WireRecorder& recorder) {
  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = recorder.port();
  config.timeout_ms = 2000;
  return config;
}

/**
 * @brief Test fixture for MygramClient tests
 */
class MygramClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create server components
    auto index = std::make_unique<index::Index>(1);
    auto doc_store = std::make_unique<storage::DocumentStore>();

    // Create table context
    table_context_.name = "test";
    table_context_.config.name = table_context_.name;
    table_context_.config.database = "testdb";
    table_context_.config.ngram_size = 1;
    table_context_.index = std::move(index);
    table_context_.doc_store = std::move(doc_store);

    // Keep raw pointers for test access
    index_ = table_context_.index.get();
    doc_store_ = table_context_.doc_store.get();

    table_contexts_["testdb.test"] = &table_context_;

    // Prepare config used by CONFIG SHOW responses
    full_config_.tables.clear();
    full_config_.tables.push_back(table_context_.config);
    full_config_.dump.interval_sec = 0;  // Disable snapshot scheduler in tests
    // This fixture has no binlog reader; keep its replication configuration
    // valid for runtime SET validation and make replication status accurately
    // report the unconfigured state exercised by these tests.
    full_config_.replication.enable = false;

    // Start server on random port
    server::ServerConfig server_config;
    server_config.port = 0;  // Let OS assign port
    server_config.host = "127.0.0.1";
    server_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost connections

    full_config_.api.tcp.bind = server_config.host;
    full_config_.api.tcp.port = server_config.port;

    server_ = std::make_unique<server::TcpServer>(server_config, table_contexts_, "./dumps", &full_config_);
    ASSERT_TRUE(server_->Start());

    // Wait for server to be ready
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // Create client
    ClientConfig client_config;
    client_config.host = "127.0.0.1";
    client_config.port = server_->GetPort();
    client_config.timeout_ms = 5000;

    client_ = std::make_unique<MygramClient>(client_config);
  }

  void TearDown() override {
    client_.reset();
    if (server_ && server_->IsRunning()) {
      EXPECT_TRUE(server_->Stop());
    }
    server_.reset();
  }

  // Helper: Add test documents
  void AddTestDocuments() {
    using storage::DocumentStore;
    using storage::FilterMap;
    using storage::FilterValue;

    // Create filter maps
    FilterMap filters_active;
    filters_active["status"] = FilterValue("active");

    FilterMap filters_inactive;
    filters_inactive["status"] = FilterValue("inactive");

    // Add documents with filters
    // Note: Normalize text before adding to index (server does this on search)
    EXPECT_TRUE(doc_store_->AddDocument("1", filters_active));
    std::string text1 = mygram::utils::NormalizeText("Hello world example", true, "keep", true);
    index_->AddDocument(1, text1);

    EXPECT_TRUE(doc_store_->AddDocument("2", filters_active));
    std::string text2 = mygram::utils::NormalizeText("Hello programming", true, "keep", true);
    index_->AddDocument(2, text2);

    EXPECT_TRUE(doc_store_->AddDocument("3", filters_inactive));
    std::string text3 = mygram::utils::NormalizeText("World news today", true, "keep", true);
    index_->AddDocument(3, text3);
  }

  void AddGroupedBooleanTestDocuments() {
    AddTestDocuments();
    EXPECT_TRUE(doc_store_->AddDocument("4", {}));
    index_->AddDocument(4, mygram::utils::NormalizeText("alpha xqz", true, "keep", true));
    EXPECT_TRUE(doc_store_->AddDocument("5", {}));
    index_->AddDocument(5, mygram::utils::NormalizeText("alpha jkv", true, "keep", true));
    EXPECT_TRUE(doc_store_->AddDocument("6", {}));
    index_->AddDocument(6, mygram::utils::NormalizeText("alpha other", true, "keep", true));
  }

  index::Index* index_;                // Raw pointer to table_context_.index
  storage::DocumentStore* doc_store_;  // Raw pointer to table_context_.doc_store
  server::TableContext table_context_;
  std::unordered_map<std::string, server::TableContext*> table_contexts_;
  std::unique_ptr<server::TcpServer> server_;
  std::unique_ptr<MygramClient> client_;
  config::Config full_config_;
};

/**
 * @brief Test fixture for C API tests
 */
class MygramClientCApiTest : public ::testing::Test {
 protected:
  void SetUp() override {}
  void TearDown() override {}
};

}  // namespace mygramdb::testing
