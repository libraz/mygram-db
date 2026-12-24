/**
 * @file apply_under_search_load_test.cpp
 * @brief Rows keep being applied while searches of the same table never pause
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "mysql/binlog_event_processor.h"
#include "mysql/binlog_reader.h"
#include "server/tcp_server.h"

namespace mygramdb::server {
namespace {

constexpr int kDocuments = 5000;
constexpr int kWorkers = 4;
constexpr int kConnections = 8;
constexpr int kPipelined = 8;
constexpr int kRows = 20;
// A row waits for one search at most; the margin is for a loaded host and for sanitizer builds.
constexpr std::chrono::seconds kLagBound{60};

/// Sends searches without a pause: the next batch is on its way before the last one is answered.
class SearchLoad {
 public:
  explicit SearchLoad(uint16_t port) : fd_(socket(AF_INET, SOCK_STREAM, 0)) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
    const timeval limit{kLagBound.count(), 0};
    setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit));
    setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit));
    connected_ = connect(fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0;
  }
  ~SearchLoad() { close(fd_); }
  SearchLoad(const SearchLoad&) = delete;
  SearchLoad& operator=(const SearchLoad&) = delete;

  bool Connected() const { return connected_; }

  void Run(const std::atomic<bool>& stop, std::atomic<int64_t>& replies) {
    int outstanding = 0;
    char buffer[16384];
    while (!stop) {
      std::string batch;
      for (; outstanding < 2 * kPipelined; ++outstanding) {
        batch += "SEARCH articles er LIMIT 10\r\n";
      }
      if (send(fd_, batch.data(), batch.size(), 0) != static_cast<ssize_t>(batch.size())) {
        ADD_FAILURE() << "send failed";
        return;
      }
      while (outstanding > kPipelined && !stop) {
        const ssize_t received = recv(fd_, buffer, sizeof(buffer), 0);
        if (received <= 0) {
          ADD_FAILURE() << "no reply";
          return;
        }
        const auto answered = static_cast<int>(std::count(buffer, buffer + received, '\n'));
        outstanding -= answered;
        replies += answered;
      }
    }
  }

 private:
  int fd_;
  bool connected_ = false;
};

class ApplyUnderSearchLoadTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dump_dir_ = std::filesystem::temp_directory_path() / ("apply_under_search_load_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(dump_dir_);
  }
  void TearDown() override {
    std::error_code error;
    std::filesystem::remove_all(dump_dir_, error);
  }

  std::filesystem::path dump_dir_;
};

TEST_F(ApplyUnderSearchLoadTest, RowsAreAppliedWhileSearchesNeverPause) {
  TableContext table;
  table.name = "articles";
  table.config.name = "articles";
  table.config.primary_key = "id";
  table.config.text_source.column = "content";
  table.config.ngram_size = 2;
  table.index = std::make_unique<index::Index>(2, 1);
  table.doc_store = std::make_unique<storage::DocumentStore>();
  for (int i = 1; i <= kDocuments; ++i) {
    const std::string text = "water meter number " + std::to_string(i);
    const auto doc_id = table.doc_store->AddDocument(std::to_string(i), {}, text);
    ASSERT_TRUE(doc_id.has_value());
    table.index->AddDocument(*doc_id, text);
  }

  config::Config config;
  config.tables = {table.config};
  config.cache.enabled = false;
  // Every candidate is verified, so one search takes far longer than the time between two of them
  // and the workers never leave the table at the same moment.
  config.memory.verify_text = "all";
  ServerConfig server_config;
  server_config.host = "127.0.0.1";
  server_config.port = 0;
  server_config.worker_threads = kWorkers;
  server_config.allow_cidrs = {"127.0.0.1/32"};
  TcpServer server(server_config, {{"articles", &table}}, dump_dir_.string(), &config);
  ASSERT_TRUE(server.Start().has_value());

  std::atomic<bool> stop{false};
  std::atomic<int64_t> replies{0};
  std::vector<std::unique_ptr<SearchLoad>> loads;
  for (int i = 0; i < kConnections; ++i) {
    loads.push_back(std::make_unique<SearchLoad>(server.GetPort()));
    ASSERT_TRUE(loads.back()->Connected());
  }
  std::vector<std::thread> clients;
  for (const auto& load : loads) {
    clients.emplace_back([&, client = load.get()] { client->Run(stop, replies); });
  }
  const auto give_up = std::chrono::steady_clock::now() + kLagBound;
  while (replies < kConnections && std::chrono::steady_clock::now() < give_up) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_GE(replies, kConnections);

  const int64_t replies_before = replies;
  auto applied = std::async(std::launch::async, [&] {
    const config::MysqlConfig mysql_config;
    int rows = 0;
    for (int i = 1; i <= kRows; ++i) {
      const auto event = mysql::BinlogEvent::CreateUpdate("articles", std::to_string(i), "changed row", "");
      const std::unique_lock lock(*table.generation_mutex);
      rows += static_cast<int>(mysql::BinlogEventProcessor::ProcessEvent(
          event, *table.index, *table.doc_store, table.config, mysql_config, nullptr, nullptr, &table.bm25_stats));
    }
    return rows;
  });
  const bool in_time = applied.wait_for(kLagBound) == std::future_status::ready;
  const int64_t replies_during = replies - replies_before;
  stop = true;
  for (auto& client : clients) {
    client.join();
  }

  EXPECT_TRUE(in_time) << "rows were held off while " << replies_during << " searches were answered";
  EXPECT_EQ(applied.get(), kRows);
  EXPECT_GT(replies, replies_before);
  EXPECT_TRUE(server.Stop().has_value());
}

}  // namespace
}  // namespace mygramdb::server
