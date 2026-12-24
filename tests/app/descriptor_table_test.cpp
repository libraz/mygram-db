/**
 * @file descriptor_table_test.cpp
 * @brief A start grows the descriptor table before it creates the first component
 */

#include <gtest/gtest.h>

#ifdef __linux__

#include <spdlog/sinks/callback_sink.h>
#include <sys/wait.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "app/application.h"
#include "app/application_lifecycle.h"
#include "server/fd_limit.h"
#include "server/socket_utils.h"
#include "server/tcp_server.h"
#include "support/log_capture.h"
#include "support/root_skip.h"

namespace mygramdb::app {
namespace {

// Only the sum with the reserve for other descriptors needs a table of more than 4096 slots.
constexpr int kTcpConnections = 3000;
constexpr int kHttpConnections = 968;
constexpr long kExpectedSlots = 8192;

/// Slots of the table after `action` in a child, which starts with a small table; -1 when it did not start small.
long SlotsAfter(const std::function<void()>& action) {
  int report[2];
  if (::pipe(report) != 0) {
    return -1;
  }
  const pid_t child = ::fork();
  if (child == 0) {
    long slots = -1;
    if (mygramdb::testing::FdTableSize() < kExpectedSlots / 2) {
      action();
      slots = mygramdb::testing::FdTableSize();
    }
    const bool written = ::write(report[1], &slots, sizeof(slots)) == sizeof(slots);
    ::_exit(written ? 0 : 1);
  }
  ::close(report[1]);
  long slots = -1;
  if (::read(report[0], &slots, sizeof(slots)) != sizeof(slots)) {
    slots = -1;
  }
  ::close(report[0]);
  ::waitpid(child, nullptr, 0);
  return slots;
}

class DescriptorTableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!limit_.Set(kExpectedSlots)) {
      GTEST_SKIP() << "the hard limit on open files is below " << kExpectedSlots;
    }
  }

  mygramdb::testing::ScopedFdLimit limit_;
};

TEST_F(DescriptorTableTest, ListenersAndAStartReserveTheSameNumberOfSlots) {
  constexpr int kConnections = kTcpConnections + kHttpConnections;
  EXPECT_EQ(SlotsAfter([] { server::socket_utils::GrowDescriptorTable(kConnections); }), kExpectedSlots);
  EXPECT_EQ(SlotsAfter([] { server::socket_utils::ReserveDescriptors(kConnections, "test"); }), kExpectedSlots);
}

TEST_F(DescriptorTableTest, AStartGrowsTheTableForBothListenersBeforeItsFirstComponent) {
  MYGRAMDB_SKIP_AS_ROOT();
  const auto dir = std::filesystem::temp_directory_path() / ("mygramdb_fd_table_" + std::to_string(::getpid()));
  std::filesystem::create_directories(dir);
  const std::string config = (dir / "config.yaml").string();
  // The missing synonym file ends the start while the tables are created, before any listener exists.
  std::ofstream(config) << "mysql: {user: test, database: test}\n"
                           "tables:\n  - name: posts\n    text_source: {column: body}\n"
                           "    synonyms: {enable: true, file: \""
                        << (dir / "missing.tsv").string()
                        << "\"}\n"
                           "replication: {enable: false, auto_initial_snapshot: false}\n"
                           "network: {allow_cidrs: [127.0.0.1/32]}\n"
                           "api:\n  tcp: {max_connections: "
                        << kTcpConnections << "}\n  http: {enable: true, max_connections: " << kHttpConnections
                        << "}\ndump: {dir: \"" << (dir / "dumps").string() << "\"}\n";

  const long slots = SlotsAfter([&config] {
    std::string arguments[] = {"mygramdb", "-c", config};
    char* argv[] = {arguments[0].data(), arguments[1].data(), arguments[2].data()};
    if (RunApplicationInScope(Application::Create(3, argv)) != 78) {
      ::_exit(1);
    }
  });
  std::error_code ignored;
  std::filesystem::remove_all(dir, ignored);

  EXPECT_EQ(slots, kExpectedSlots);
}

TEST_F(DescriptorTableTest, AServerOnItsOwnGrowsTheTableBeforeItsWorkerPool) {
  const long slots = SlotsAfter([] {
    // This line is written right before the pool creates its threads.
    long slots_before_pool = -1;
    const auto sink = std::make_shared<spdlog::sinks::callback_sink_st>([&](const spdlog::details::log_msg& message) {
      const std::string_view text(message.payload.data(), message.payload.size());
      if (text.find("thread_pool_queue_config") != std::string_view::npos) {
        slots_before_pool = mygramdb::testing::FdTableSize();
      }
    });
    const mygramdb::testing::ScopedDefaultLogger logger(std::make_shared<spdlog::logger>("fd_table", sink));
    server::ServerConfig config;
    config.host = "127.0.0.1";
    config.port = 0;
    config.max_connections = kTcpConnections + kHttpConnections;
    config.worker_threads = 1;
    config.allow_cidrs = {"127.0.0.1/32"};
    server::TcpServer server(config, {});
    if (!server.Start() || slots_before_pool != kExpectedSlots) {
      ::_exit(1);
    }
    (void)server.Stop();
  });

  EXPECT_EQ(slots, kExpectedSlots) << "the table was not grown before the worker pool started";
}

}  // namespace
}  // namespace mygramdb::app

#endif  // __linux__
