/**
 * @file connection_acceptor_unix_test.cpp
 * @brief Tests for Unix domain socket support in ConnectionAcceptor
 */

#include <gtest/gtest.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "fd_limit.h"
#include "server/connection_acceptor.h"
#include "server/server_types.h"
#include "support/log_capture.h"

namespace mygramdb::server {

class ConnectionAcceptorUnixTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Generate unique socket path for each test
    socket_path_ = "/tmp/mygramdb_test_" + std::to_string(getpid()) + "_" +
                   std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".sock";
    // Ensure clean state
    unlink(socket_path_.c_str());
  }

  void TearDown() override { unlink(socket_path_.c_str()); }

  int ConnectToUnixSocket(const std::string& path) {
    int sock = socket(AF_UNIX, SOCK_STREAM, 0);
    if (sock < 0) {
      return -1;
    }

    struct sockaddr_un addr {};
    addr.sun_family = AF_UNIX;
    std::strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);

    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    if (connect(sock, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
      close(sock);
      return -1;
    }

    return sock;
  }

  std::string socket_path_;
};

TEST_F(ConnectionAcceptorUnixTest, StartAndStopUnixSocket) {
  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);

  std::atomic<int> connections{0};
  acceptor.SetReactorHandler([&connections](int fd) {
    connections++;
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  ASSERT_TRUE(acceptor.StartAccepting().has_value());
  EXPECT_TRUE(acceptor.IsRunning());
  EXPECT_TRUE(acceptor.IsUnixSocket());
  EXPECT_EQ(acceptor.GetPort(), 0);

  // Socket file should exist
  EXPECT_TRUE(std::filesystem::exists(socket_path_));

  acceptor.Stop();
  EXPECT_FALSE(acceptor.IsRunning());

  // Socket file should be removed after stop
  EXPECT_FALSE(std::filesystem::exists(socket_path_));
}

TEST_F(ConnectionAcceptorUnixTest, AcceptsUnixConnection) {
  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);

  std::atomic<int> connections{0};
  acceptor.SetReactorHandler([&connections](int fd) {
    connections++;
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  // Connect via UDS
  int client_fd = ConnectToUnixSocket(socket_path_);
  ASSERT_GE(client_fd, 0) << "Failed to connect: " << strerror(errno);
  close(client_fd);

  // Wait for handler to run
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  EXPECT_GE(connections.load(), 1);

  acceptor.Stop();
}

TEST_F(ConnectionAcceptorUnixTest, StaleSocketCleanup) {
  // Create a stale socket file (not listening)
  int stale_fd = socket(AF_UNIX, SOCK_STREAM, 0);
  ASSERT_GE(stale_fd, 0);

  struct sockaddr_un addr {};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, socket_path_.c_str(), sizeof(addr.sun_path) - 1);

  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
  ASSERT_EQ(bind(stale_fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)), 0);
  close(stale_fd);  // Close without listen — creates stale file

  EXPECT_TRUE(std::filesystem::exists(socket_path_));

  // New acceptor should clean up the stale file and start successfully
  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  acceptor.Stop();
}

TEST_F(ConnectionAcceptorUnixTest, NonSocketFileAtPathIsLeftIntact) {
  const std::string contents = "operator data";
  {
    FILE* file = std::fopen(socket_path_.c_str(), "w");
    ASSERT_NE(file, nullptr) << strerror(errno);
    ASSERT_EQ(std::fwrite(contents.data(), 1, contents.size(), file), contents.size());
    std::fclose(file);
  }

  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_FALSE(result.has_value()) << "startup must refuse a non-socket entry at the socket path";
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kNetworkUnixSocketStale);

  struct stat st {};
  ASSERT_EQ(lstat(socket_path_.c_str(), &st), 0) << "the regular file must not be unlinked";
  EXPECT_TRUE(S_ISREG(st.st_mode));
  EXPECT_EQ(static_cast<size_t>(st.st_size), contents.size());
}

TEST_F(ConnectionAcceptorUnixTest, LiveSocketAtPathIsLeftIntact) {
  int live_fd = socket(AF_UNIX, SOCK_STREAM, 0);
  ASSERT_GE(live_fd, 0);

  struct sockaddr_un addr {};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, socket_path_.c_str(), sizeof(addr.sun_path) - 1);

  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
  ASSERT_EQ(bind(live_fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(live_fd, 1), 0);

  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  EXPECT_FALSE(result.has_value()) << "startup must not take over a socket another server is listening on";
  if (!result) {
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kNetworkUnixSocketStale);
  }

  struct stat st {};
  EXPECT_EQ(lstat(socket_path_.c_str(), &st), 0) << "the live socket must not be unlinked";
  EXPECT_TRUE(S_ISSOCK(st.st_mode));
  close(live_fd);
}

TEST_F(ConnectionAcceptorUnixTest, PathTooLongError) {
  ServerConfig config;
  // Create a path that exceeds sockaddr_un::sun_path limit (typically 104 or 108 bytes)
  config.unix_socket_path = "/tmp/" + std::string(200, 'x') + ".sock";
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kNetworkUnixSocketPathTooLong);
}

TEST_F(ConnectionAcceptorUnixTest, SocketFileRemovedOnStop) {
  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());
  EXPECT_TRUE(std::filesystem::exists(socket_path_));

  acceptor.Stop();
  EXPECT_FALSE(std::filesystem::exists(socket_path_));
}

TEST_F(ConnectionAcceptorUnixTest, StopLeavesTheSocketOfASuccessorIntact) {
  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 100;

  // The handler holds the accept thread, so Stop() has closed the listener but cannot finish.
  std::promise<void> handler_entered;
  std::promise<void> release_handler;
  ConnectionAcceptor stopping(config);
  stopping.SetReactorHandler([&](int fd) {
    handler_entered.set_value();
    release_handler.get_future().wait();
    close(fd);
    return true;
  });
  ASSERT_TRUE(stopping.Start().has_value());
  ASSERT_TRUE(stopping.StartAccepting().has_value());
  const int client = ConnectToUnixSocket(socket_path_);
  ASSERT_GE(client, 0) << strerror(errno);
  handler_entered.get_future().wait();
  std::thread stopper([&stopping] { stopping.Stop(); });

  bool listener_gone = false;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!listener_gone && std::chrono::steady_clock::now() < deadline) {
    const int probe = ConnectToUnixSocket(socket_path_);
    listener_gone = probe < 0;
    if (probe >= 0) {
      close(probe);
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  }

  ConnectionAcceptor successor(config);
  const auto started = successor.Start();
  release_handler.set_value();
  stopper.join();
  close(client);

  EXPECT_TRUE(listener_gone);
  ASSERT_TRUE(started.has_value()) << started.error().to_string();
  const int late_client = ConnectToUnixSocket(socket_path_);
  EXPECT_GE(late_client, 0) << "the successor is unreachable: " << strerror(errno);
  if (late_client >= 0) {
    close(late_client);
  }
  successor.Stop();
  EXPECT_FALSE(std::filesystem::exists(socket_path_));
}

TEST_F(ConnectionAcceptorUnixTest, AcceptsClientsAgainAfterDescriptorExhaustion) {
  mygramdb::testing::ScopedFdLimit limit;
  mygramdb::testing::LogCapture capture;
  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;
  std::mutex held_mutex;
  std::vector<int> held;
  const auto held_count = [&]() {
    std::lock_guard<std::mutex> lock(held_mutex);
    return held.size();
  };
  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([&](int fd) {
    std::lock_guard<std::mutex> lock(held_mutex);
    held.push_back(fd);
    return true;
  });
  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  // Two clients: a waiting accept() may already own a descriptor, which serves the first one.
  const std::array<int, 2> clients = {socket(AF_UNIX, SOCK_STREAM, 0), socket(AF_UNIX, SOCK_STREAM, 0)};
  ASSERT_GE(clients[0], 0);
  ASSERT_GE(clients[1], 0);
  const int lowest_free = ::dup(clients[0]);
  ASSERT_GE(lowest_free, 0);
  close(lowest_free);
  struct sockaddr_un addr {};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, socket_path_.c_str(), sizeof(addr.sun_path) - 1);
  ASSERT_TRUE(limit.Set(static_cast<rlim_t>(lowest_free)));
  int failed_connects = 0;
  for (const int client : clients) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    failed_connects += connect(client, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) == 0 ? 0 : 1;
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(250));  // Two retries, 100 ms apart
  const size_t held_at_limit = held_count();
  ASSERT_TRUE(limit.Restore());
  ASSERT_EQ(failed_connects, 0);
  EXPECT_LT(held_at_limit, clients.size()) << "the limit did not stop accept()";

  const int late_client = ConnectToUnixSocket(socket_path_);
  EXPECT_GE(late_client, 0) << strerror(errno);
  const size_t expected_held = (mygramdb::testing::kFailedAcceptKeepsClient ? clients.size() : 0) + 1;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (held_count() < expected_held && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_GE(held_count(), expected_held) << "a client was not accepted after the limit rose";
  acceptor.Stop();
  const std::string text = capture.Text();
  EXPECT_NE(text.find("accept_fd_exhaustion"), std::string::npos) << text;
  EXPECT_NE(text.find("accept_resumed"), std::string::npos) << text;
  if (late_client >= 0) {
    close(late_client);
  }
  for (const int fd : clients) {
    close(fd);
  }
  for (const int fd : held) {
    close(fd);
  }
}

TEST_F(ConnectionAcceptorUnixTest, SocketPermissionsAreRestricted) {
  ServerConfig config;
  config.unix_socket_path = socket_path_;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  // Verify socket file permissions are 0770
  struct stat st {};
  ASSERT_EQ(stat(socket_path_.c_str(), &st), 0) << strerror(errno);
  mode_t perms = st.st_mode & 0777;
  EXPECT_EQ(perms, 0770) << "Socket permissions should be 0770, got: " << std::oct << perms;

  acceptor.Stop();
}

}  // namespace mygramdb::server
