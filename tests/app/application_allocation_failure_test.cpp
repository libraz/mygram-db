/**
 * @file application_allocation_failure_test.cpp
 * @brief Running out of memory on the main thread ends in an exit status, and a stop that goes on
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <mutex>
#include <new>
#include <sstream>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "app/application.h"
#include "app/application_lifecycle.h"
#include "app/signal_manager.h"
#include "support/network_test_utils.h"
#include "support/root_skip.h"
#include "utils/fd_guard.h"

namespace {

using mygramdb::app::SignalManager;

constexpr int64_t kNever = std::numeric_limits<int64_t>::max();

/// Set on the thread that plays main(), the only one that is refused memory.
thread_local bool t_main = false;
std::atomic<int64_t> g_made{0};               ///< Allocations of the main thread
std::atomic<int64_t> g_refuse_at{kNever};     ///< Allocations it may still make before the refused ones
std::atomic<int64_t> g_refusals{0};           ///< How many are refused from then on
std::atomic<bool> g_from_shutdown_on{false};  ///< Count only what follows the shutdown request

bool Refuse() {
  if (!t_main) {
    return false;
  }
  ++g_made;
  if (g_refuse_at == kNever || (g_from_shutdown_on && !SignalManager::IsShutdownRequested())) {
    return false;
  }
  if (g_refuse_at > 0) {
    --g_refuse_at;
    return false;
  }
  return g_refusals > 0 && g_refusals-- > 0;
}

}  // namespace

// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
[[gnu::noinline]] void* operator new(std::size_t size) {
  void* memory = Refuse() ? nullptr : std::malloc(size == 0 ? 1 : size);
  if (memory == nullptr) {
    throw std::bad_alloc();
  }
  return memory;
}

// Replaced too: AddressSanitizer brings its own, whose memory the delete below must not free.
[[gnu::noinline]] void* operator new(std::size_t size, const std::nothrow_t& /*tag*/) noexcept {
  return Refuse() ? nullptr : std::malloc(size == 0 ? 1 : size);
}

// Not inlined: GCC would see free() on a pointer from operator new and warn of a mismatch.
[[gnu::noinline]] void operator delete(void* memory) noexcept {
  std::free(memory);
}

[[gnu::noinline]] void operator delete(void* memory, std::size_t /*size*/) noexcept {
  std::free(memory);
}
// NOLINTEND(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)

namespace mygramdb::app {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;

/// Refuses @p count allocations of the main thread after @p skipped more of them.
void Arm(int64_t skipped, int64_t count, bool from_shutdown_on) {
  g_from_shutdown_on = from_shutdown_on;
  g_refusals = count;
  g_refuse_at = skipped;
}

void Disarm() {
  g_refuse_at = kNever;
}

/// Ends the process when the scope takes longer than a stop may, since a stop that waits forever cannot be cancelled.
class Watchdog {
 public:
  explicit Watchdog(seconds limit)
      : thread_([this, limit]() {
          std::unique_lock<std::mutex> lock(mutex_);
          if (!cv_.wait_for(lock, limit, [this]() { return done_; })) {
            std::fputs("the application did not end\n", stderr);
            std::_Exit(3);
          }
        }) {}
  ~Watchdog() {
    {
      const std::lock_guard<std::mutex> lock(mutex_);
      done_ = true;
    }
    cv_.notify_all();
    thread_.join();
  }
  Watchdog(const Watchdog&) = delete;
  Watchdog& operator=(const Watchdog&) = delete;

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool done_ = false;
  std::thread thread_;
};

bool WaitUntil(const std::function<bool()>& condition) {
  const auto deadline = std::chrono::steady_clock::now() + seconds(20);
  while (!condition()) {
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(milliseconds(1));
  }
  return true;
}

class ApplicationAllocationFailureTest : public ::testing::Test {
 protected:
  void SetUp() override {
    MYGRAMDB_SKIP_AS_ROOT();
    dir_ = std::filesystem::temp_directory_path() / ("application_allocation_failure_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir_);
    ClearSignals();
  }
  void TearDown() override {
    Disarm();
    ClearSignals();
    std::error_code ignored;
    std::filesystem::remove_all(dir_, ignored);
  }

  static void ClearSignals() {
    SignalManager::signal_flags_.shutdown_requested = 0;
    SignalManager::signal_flags_.log_reopen_requested = 0;
  }

  std::string LogPath() const { return (dir_ / "server.log").string(); }

  std::string MovedPath() const { return LogPath() + ".moved"; }

  static std::string TextOf(const std::string& path) {
    std::ostringstream text;
    text << std::ifstream(path).rdbuf();
    return text.str();
  }

  std::string LogText() const { return TextOf(LogPath()); }

  /// A configuration that needs no MySQL.
  std::string WriteConfig(uint16_t http_port, const char* level) const {
    const auto path = (dir_ / "config.yaml").string();
    std::ofstream(path) << "mysql:\n  user: test\n  database: test\n"
                           "tables:\n  - name: posts\n    text_source:\n      column: body\n"
                           "replication:\n  enable: false\n  auto_initial_snapshot: false\n"
                           "dump:\n  dir: \""
                        << (dir_ / "dumps").string() << "\"\nlogging:\n  level: " << level << "\n  file: \""
                        << LogPath() << "\"\napi:\n  tcp:\n    bind: 127.0.0.1\n    port: "
                        << mygramdb::testing::FindAvailableLoopbackPort()
                        << "\n  http:\n    enable: true\n    bind: 127.0.0.1\n    port: " << http_port << "\n";
    return path;
  }

  /// Runs what main() runs, with @p configured between the two halves, and returns its exit status.
  static int RunMain(const std::string& config_path, const std::function<void()>& configured = []() {}) {
    std::vector<std::string> args = {"mygramdb", "-c", config_path};
    std::vector<char*> argv;
    for (auto& arg : args) {
      argv.push_back(arg.data());
    }
    const Watchdog watchdog(seconds(60));
    t_main = true;
    const int status = ExitStatusOf([&]() {
      auto application = Application::Create(static_cast<int>(argv.size()), argv.data());
      configured();
      return RunApplicationInScope(std::move(application));
    });
    t_main = false;
    return status;
  }

  /// Runs main() next to @p operate, which gets a running server and ends with a shutdown request.
  int Serve(const std::function<void()>& operate) {
    std::filesystem::remove(LogPath());
    ClearSignals();
    std::thread operating([&]() {
      EXPECT_TRUE(WaitUntil([&]() { return LogText().find("main_loop_entered") != std::string::npos; }));
      operate();
      SignalManager::signal_flags_.shutdown_requested = 1;
    });
    const int status = RunMain(WriteConfig(mygramdb::testing::FindAvailableLoopbackPort(), "debug"));
    operating.join();
    ClearSignals();
    return status;
  }

  std::filesystem::path dir_;
};

TEST_F(ApplicationAllocationFailureTest, AnExceptionBecomesExitStatusOneAfterCleanup) {
  bool cleaned_up = false;
  ::testing::internal::CaptureStderr();
  const int status = ExitStatusOf([&cleaned_up]() -> int {
    const auto owned = mygramdb::utils::ScopeGuard([&cleaned_up]() { cleaned_up = true; });
    throw std::bad_alloc();
  });
  const std::string text = ::testing::internal::GetCapturedStderr();
  EXPECT_EQ(status, kExitFailure);
  EXPECT_TRUE(cleaned_up);
  EXPECT_EQ(text, kUnhandledExceptionText);
  EXPECT_EQ(ExitStatusOf([]() { return 23; }), 23);
}

TEST_F(ApplicationAllocationFailureTest, AFailedStartWithoutMemoryStillExitsWithItsStatus) {
  // The HTTP port is taken, so a start gets as far as the TCP server and has to undo it.
  mygramdb::utils::FDGuard occupied(::socket(AF_INET, SOCK_STREAM, 0));
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t length = sizeof(address);
  ASSERT_EQ(::bind(occupied.Get(), reinterpret_cast<sockaddr*>(&address), length), 0);
  ASSERT_EQ(::listen(occupied.Get(), 1), 0);
  ASSERT_EQ(::getsockname(occupied.Get(), reinterpret_cast<sockaddr*>(&address), &length), 0);
  const std::string config = WriteConfig(ntohs(address.sin_port), "info");

  int64_t made = 0;
  for (int run = 0; run < 2; ++run) {  // The first run also sets up what lasts for the process.
    ASSERT_EQ(RunMain(config, []() { g_made = 0; }), kExitFailure) << LogText();
    made = g_made;
  }

  // Only the end of the start, where the rollback is: further up a JSON library allocates in functions it declares
  // noexcept, and so ends the process whatever its caller does.
  constexpr int64_t kEnd = 80;
  for (int64_t at = std::max<int64_t>(0, made - kEnd); at < made; ++at) {
    SCOPED_TRACE(at);
    const int status = RunMain(config, [at]() { Arm(at, 1, false); });
    Disarm();
    EXPECT_EQ(status, kExitFailure);
  }
}

TEST_F(ApplicationAllocationFailureTest, AReopenWithoutMemoryLeavesTheServerRunning) {
  int64_t refused = 0;
  const std::string failed = "log_file_reopen_failed";
  const auto request = []() {
    SignalManager::signal_flags_.log_reopen_requested = 1;
    EXPECT_TRUE(WaitUntil([]() { return SignalManager::signal_flags_.log_reopen_requested == 0; }));
  };
  const auto reopen = [&]() {
    std::error_code ignored;
    std::filesystem::remove(LogPath(), ignored);  // A reopen that failed has left no file.
    request();
    EXPECT_TRUE(WaitUntil([&]() { return LogText().find("log_file_reopened") != std::string::npos; }));
  };
  const auto reopen_without_memory = [&]() {
    std::error_code error;
    std::filesystem::rename(LogPath(), MovedPath(), error);
    EXPECT_FALSE(error) << error.message();
    Arm(refused, 1, false);
    request();
    // Its line may be lost, so its end shows only in the count. The main thread allocates nothing between two requests.
    int64_t seen = -1;
    while (seen != g_made) {
      seen = g_made;
      std::this_thread::sleep_for(milliseconds(50));
    }
    const bool reached = g_refusals == 0;
    Disarm();
    return reached;
  };
  const int status = Serve([&]() {
    bool reported = false;
    for (bool reached = true; reached; refused += reached ? 1 : 0) {
      SCOPED_TRACE(refused);
      reached = reopen_without_memory();
      reported = reported || TextOf(MovedPath()).find(failed) != std::string::npos;
      EXPECT_EQ(LogText().find(failed), std::string::npos) << "a file in use was reported as not opened";
      reopen();  // The next request, with memory, moves to the new file.
    }
    EXPECT_TRUE(reported);
  });
  EXPECT_EQ(status, 0);
  EXPECT_GT(refused, 5);
  EXPECT_NE(LogText().find("application_stopped"), std::string::npos);
}

TEST_F(ApplicationAllocationFailureTest, AStopGoesOnWithoutMemory) {
  // The first allocation after the request is for a log line, which is all that may be lost.
  Arm(0, 1, true);
  EXPECT_EQ(Serve([]() {}), 0);
  Disarm();
  EXPECT_NE(LogText().find("application_stopped"), std::string::npos) << LogText();

  // A line takes several allocations and a run a tenth of a second, so not every allocation is tried.
  constexpr int64_t kStep = 5;
  bool reached = true;
  for (int64_t at = 1; reached; at += kStep) {
    SCOPED_TRACE(at);
    Arm(at, 1, true);
    const int status = Serve([]() {});
    reached = g_refusals == 0;
    Disarm();
    EXPECT_TRUE(status == 0 || status == kExitFailure) << status;
  }

  Arm(0, kNever, true);
  const int status = Serve([]() {});
  Disarm();
  EXPECT_TRUE(status == 0 || status == kExitFailure) << status;
}

}  // namespace
}  // namespace mygramdb::app
