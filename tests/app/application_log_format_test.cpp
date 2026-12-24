/**
 * @file application_log_format_test.cpp
 * @brief Every line a server run logs has the configured format, including those before it is known
 */

#include <fcntl.h>
#include <gtest/gtest.h>
#include <spdlog/sinks/stdout_sinks.h>
#include <spdlog/spdlog.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <nlohmann/json.hpp>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "app/application.h"
#include "app/exit_status.h"
#include "support/log_capture.h"
#include "support/root_skip.h"

namespace mygramdb::app {
namespace {

namespace fs = std::filesystem;
using mygram::utils::Error;
using mygram::utils::Expected;

Expected<std::unique_ptr<Application>, Error> CreateApplication(std::vector<std::string> args) {
  args.insert(args.begin(), "mygramdb");
  std::vector<char*> argv;
  argv.reserve(args.size());
  for (auto& arg : args) {
    argv.push_back(arg.data());
  }
  return Application::Create(static_cast<int>(argv.size()), argv.data());
}

std::string ReadFile(const fs::path& path) {
  std::ifstream input(path, std::ios::binary);
  std::ostringstream content;
  content << input.rdbuf();
  return content.str();
}

/// The event of every line, failing the test for a line that is not one JSON object.
std::vector<std::string> EventsOf(const std::string& log) {
  std::vector<std::string> events;
  std::istringstream lines(log);
  for (std::string line; std::getline(lines, line);) {
    const auto object = nlohmann::json::parse(line, nullptr, /*allow_exceptions=*/false);
    if (!object.is_object() || !object.contains("time") || !object.contains("level")) {
      ADD_FAILURE() << "not a JSON log line: " << line;
      continue;
    }
    events.push_back(object.value("event", ""));
  }
  return events;
}

bool Contains(const std::vector<std::string>& events, const std::string& event) {
  return std::find(events.begin(), events.end(), event) != events.end();
}

class ApplicationLogFormatTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (fs::temp_directory_path() / "mygram_app_log_XXXXXX").string();
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = fs::canonical(pattern);
    stdout_path_ = root_ / "stdout.txt";
  }

  void TearDown() override { fs::remove_all(root_); }

  /// A server without MySQL that listens on a Unix socket.
  std::string WriteConfig(const std::string& log_file) const {
    const fs::path path = root_ / "config.yaml";
    std::ofstream(path) << "mysql:\n  user: \"test\"\n  database: \"test\"\n"
                        << "tables:\n  - name: \"posts\"\n    text_source:\n      column: \"body\"\n"
                        << "replication:\n  enable: false\n  auto_initial_snapshot: false\n"
                        << "dump:\n  dir: \"" << (root_ / "dumps").string() << "\"\n  load_on_startup: false\n"
                        << "api:\n  unix_socket:\n    path: \"" << (root_ / "server.sock").string() << "\"\n"
                        << "  http:\n    enable: false\n"
                        << "logging:\n  level: \"debug\"\n  format: \"jsonl\"\n  file: \"" << log_file << "\"\n";
    return path.string();
  }

  /// Run the server in a child process whose stdout goes to stdout_path_.
  pid_t StartServer(const std::string& config_path) const {
    std::fflush(stdout);  // The child would write the inherited buffer again.
    const pid_t child = ::fork();
    if (child != 0) {
      return child;
    }
    const int fd = ::open(stdout_path_.c_str(), O_CREAT | O_WRONLY | O_APPEND, 0600);
    if (fd < 0 || ::dup2(fd, STDOUT_FILENO) < 0) {
      ::_exit(125);
    }
    spdlog::set_default_logger(
        std::make_shared<spdlog::logger>("child", std::make_shared<spdlog::sinks::stdout_sink_mt>()));
    int status = 126;
    if (auto app = CreateApplication({"-c", config_path}); app) {
      status = (*app)->Run();
    }
    ::_exit(status);
  }

  static bool WaitForText(const fs::path& path, const std::string& text) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (std::chrono::steady_clock::now() < deadline) {
      if (ReadFile(path).find(text) != std::string::npos) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
  }

  static int WaitForExit(pid_t child) {
    int status = 0;
    if (::waitpid(child, &status, 0) != child || !WIFEXITED(status)) {
      return -1;
    }
    return WEXITSTATUS(status);
  }

  fs::path root_;
  fs::path stdout_path_;
};

class ServerRunLogTest : public ApplicationLogFormatTest, public ::testing::WithParamInterface<bool> {};

TEST_P(ServerRunLogTest, EveryLineIsOneJsonObject) {
  MYGRAMDB_SKIP_AS_ROOT();
  const bool to_file = GetParam();
  const fs::path log_path = to_file ? root_ / "logs" / "server.log" : stdout_path_;
  const pid_t server = StartServer(WriteConfig(to_file ? log_path.string() : ""));
  ASSERT_GT(server, 0);

  const bool running = WaitForText(log_path, "main_loop_entered");
  ::kill(server, running ? SIGTERM : SIGKILL);
  const int status = WaitForExit(server);
  const std::string log = ReadFile(log_path);
  ASSERT_TRUE(running) << log;
  EXPECT_EQ(status, 0) << log;

  const auto events = EventsOf(log);
  ASSERT_FALSE(events.empty());
  EXPECT_EQ(events.front(), "config_loaded") << "logged before the format was known";
  EXPECT_TRUE(Contains(events, "application_stopped"));
  if (to_file) {
    EXPECT_EQ(ReadFile(stdout_path_), "") << "lines before the log file was opened belong in it";
  }
}

INSTANTIATE_TEST_SUITE_P(Outputs, ServerRunLogTest, ::testing::Bool(),
                         [](const auto& info) { return info.param ? "File" : "Stdout"; });

TEST_F(ApplicationLogFormatTest, LogFileThatCannotBeOpenedIsReportedInTheConfiguredFormat) {
  MYGRAMDB_SKIP_AS_ROOT();
  std::ofstream(root_ / "regular_file") << "not a directory";
  const pid_t server = StartServer(WriteConfig((root_ / "regular_file" / "server.log").string()));
  ASSERT_GT(server, 0);

  EXPECT_EQ(WaitForExit(server), kExitFailure);

  const auto events = EventsOf(ReadFile(stdout_path_));
  EXPECT_TRUE(Contains(events, "config_loaded"));
  EXPECT_TRUE(Contains(events, "application_error"));
}

TEST_F(ApplicationLogFormatTest, FailedReopenAfterRotationIsReportedInTheRotatedFile) {
  MYGRAMDB_SKIP_AS_ROOT();
  const fs::path log_path = root_ / "logs" / "server.log";
  const fs::path rotated = root_ / "logs" / "server.log.old";
  const pid_t server = StartServer(WriteConfig(log_path.string()));
  ASSERT_GT(server, 0);

  bool reported = false;
  const bool running = WaitForText(log_path, "main_loop_entered");
  if (running) {
    fs::rename(log_path, rotated);
    fs::permissions(log_path.parent_path(), fs::perms::owner_read | fs::perms::owner_exec);
    ::kill(server, SIGUSR1);
    reported = WaitForText(rotated, "log_file_reopen_failed");
    fs::permissions(log_path.parent_path(), fs::perms::owner_all);
  }
  ::kill(server, running ? SIGTERM : SIGKILL);
  EXPECT_EQ(WaitForExit(server), 0);
  ASSERT_TRUE(running);
  EXPECT_TRUE(reported) << "a daemon has no stderr to report it on";
  EXPECT_TRUE(Contains(EventsOf(ReadFile(rotated)), "application_stopped")) << "logging goes on in the open file";
}

TEST_F(ApplicationLogFormatTest, OnlyAServerRunHoldsItsFirstLines) {
  const std::string config_path = WriteConfig("");
  for (const char* mode : {"--config-test", "--check-source"}) {
    mygramdb::testing::LogCapture log;
    const auto app = CreateApplication({mode, "-c", config_path});
    ASSERT_TRUE(app) << app.error().to_string();
    EXPECT_NE(log.Text().find("config_loaded"), std::string::npos) << mode;
  }

  mygramdb::testing::LogCapture log;
  auto app = CreateApplication({"-c", config_path});
  ASSERT_TRUE(app) << app.error().to_string();
  EXPECT_EQ(log.Text(), "");
  app->reset();
  EXPECT_NE(log.Text().find("config_loaded"), std::string::npos) << "a run that never starts loses no line";
}

}  // namespace
}  // namespace mygramdb::app
