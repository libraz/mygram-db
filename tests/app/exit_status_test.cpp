/**
 * @file exit_status_test.cpp
 * @brief Exit status and failure-kind classification for startup failures
 */

#include "app/exit_status.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "app/application.h"
#include "app/application_lifecycle.h"
#include "app/surface_descriptor.h"
#ifdef USE_MYSQL
#include "mysql/fake_mysql_server.h"
#endif
#include "support/log_capture.h"
#include "support/root_skip.h"
#include "utils/fd_guard.h"

namespace mygramdb::app {
namespace {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;

TEST(StartupExitStatus, ConfigurationAndSourceRequirementExit78) {
  EXPECT_EQ(ExitStatusFor(StartupFailureKind::kConfiguration), 78);
  EXPECT_EQ(ExitStatusFor(StartupFailureKind::kSourceRequirement), 78);
}

TEST(StartupExitStatus, RuntimeExits1) {
  EXPECT_EQ(ExitStatusFor(StartupFailureKind::kRuntime), 1);
}

#ifdef USE_MYSQL
TEST(StartupFailureKind, OnlyRefusedCredentialsMakeAConnectFailureASourceRequirement) {
  EXPECT_EQ(ClassifyConnectFailure(MakeError(ErrorCode::kMySQLAuthFailed, "")), StartupFailureKind::kSourceRequirement);
  for (const auto code : {ErrorCode::kMySQLConnectionFailed, ErrorCode::kMySQLQueryFailed,
                          ErrorCode::kMySQLDisconnected, ErrorCode::kMySQLTimeout, ErrorCode::kMySQLBinlogError}) {
    EXPECT_EQ(ClassifyConnectFailure(MakeError(code, "")), StartupFailureKind::kRuntime) << static_cast<int>(code);
  }
}

TEST(StartupFailureKind, TransportAndUnclassifiedQueryFailuresOfTheCheckAreRuntime) {
  for (const auto code : {ErrorCode::kMySQLConnectionFailed, ErrorCode::kMySQLQueryFailed,
                          ErrorCode::kMySQLDisconnected, ErrorCode::kMySQLTimeout}) {
    EXPECT_EQ(ClassifySourceCheckFailure(MakeError(code, "")), StartupFailureKind::kRuntime) << static_cast<int>(code);
  }
}

TEST(StartupFailureKind, IdentifiedRefusalsOfTheCheckAreSourceRequirements) {
  // Server settings, missing table or column, type mismatch, missing privilege, refused credentials.
  for (const auto code : {ErrorCode::kMySQLBinlogError, ErrorCode::kMySQLGTIDNotEnabled, ErrorCode::kMySQLTableNotFound,
                          ErrorCode::kMySQLColumnNotFound, ErrorCode::kMySQLInvalidSchema, ErrorCode::kPermissionDenied,
                          ErrorCode::kMySQLAuthFailed}) {
    EXPECT_EQ(ClassifySourceCheckFailure(MakeError(code, "")), StartupFailureKind::kSourceRequirement)
        << static_cast<int>(code);
  }
}
#endif

struct ProcessResult {
  int status;
  std::string out;
  std::string err;
  std::string log;
};

/// Runs what main() runs for these arguments.
ProcessResult RunProcess(std::vector<std::string> args) {
  args.insert(args.begin(), "mygramdb");
  std::vector<char*> argv;
  argv.reserve(args.size());
  for (auto& arg : args) {
    argv.push_back(arg.data());
  }
  mygramdb::testing::LogCapture log;
  ::testing::internal::CaptureStdout();
  ::testing::internal::CaptureStderr();
  const int status = RunApplicationInScope(Application::Create(static_cast<int>(argv.size()), argv.data()));
  std::string err = ::testing::internal::GetCapturedStderr();
  std::string out = ::testing::internal::GetCapturedStdout();
  return {status, std::move(out), std::move(err), log.Text()};
}

class ProcessExitStatus : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = std::filesystem::temp_directory_path() /
           (std::string("mygramdb_exit_") + ::testing::UnitTest::GetInstance()->current_test_info()->name() + "_" +
            std::to_string(::getpid()));
    std::filesystem::create_directories(dir_);
    std::ofstream(dir_ / "file") << "x";
  }
  void TearDown() override {
    std::error_code ignored;
    std::filesystem::remove_all(dir_, ignored);
  }

  std::string Path(const std::string& name) const { return (dir_ / name).string(); }

  std::string Write(const std::string& name, const std::string& text) const {
    std::ofstream(dir_ / name) << text;
    return Path(name);
  }

  /// A configuration that needs no MySQL.
  std::string WriteConfig(const std::string& dump_dir, const std::string& table_extra = "",
                          const std::string& extra = "") const {
    return Write("config.yaml",
                 "mysql:\n  user: test\n  database: test\n"
                 "tables:\n  - name: posts\n    text_source:\n      column: body\n" +
                     table_extra + "replication:\n  enable: false\n  auto_initial_snapshot: false\ndump:\n  dir: \"" +
                     dump_dir + "\"\n" + extra);
  }

  std::string MissingSynonyms() const {
    return "    synonyms:\n      enable: true\n      file: \"" + Path("missing.tsv") + "\"\n";
  }

  std::filesystem::path dir_;
};

TEST_F(ProcessExitStatus, InformationModesPrintToStdoutAndExitZero) {
  const auto help = RunProcess({"--help"});
  EXPECT_EQ(help.status, 0);
  EXPECT_EQ(help.out.rfind("Usage: mygramdb ", 0), 0U) << help.out;
  EXPECT_EQ(help.err, "");

  const auto version = RunProcess({"-v"});
  EXPECT_EQ(version.status, 0);
  EXPECT_EQ(version.out.rfind("MygramDB v", 0), 0U) << version.out;
  EXPECT_EQ(version.out.find('\n'), version.out.size() - 1) << "one line: " << version.out;
  EXPECT_EQ(version.err, "");

  // The file does not exist: these modes read no configuration.
  const auto surface = RunProcess({"-c", Path("absent.yaml"), "--print-surface"});
  EXPECT_EQ(surface.status, 0);
  EXPECT_EQ(surface.out, RenderSurfaceSnapshot());
  EXPECT_EQ(surface.err, "");
}

TEST_F(ProcessExitStatus, UnusableArgumentsAndConfigurationsExit78AndStartNothing) {
  const std::string dumps = Path("dumps");
  // A start that gets past the arguments creates the dump directory, then ends at the missing file.
  const std::string config = WriteConfig(dumps, MissingSynonyms());
  const std::string broken = Write("broken.yaml", "mysql: [");
  const std::string incomplete = Write("incomplete.yaml", "mysql:\n  user: test\n");
  const std::string no_schema = Write("no_schema.json", "not json");
#ifdef USE_MYSQL
  // The unusable dump directory ends a start that wrongly accepts the filter value with status 1.
  const std::string unconvertible = Write("unconvertible.yaml",
                                          "mysql: {user: test, database: test}\n"
                                          "replication: {enable: false}\n"
                                          "tables:\n  - name: posts\n    text_source: {column: body}\n"
                                          "    required_filters: [{name: status, type: int, op: '=', value: abc}]\n"
                                          "dump: {dir: \"" +
                                              Path("file") + "/dumps\"}\n");
#endif
  const std::vector<std::vector<std::string>> refused = {
      {},
      {"--no-such-option", config},
      {"-d"},
      {"-c"},
      {"-c", ""},
      {"-c", Path("absent.yaml")},
      {"-c", broken},
      {"-c", incomplete},
      {"-c", config, "-s"},
      {"-c", config, "-s", ""},
      {"-c", config, "--schema", ""},
      {"-c", config, "--schema="},
      {"-c", config, "-s", Path("absent.json")},
      {"-c", config, "-s", no_schema},
#ifdef USE_MYSQL
      {"-c", unconvertible},
      {"-t", "-c", unconvertible},
#endif
  };
  for (const auto& args : refused) {
    std::string line;
    for (const auto& arg : args) {
      line += "'" + arg + "' ";
    }
    const auto result = RunProcess(args);
    EXPECT_EQ(result.status, 78) << line;
    EXPECT_NE(result.err.find("Failed to create application"), std::string::npos) << line << result.err;
    EXPECT_EQ(result.out, "") << line;
    EXPECT_FALSE(std::filesystem::exists(dumps)) << line;
  }
}

TEST_F(ProcessExitStatus, ConfigurationTestReportsItsResult) {
  const std::string dumps = Path("dumps");
  const auto accepted = RunProcess({"-t", "-c", WriteConfig(dumps)});
  EXPECT_EQ(accepted.status, 0);
  EXPECT_NE(accepted.out.find("Configuration file syntax is OK"), std::string::npos) << accepted.out;
  EXPECT_EQ(accepted.err, "");

  const auto checked = RunProcess({"--check-source", "-c", WriteConfig(dumps)});
  EXPECT_EQ(checked.status, 0);
  EXPECT_NE(checked.out.find("Source check skipped: "), std::string::npos) << checked.out;

  for (const char* mode : {"-t", "--check-source"}) {
    const auto refused = RunProcess({mode, "-c", WriteConfig(dumps, MissingSynonyms())});
    EXPECT_EQ(refused.status, 78) << mode;
    EXPECT_NE(refused.err.find("synonyms.file"), std::string::npos) << mode << refused.err;
  }
  EXPECT_FALSE(std::filesystem::exists(dumps)) << "a configuration test touches no data directory";
}

TEST_F(ProcessExitStatus, TcpPortInUseExitsOne) {
  MYGRAMDB_SKIP_AS_ROOT();
  // Another process on the TCP port.
  mygramdb::utils::FDGuard occupied(::socket(AF_INET, SOCK_STREAM, 0));
  ASSERT_GE(occupied.Get(), 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t length = sizeof(address);
  ASSERT_EQ(::bind(occupied.Get(), reinterpret_cast<sockaddr*>(&address), length), 0);
  ASSERT_EQ(::listen(occupied.Get(), 1), 0);
  ASSERT_EQ(::getsockname(occupied.Get(), reinterpret_cast<sockaddr*>(&address), &length), 0);

  const auto result = RunProcess(
      {"-c", WriteConfig(Path("dumps"), "",
                         "api:\n  tcp:\n    bind: 127.0.0.1\n    port: " + std::to_string(ntohs(address.sin_port)) +
                             "\n  http:\n    enable: false\n")});
  EXPECT_EQ(result.status, 1);
  EXPECT_NE(result.log.find("server_startup_failed"), std::string::npos) << result.log;
  EXPECT_NE(result.log.find("Failed to bind"), std::string::npos) << result.log;
  EXPECT_EQ(result.log.find("server_listening"), std::string::npos) << result.log;
}

#ifdef USE_MYSQL
TEST_F(ProcessExitStatus, AMissingTlsFileIsRefusedBeforeConnecting) {
  MYGRAMDB_SKIP_AS_ROOT();
  mysql::testing::FakeMysqlServer source({{}});
  const auto write = [&](const char* replication, const std::string& dump_dir) {
    return Write("tls.yaml", "mysql:\n  host: 127.0.0.1\n  port: " + std::to_string(source.port()) +
                                 "\n  user: test\n  database: test\n  ssl_enable: true\n  ssl_ca: \"" +
                                 Path("missing.pem") +
                                 "\"\ntables:\n  - name: posts\n    text_source:\n      column: body\n"
                                 "replication:\n  server_id: 7\n  auto_initial_snapshot: false\n  enable: " +
                                 replication + "\ndump:\n  dir: \"" + dump_dir + "\"\n");
  };
  const std::string named = "mysql.ssl_ca does not reference a readable regular file: " + Path("missing.pem");

  const std::string config = write("true", Path("dumps"));
  const auto tested = RunProcess({"-t", "-c", config});
  EXPECT_EQ(tested.status, 78);
  EXPECT_NE(tested.err.find(named), std::string::npos) << tested.err;
  const auto started = RunProcess({"-c", config});
  EXPECT_EQ(started.status, 78);
  EXPECT_NE(started.log.find(named), std::string::npos) << started.log;
  EXPECT_EQ(source.accepted(), 0U);

  // Without a connection to MySQL the file is not needed: this start gets as far as its dump directory.
  const auto unconnected = RunProcess({"-c", write("false", Path("file") + "/below")});
  EXPECT_EQ(unconnected.status, 1);
  EXPECT_NE(unconnected.log.find("dump_directory_verification_failed"), std::string::npos) << unconnected.log;
}
#endif

TEST_F(ProcessExitStatus, FailedServerStartExitsWithTheStatusOfItsStage) {
  MYGRAMDB_SKIP_AS_ROOT();
  const std::string under_file = Path("file") + "/below";

  const auto log_file =
      RunProcess({"-c", WriteConfig(Path("dumps"), "", "logging:\n  file: \"" + under_file + "\"\n")});
  EXPECT_EQ(log_file.status, 1);
  EXPECT_NE(log_file.log.find("logging_config_failed"), std::string::npos) << log_file.log;

  // Every write to the log file fails there. The start goes on to the missing synonym file.
  if (::access("/dev/full", W_OK) == 0) {
    const auto full_disk =
        RunProcess({"-c", WriteConfig(Path("dumps"), MissingSynonyms(), "logging:\n  file: /dev/full\n")});
    EXPECT_EQ(full_disk.status, 78);
    EXPECT_NE(full_disk.err.find("[*** LOG ERROR ***]"), std::string::npos) << full_disk.err;
    EXPECT_NE(full_disk.err.find("/dev/full"), std::string::npos) << full_disk.err;
  }

  const auto dump_dir = RunProcess({"-c", WriteConfig(under_file)});
  EXPECT_EQ(dump_dir.status, 1);
  EXPECT_NE(dump_dir.log.find("dump_directory_verification_failed"), std::string::npos) << dump_dir.log;

  const auto table = RunProcess({"-c", WriteConfig(Path("dumps"), MissingSynonyms())});
  EXPECT_EQ(table.status, 78);
  EXPECT_NE(table.log.find("initialization_failed"), std::string::npos) << table.log;
}

}  // namespace
}  // namespace mygramdb::app
