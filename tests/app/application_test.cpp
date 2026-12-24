/**
 * @file application_test.cpp
 * @brief Unit tests for Application helper logic (dump directory validation)
 */

#include "app/application.h"

#include <gtest/gtest.h>
#include <spdlog/sinks/stdout_sinks.h>
#include <spdlog/spdlog.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "app/application_lifecycle.h"
#include "app/configuration_manager.h"
#include "app/server_orchestrator.h"
#include "cache/cache_manager.h"
#include "config/runtime_variable_manager.h"
#include "mysql/null_binlog_reader.h"
#include "server/http_server.h"
#include "server/operation_coordinator.h"
#include "server/replication_pause_counter.h"
#include "server/tcp_server.h"
#include "support/log_capture.h"
#include "support/network_test_utils.h"
#include "support/root_skip.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/fd_guard.h"
#include "utils/structured_log.h"

namespace {

class LifecycleProbeApplication {
 public:
  LifecycleProbeApplication(bool& destroyed, int exit_code) : destroyed_(destroyed), exit_code_(exit_code) {}
  ~LifecycleProbeApplication() { destroyed_ = true; }

  int Run() {
    EXPECT_FALSE(destroyed_);
    return exit_code_;
  }

 private:
  bool& destroyed_;
  int exit_code_;
};

TEST(ApplicationLifecycleTest, DestroysApplicationBeforeReturningToGlobalLibraryTeardown) {
  bool application_destroyed = false;
  mygram::utils::Expected<std::unique_ptr<LifecycleProbeApplication>, mygram::utils::Error> application(
      std::make_unique<LifecycleProbeApplication>(application_destroyed, 23));

  const int result = mygramdb::app::RunApplicationInScope(std::move(application));

  EXPECT_EQ(result, 23);
  EXPECT_TRUE(application_destroyed)
      << "global library teardown runs after this call, so application-owned handles must already be destroyed";
}

TEST(ApplicationLifecycleTest, CreationFailureReturnsBeforeGlobalLibraryTeardown) {
  auto application = mygram::utils::Expected<std::unique_ptr<LifecycleProbeApplication>, mygram::utils::Error>(
      mygram::utils::MakeUnexpected(
          mygram::utils::MakeError(mygram::utils::ErrorCode::kConfigParseError, "invalid configuration")));
  std::ostringstream errors;

  const int result = mygramdb::app::RunApplicationInScope(std::move(application), errors);

  EXPECT_EQ(result, mygramdb::app::kExitConfig);
  EXPECT_NE(errors.str().find("invalid configuration"), std::string::npos);
}

TEST(ApplicationLifecycleTest, ShutdownCancellationDuringStartupIsSuccessfulExit) {
  const auto cancelled =
      mygram::utils::MakeError(mygram::utils::ErrorCode::kCancelled, "Initial load cancelled by shutdown");

  EXPECT_TRUE(mygramdb::app::IsGracefulStartupCancellation(cancelled, true));
  EXPECT_FALSE(mygramdb::app::IsGracefulStartupCancellation(cancelled, false));
}

TEST(ApplicationLifecycleTest, NonCancellationStartupErrorRemainsFailureDuringShutdown) {
  const auto failed = mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLConnectionFailed, "connect failed");

  EXPECT_FALSE(mygramdb::app::IsGracefulStartupCancellation(failed, true));
}

TEST(ApplicationLifecycleTest, RootRejectionStopsBeforeDaemonPathOrFilePreparation) {
  std::vector<std::string> calls;
  const auto result = mygramdb::app::RunPreFileStartupChecks(
      true,
      [&]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        calls.push_back("privilege");
        return mygram::utils::MakeUnexpected(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kPermissionDenied, "root rejected"));
      },
      [&]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        calls.push_back("paths");
        return {};
      });

  ASSERT_FALSE(result);
  EXPECT_EQ(calls, (std::vector<std::string>{"privilege"}));
}

TEST(ApplicationLifecycleTest, DaemonPathsResolveOnlyAfterPrivilegeCheck) {
  std::vector<std::string> calls;
  const auto result = mygramdb::app::RunPreFileStartupChecks(
      true,
      [&]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        calls.push_back("privilege");
        return {};
      },
      [&]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        calls.push_back("paths");
        return {};
      });

  ASSERT_TRUE(result);
  EXPECT_EQ(calls, (std::vector<std::string>{"privilege", "paths"}));
}

class DumpDirectoryValidationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // CTest runs individual GoogleTest cases in parallel processes. Give each
    // case a unique directory so one fixture cannot remove another case's log
    // or configuration files during TearDown().
    const auto* test_info = ::testing::UnitTest::GetInstance()->current_test_info();
    const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
    base_dir_ = std::filesystem::temp_directory_path() /
                ("mygramdb_test_dump_" + std::string(test_info != nullptr ? test_info->name() : "unknown") + "_" +
                 std::to_string(nonce));
    std::filesystem::create_directories(base_dir_);
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(base_dir_, ec);
  }

  std::filesystem::path base_dir_;
};

/// A server run that ends right after the dump directory was verified: a synonym file is missing.
class DumpDirectoryStartupTest : public DumpDirectoryValidationTest {
 protected:
  mygram::utils::Expected<std::unique_ptr<mygramdb::app::Application>, mygram::utils::Error> Create(
      const std::string& dump_dir) const {
    const std::filesystem::path config_path = base_dir_ / "config.yaml";
    std::ofstream(config_path) << "mysql:\n  user: \"test\"\n  database: \"test\"\n"
                               << "tables:\n  - name: \"posts\"\n    text_source:\n      column: \"body\"\n"
                               << "    synonyms:\n      enable: true\n      file: \""
                               << (base_dir_ / "missing.tsv").string() << "\"\n"
                               << "replication:\n  enable: false\n  auto_initial_snapshot: false\n"
                               << "dump:\n  dir: \"" << dump_dir << "\"\n";
    std::string program = "mygramdb";
    std::string flag = "-c";
    std::string path = config_path.string();
    char* argv[] = {program.data(), flag.data(), path.data()};
    return mygramdb::app::Application::Create(3, argv);
  }

  /// Run the server; returns what it logged.
  std::string LogOfRun(const std::string& dump_dir) const {
    mygramdb::testing::LogCapture log;
    auto app = Create(dump_dir);
    EXPECT_TRUE(app) << app.error().to_string();
    if (app) {
      EXPECT_NE((*app)->Run(), 0);
    }
    return log.Text();
  }
};

TEST_F(DumpDirectoryStartupTest, MissingDirectoryIsCreatedAndLeftEmpty) {
  MYGRAMDB_SKIP_AS_ROOT();
  const auto original_cwd = std::filesystem::current_path();
  auto restore_cwd = mygramdb::utils::ScopeGuard([&]() { std::filesystem::current_path(original_cwd); });
  std::filesystem::current_path(base_dir_);

  for (const std::string& dump_dir : {(base_dir_ / "absolute" / "dumps").string(), std::string("./relative/dumps")}) {
    const std::string log = LogOfRun(dump_dir);
    EXPECT_NE(log.find("initialization_failed"), std::string::npos) << "startup went on past " << dump_dir << log;
    ASSERT_TRUE(std::filesystem::is_directory(dump_dir)) << dump_dir;
    EXPECT_TRUE(std::filesystem::is_empty(dump_dir)) << "the write probe stayed in " << dump_dir;
  }
}

TEST_F(DumpDirectoryStartupTest, TraversalIsRefusedAndCreatesNothing) {
  std::filesystem::create_directories(base_dir_ / "a" / "b");
  const auto app = Create((base_dir_ / "a" / "b" / ".." / "escaped").string());
  ASSERT_FALSE(app);
  EXPECT_NE(app.error().message().find("dump.dir"), std::string::npos) << app.error().to_string();
  EXPECT_FALSE(std::filesystem::exists(base_dir_ / "a" / "escaped"));
}

TEST_F(DumpDirectoryStartupTest, SymlinkToAnotherDirectoryIsFollowed) {
  MYGRAMDB_SKIP_AS_ROOT();
  const auto target = base_dir_ / "elsewhere";
  const auto link = base_dir_ / "dumps";
  std::filesystem::create_directory(target);
  std::filesystem::create_directory_symlink(target, link);
  const std::string log = LogOfRun(link.string());
  EXPECT_NE(log.find("initialization_failed"), std::string::npos) << "startup ended at the dump directory" << log;
  EXPECT_TRUE(std::filesystem::is_symlink(link));
  EXPECT_TRUE(std::filesystem::is_empty(target)) << "the write probe stayed in the target";

  // The probe writes through the link: a read-only target ends the start.
  std::filesystem::permissions(target, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
  const std::string refused = LogOfRun(link.string());
  std::filesystem::permissions(target, std::filesystem::perms::owner_all);
  EXPECT_NE(refused.find("dump_directory_verification_failed"), std::string::npos) << refused;
}

TEST_F(DumpDirectoryStartupTest, UnwritableDirectoryEndsStartup) {
  MYGRAMDB_SKIP_AS_ROOT();
  const auto dump_dir = base_dir_ / "read_only";
  std::filesystem::create_directory(dump_dir);
  std::filesystem::permissions(dump_dir, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
  const std::string log = LogOfRun(dump_dir.string());
  std::filesystem::permissions(dump_dir, std::filesystem::perms::owner_all);
  EXPECT_NE(log.find("dump_directory_verification_failed"), std::string::npos) << log;
  EXPECT_NE(log.find("not writable"), std::string::npos) << log;
}

TEST_F(DumpDirectoryValidationTest, DaemonPathsAreAbsolutizedBeforeChdir) {
  const auto original_cwd = std::filesystem::current_path();
  struct CwdGuard {
    std::filesystem::path original;
    ~CwdGuard() { std::filesystem::current_path(original); }
  } cwd_guard{original_cwd};
  std::filesystem::current_path(base_dir_);

  std::filesystem::path config_path = base_dir_ / "daemon_paths.yaml";
  std::ofstream config(config_path);
  config << "mysql:\n"
         << "  host: \"127.0.0.1\"\n"
         << "  port: 3306\n"
         << "  user: \"test\"\n"
         << "  password: \"test\"\n"
         << "  database: \"test\"\n"
         << "  ssl_enable: true\n"
         << "  ssl_ca: \"tls/ca.pem\"\n"
         << "  ssl_cert: \"tls/client.pem\"\n"
         << "  ssl_key: \"tls/client.key\"\n"
         << "tables:\n"
         << "  - name: \"test_table\"\n"
         << "    primary_key: \"id\"\n"
         << "    text_source:\n"
         << "      column: \"content\"\n"
         << "    synonyms:\n"
         << "      enable: true\n"
         << "      file: \"dictionaries/test.tsv\"\n"
         << "replication:\n"
         << "  enable: false\n"
         << "  server_id: 12345\n"
         << "dump:\n"
         << "  dir: \"relative_dumps\"\n"
         << "logging:\n"
         << "  file: \"logs/mygramdb.log\"\n"
         << "api:\n"
         << "  unix_socket:\n"
         << "    path: \"run/mygramdb.sock\"\n";
  config.close();

  auto manager = mygramdb::app::ConfigurationManager::Create(config_path.string());
  ASSERT_TRUE(manager.has_value()) << manager.error().to_string();

  auto result = (*manager)->AbsolutizeDaemonPaths();
  ASSERT_TRUE(result.has_value()) << result.error().to_string();

  EXPECT_EQ((*manager)->GetConfig().dump.dir, std::filesystem::absolute("relative_dumps").lexically_normal().string());
  EXPECT_EQ((*manager)->GetConfig().logging.file,
            std::filesystem::absolute("logs/mygramdb.log").lexically_normal().string());
  EXPECT_EQ((*manager)->GetConfig().mysql.ssl_ca, std::filesystem::absolute("tls/ca.pem").lexically_normal().string());
  EXPECT_EQ((*manager)->GetConfig().mysql.ssl_cert,
            std::filesystem::absolute("tls/client.pem").lexically_normal().string());
  EXPECT_EQ((*manager)->GetConfig().mysql.ssl_key,
            std::filesystem::absolute("tls/client.key").lexically_normal().string());
  EXPECT_EQ((*manager)->GetConfig().tables[0].synonyms.file,
            std::filesystem::absolute("dictionaries/test.tsv").lexically_normal().string());
  EXPECT_EQ((*manager)->GetConfig().api.unix_socket.path,
            std::filesystem::absolute("run/mygramdb.sock").lexically_normal().string());

  (void)cwd_guard;
}

TEST_F(DumpDirectoryValidationTest, RunLogsStartupAfterApplyingLoggingConfig) {
  MYGRAMDB_SKIP_AS_ROOT();
  std::filesystem::path log_path = base_dir_ / "mygramdb.log";
  std::filesystem::path dump_file = base_dir_ / "not_a_directory";
  std::ofstream(dump_file) << "regular file";

  std::filesystem::path config_path = base_dir_ / "config.yaml";
  std::ofstream config(config_path);
  config << "mysql:\n"
         << "  host: \"127.0.0.1\"\n"
         << "  port: 3306\n"
         << "  user: \"test\"\n"
         << "  password: \"test\"\n"
         << "  database: \"test\"\n"
         << "tables:\n"
         << "  - name: \"test_table\"\n"
         << "    primary_key: \"id\"\n"
         << "    text_source:\n"
         << "      column: \"content\"\n"
         << "replication:\n"
         << "  enable: false\n"
         << "  server_id: 12345\n"
         << "dump:\n"
         << "  dir: \"" << dump_file.string() << "\"\n"
         << "logging:\n"
         << "  level: \"info\"\n"
         << "  format: \"json\"\n"
         << "  file: \"" << log_path.string() << "\"\n";
  config.close();

  std::string program = "mygramdb";
  std::string config_flag = "-c";
  std::string config_arg = config_path.string();
  char* argv[] = {program.data(), config_flag.data(), config_arg.data()};

  auto app = mygramdb::app::Application::Create(3, argv);
  ASSERT_TRUE(app.has_value()) << app.error().to_string();
  EXPECT_NE((*app)->Run(), 0);

  spdlog::default_logger()->flush();
  std::ifstream log_file(log_path);
  ASSERT_TRUE(log_file.is_open());
  std::string log_contents((std::istreambuf_iterator<char>(log_file)), std::istreambuf_iterator<char>());
  EXPECT_NE(log_contents.find("application_starting"), std::string::npos);

  spdlog::drop_all();
  auto console_sink = std::make_shared<spdlog::sinks::stdout_sink_mt>();
  auto logger = std::make_shared<spdlog::logger>("default", console_sink);
  spdlog::set_default_logger(logger);
}

TEST(ServerOrchestratorReplicationTest, EmptyGtidStillStartsConfiguredBinlogReader) {
  mygramdb::mysql::NullBinlogReader reader;

  EXPECT_TRUE(mygramdb::app::ShouldStartBinlogReaderOnServerStart(&reader, /*restores_dump=*/false));
  EXPECT_FALSE(mygramdb::app::ShouldStartBinlogReaderOnServerStart(nullptr, /*restores_dump=*/false));
}

TEST(ServerOrchestratorReplicationTest, StartupDumpRestoreDefersTheBinlogReader) {
  mygramdb::mysql::NullBinlogReader reader;

  EXPECT_FALSE(mygramdb::app::ShouldStartBinlogReaderOnServerStart(&reader, /*restores_dump=*/true));
}

TEST(ServerOrchestratorReplicationTest, ReaderStartFailureAfterTheRestoreIsReportedWithoutEndingStartup) {
  mygramdb::mysql::NullBinlogReader failing_reader;  // Start() always fails

  EXPECT_FALSE(mygramdb::app::StartBinlogReaderAfterRestore(failing_reader, /*restored=*/true));
  EXPECT_FALSE(mygramdb::app::StartBinlogReaderAfterRestore(failing_reader, /*restored=*/false));

  class StartingReader final : public mygramdb::mysql::IBinlogReader {
   public:
    mygram::utils::Expected<void, mygram::utils::Error> Start() override { return {}; }
    void Stop() override {}
    bool IsRunning() const override { return true; }
    std::string GetCurrentGTID() const override { return {}; }
    void SetCurrentGTID(const std::string&) override {}
    std::string GetLastError() const override { return {}; }
    uint64_t GetProcessedEvents() const override { return 0; }
    size_t GetQueueSize() const override { return 0; }
  } starting_reader;
  EXPECT_TRUE(mygramdb::app::StartBinlogReaderAfterRestore(starting_reader, /*restored=*/true));
}

TEST(ServerOrchestratorReplicationTest, CatchupFailureAfterDumpRestoreStopsTheReader) {
  class RunningReader final : public mygramdb::mysql::IBinlogReader {
   public:
    mygram::utils::Expected<void, mygram::utils::Error> Start() override {
      running_ = true;
      return {};
    }
    void Stop() override { running_ = false; }
    bool IsRunning() const override { return running_; }
    std::string GetCurrentGTID() const override { return {}; }
    void SetCurrentGTID(const std::string&) override {}
    std::string GetLastError() const override { return {}; }
    uint64_t GetProcessedEvents() const override { return 0; }
    size_t GetQueueSize() const override { return 0; }

   private:
    bool running_ = false;
  };
  const mygram::utils::Expected<void, mygram::utils::Error> stalled = mygram::utils::MakeUnexpected(
      mygram::utils::MakeError(mygram::utils::ErrorCode::kTimeout, "no replication progress"));

  RunningReader stalled_reader;
  ASSERT_TRUE(stalled_reader.Start());
  auto after_stall = mygramdb::app::FinishStartupCatchup(stalled_reader, "uuid:1-10", stalled);
  ASSERT_FALSE(after_stall.has_value());
  EXPECT_EQ(after_stall.error().code(), mygram::utils::ErrorCode::kTimeout);
  EXPECT_FALSE(stalled_reader.IsRunning()) << "a stopped reader keeps readiness at not ready";

  RunningReader caught_up_reader;
  ASSERT_TRUE(caught_up_reader.Start());
  EXPECT_TRUE(mygramdb::app::FinishStartupCatchup(caught_up_reader, "uuid:1-10",
                                                  mygram::utils::Expected<void, mygram::utils::Error>{}));
  EXPECT_TRUE(caught_up_reader.IsRunning());
}

TEST(ServerOrchestratorReplicationTest, ResolveReplicationStartGtidUsesLatestProvider) {
  auto result = mygramdb::app::ResolveReplicationStartGtid(
      "latest", []() { return mygram::utils::Expected<std::string, mygram::utils::Error>("uuid:1-10"); });

  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(*result, "uuid:1-10");
}

TEST(ServerOrchestratorReplicationTest, ResolveReplicationStartGtidAllowsEmptyLatestGtid) {
  auto result = mygramdb::app::ResolveReplicationStartGtid(
      "latest", []() { return mygram::utils::Expected<std::string, mygram::utils::Error>(""); });

  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(*result, "");
}

TEST(ServerOrchestratorReplicationTest, ResolveReplicationStartGtidUsesLatestForSnapshot) {
  bool latest_called = false;
  auto result = mygramdb::app::ResolveReplicationStartGtid("snapshot", [&latest_called]() {
    latest_called = true;
    return mygram::utils::Expected<std::string, mygram::utils::Error>("uuid:1-10");
  });

  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_TRUE(latest_called);
  EXPECT_EQ(*result, "uuid:1-10");
}

TEST(ServerOrchestratorReplicationTest, ResolveReplicationStartGtidPropagatesLatestQueryErrorForSnapshot) {
  auto result = mygramdb::app::ResolveReplicationStartGtid("snapshot", []() {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLQueryFailed, "GTID query failed"));
  });

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLQueryFailed);
}

TEST(ServerOrchestratorReplicationTest, ResolveReplicationStartGtidPropagatesLatestQueryError) {
  auto result = mygramdb::app::ResolveReplicationStartGtid("latest", []() {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLQueryFailed, "SHOW BINARY LOG STATUS failed"));
  });

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLQueryFailed);
  EXPECT_NE(result.error().message().find("SHOW BINARY LOG STATUS failed"), std::string::npos);
}

TEST(ServerOrchestratorReplicationTest, ResolveReplicationStartGtidKeepsAnExplicitRange) {
  bool latest_called = false;
  auto latest_provider = [&latest_called]() {
    latest_called = true;
    return mygram::utils::Expected<std::string, mygram::utils::Error>("latest");
  };

  auto explicit_result = mygramdb::app::ResolveReplicationStartGtid("gtid=uuid:1-7", latest_provider);
  ASSERT_TRUE(explicit_result) << explicit_result.error().to_string();
  EXPECT_EQ(*explicit_result, "uuid:1-7");
  EXPECT_FALSE(latest_called);
}

TEST(ServerOrchestratorMysqlStartupTest, SkipsMysqlWhenReplicationAndAutoSnapshotAreDisabled) {
  mygramdb::config::Config config;
  config.replication.enable = false;
  config.replication.auto_initial_snapshot = false;

  EXPECT_FALSE(mygramdb::app::RequiresMysqlConnectionForStartup(config));
}

TEST(ServerOrchestratorMysqlStartupTest, RequiresMysqlForReplicationAutoSnapshotOrStartupDumpFallback) {
  mygramdb::config::Config config;
  config.replication.enable = true;
  config.replication.auto_initial_snapshot = false;
  EXPECT_TRUE(mygramdb::app::RequiresMysqlConnectionForStartup(config));

  config.replication.enable = false;
  config.replication.auto_initial_snapshot = true;
  EXPECT_TRUE(mygramdb::app::RequiresMysqlConnectionForStartup(config));

  config.replication.auto_initial_snapshot = false;
  config.dump.load_on_startup = true;
  EXPECT_TRUE(mygramdb::app::RequiresMysqlConnectionForStartup(config));
}

TEST(InitialDataReadinessTrackerTest, ManualSyncRequiresEveryConfiguredTable) {
  mygramdb::config::TableConfig first;
  first.database = "catalog";
  first.name = "products";
  mygramdb::config::TableConfig second;
  second.database = "catalog";
  second.name = "categories";

  mygramdb::app::InitialDataReadinessTracker tracker({first, second});
  EXPECT_FALSE(tracker.IsReady());

  tracker.MarkTableInitialized("catalog.products");
  EXPECT_FALSE(tracker.IsReady());

  tracker.MarkTableInitialized("catalog.categories");
  EXPECT_TRUE(tracker.IsReady());
}

TEST(InitialDataReadinessTrackerTest, StartsUninitializedEvenForEmptySourceTables) {
  mygramdb::config::TableConfig table;
  table.database = "catalog";
  table.name = "empty_source";

  mygramdb::app::InitialDataReadinessTracker tracker({table});
  EXPECT_FALSE(tracker.IsReady());
  tracker.MarkTableInitialized("catalog.empty_source");
  EXPECT_TRUE(tracker.IsReady());
}

/// Gives each test a dump directory of its own; a start sweeps abandoned files out of the one it is given.
class ServerOrchestratorStartupTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dump_dir_ = std::filesystem::temp_directory_path() / ("orchestrator_startup_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dump_dir_);
  }
  void TearDown() override {
    std::error_code ignored;
    std::filesystem::remove_all(dump_dir_, ignored);
  }

  std::filesystem::path dump_dir_;
};

TEST_F(ServerOrchestratorStartupTest, MissingEnabledSynonymFileFailsInitialization) {
  mygramdb::config::Config config;
  config.replication.enable = false;
  config.replication.auto_initial_snapshot = false;
  config.api.tcp.bind = "127.0.0.1";
  config.api.tcp.port = 0;
  mygramdb::config::TableConfig table;
  table.name = "posts";
  table.text_source.column = "body";
  table.synonyms.enable = true;
  table.synonyms.file = "/definitely/missing/mygramdb-synonyms.tsv";
  config.tables.push_back(std::move(table));
  const std::string dump_dir = dump_dir_.string();

  mygramdb::app::ServerOrchestrator::Dependencies deps{
      /*config=*/config,
      /*dump_dir=*/dump_dir,
  };
  auto orchestrator = mygramdb::app::ServerOrchestrator::Create(deps);
  ASSERT_TRUE(orchestrator);
  auto result = (*orchestrator)->Initialize();
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().kind, mygramdb::app::StartupFailureKind::kConfiguration);
  EXPECT_NE(result.error().error.message().find("Failed to load synonyms"), std::string::npos);
}

TEST_F(ServerOrchestratorStartupTest, SynonymTooShortForTheNgramSizeIsReported) {
  const auto synonyms = std::filesystem::temp_directory_path() / ("short_synonym_" + std::to_string(getpid()) + ".tsv");
  std::ofstream(synonyms) << "z\tzebra\n";

  mygramdb::config::Config config;
  config.replication.enable = false;
  config.replication.auto_initial_snapshot = false;
  config.api.tcp.bind = "127.0.0.1";
  config.api.tcp.port = 0;
  mygramdb::config::TableConfig table;
  table.name = "posts";
  table.text_source.column = "body";
  table.ngram_size = 3;
  table.kanji_ngram_size = 0;  // Follows ngram_size
  table.synonyms.enable = true;
  table.synonyms.file = synonyms.string();
  config.tables.push_back(std::move(table));
  const std::string dump_dir = dump_dir_.string();

  const auto restore_format = mygram::utils::ScopeGuard(
      [previous = mygram::utils::StructuredLog::GetFormat()]() { mygram::utils::StructuredLog::SetFormat(previous); });
  mygram::utils::StructuredLog::SetFormat(mygram::utils::LogFormat::TEXT);
  mygramdb::testing::LogCapture log;
  auto orchestrator = mygramdb::app::ServerOrchestrator::Create({config, dump_dir});
  ASSERT_TRUE(orchestrator);
  EXPECT_TRUE((*orchestrator)->Initialize());
  std::filesystem::remove(synonyms);

  const std::string text = log.Text();
  EXPECT_NE(text.find("event=synonym_variant_unreachable table=posts term=z ngram_size=3 kanji_ngram_size=3"),
            std::string::npos)
      << text;
  EXPECT_EQ(text.find("synonym_variant_unreachable"), text.rfind("synonym_variant_unreachable"))
      << "only the short term may be reported, and once" << text;
}

TEST_F(ServerOrchestratorStartupTest, HttpSurfaceAdoptsTheQueryCacheOwnedByTheTcpServer) {
  // The cache is created while the TCP server starts, which is after both
  // servers are constructed. If the HTTP server keeps the pointer it was built
  // with, every HTTP request runs outside the cache and the cache reports
  // itself as disabled over HTTP while TCP reports it as enabled -- a split
  // that no single-protocol test can see.
  mygramdb::config::Config config;
  config.replication.enable = false;
  config.replication.auto_initial_snapshot = false;
  config.dump.load_on_startup = false;
  config.cache.enabled = true;
  config.api.tcp.bind = "127.0.0.1";
  config.api.tcp.port = mygramdb::testing::FindAvailableLoopbackPort();
  config.api.http.enable = true;
  config.api.http.bind = "127.0.0.1";
  config.api.http.port = mygramdb::testing::FindAvailableLoopbackPort();

  mygramdb::config::TableConfig table;
  table.database = "catalog";
  table.name = "posts";
  table.text_source.column = "body";
  config.tables.push_back(std::move(table));

  const std::string dump_dir = dump_dir_.string();
  mygramdb::app::ServerOrchestrator::Dependencies deps{
      /*config=*/config,
      /*dump_dir=*/dump_dir,
  };
  auto orchestrator = mygramdb::app::ServerOrchestrator::Create(deps);
  ASSERT_TRUE(orchestrator);
  ASSERT_TRUE((*orchestrator)->Initialize());
  ASSERT_TRUE((*orchestrator)->Start());

  auto* tcp_server = (*orchestrator)->GetTcpServerForTesting();
  const auto* http_server = (*orchestrator)->GetHttpServerForTesting();
  ASSERT_NE(tcp_server, nullptr);
  ASSERT_NE(http_server, nullptr);
  ASSERT_NE(tcp_server->GetCacheManager(), nullptr) << "the TCP server never created a cache";
  EXPECT_EQ(http_server->GetCacheManagerForTesting(), tcp_server->GetCacheManager())
      << "the HTTP surface is not sharing the cache the TCP surface owns";

  // SET cache.enabled toggles the cache the server owns.
  auto* variable_manager = tcp_server->GetVariableManager();
  ASSERT_NE(variable_manager, nullptr);
  ASSERT_TRUE(variable_manager->SetVariable("cache.enabled", "false"));
  EXPECT_FALSE(tcp_server->GetCacheManager()->IsEnabled());
  ASSERT_TRUE(variable_manager->SetVariable("cache.enabled", "true"));
  EXPECT_TRUE(tcp_server->GetCacheManager()->IsEnabled());

  EXPECT_TRUE((*orchestrator)->Stop());
}

TEST_F(ServerOrchestratorStartupTest, HttpPortInUseLeavesNoTcpListenerBehind) {
  // Another process on the HTTP port.
  mygramdb::utils::FDGuard occupied(::socket(AF_INET, SOCK_STREAM, 0));
  ASSERT_GE(occupied.Get(), 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t length = sizeof(address);
  ASSERT_EQ(::bind(occupied.Get(), reinterpret_cast<sockaddr*>(&address), length), 0);
  ASSERT_EQ(::listen(occupied.Get(), 1), 0);
  ASSERT_EQ(::getsockname(occupied.Get(), reinterpret_cast<sockaddr*>(&address), &length), 0);

  mygramdb::config::Config config;
  config.replication.enable = false;
  config.replication.auto_initial_snapshot = false;
  config.dump.load_on_startup = false;
  config.api.tcp.bind = "127.0.0.1";
  config.api.tcp.port = mygramdb::testing::FindAvailableLoopbackPort();
  config.api.http.enable = true;
  config.api.http.bind = "127.0.0.1";
  config.api.http.port = ntohs(address.sin_port);
  mygramdb::config::TableConfig table;
  table.name = "posts";
  table.text_source.column = "body";
  config.tables.push_back(std::move(table));
  const std::string dump_dir = dump_dir_.string();
  mygramdb::app::ServerOrchestrator::Dependencies deps{config, dump_dir};

  mygramdb::testing::LogCapture log;
  auto orchestrator = mygramdb::app::ServerOrchestrator::Create(deps);
  ASSERT_TRUE(orchestrator);
  ASSERT_TRUE((*orchestrator)->Initialize());
  const auto started = (*orchestrator)->Start();

  ASSERT_FALSE(started);
  EXPECT_EQ(started.error().kind, mygramdb::app::StartupFailureKind::kRuntime);
  EXPECT_FALSE((*orchestrator)->IsRunning());
  EXPECT_FALSE((*orchestrator)->GetTcpServerForTesting()->IsRunning());
  EXPECT_EQ(log.Text().find("server_listening"), std::string::npos);

  // The failed server still exists, and its TCP port is free for the next one.
  config.api.http.enable = false;
  auto next = mygramdb::app::ServerOrchestrator::Create(deps);
  ASSERT_TRUE(next);
  ASSERT_TRUE((*next)->Initialize());
  const auto next_started = (*next)->Start();
  EXPECT_TRUE(next_started) << next_started.error().error.to_string();
  EXPECT_TRUE((*next)->Stop());
}

TEST(ServerOrchestratorStartupRetryTest, SucceedsOnFirstAttemptWithoutSleeping) {
  int attempts = 0;
  int sleeps = 0;
  const mygramdb::app::StartupConnectRetryPolicy policy{5, 10, 40};

  auto result = mygramdb::app::ConnectWithStartupRetry(
      [&attempts]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        ++attempts;
        return {};
      },
      policy, [&sleeps](int /*delay_ms*/) { ++sleeps; });

  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  EXPECT_EQ(attempts, 1);
  EXPECT_EQ(sleeps, 0);
}

TEST(ServerOrchestratorStartupRetryTest, RetriesUntilSuccess) {
  int attempts = 0;
  int sleeps = 0;
  const mygramdb::app::StartupConnectRetryPolicy policy{5, 10, 40};

  // Fail the first two attempts, then succeed on the third.
  auto result = mygramdb::app::ConnectWithStartupRetry(
      [&attempts]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        ++attempts;
        if (attempts < 3) {
          return mygram::utils::MakeUnexpected(
              mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLConnectionFailed, "not ready"));
        }
        return {};
      },
      policy, [&sleeps](int /*delay_ms*/) { ++sleeps; });

  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  EXPECT_EQ(attempts, 3);
  EXPECT_EQ(sleeps, 2);
}

TEST(ServerOrchestratorStartupRetryTest, ReturnsLastErrorAfterExhaustingAttempts) {
  int attempts = 0;
  int sleeps = 0;
  const mygramdb::app::StartupConnectRetryPolicy policy{3, 10, 40};

  auto result = mygramdb::app::ConnectWithStartupRetry(
      [&attempts]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        ++attempts;
        return mygram::utils::MakeUnexpected(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLConnectionFailed, "still not ready"));
      },
      policy, [&sleeps](int /*delay_ms*/) { ++sleeps; });

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLConnectionFailed);
  EXPECT_EQ(attempts, 3);
  EXPECT_EQ(sleeps, 2);
}

TEST(ServerOrchestratorStartupRetryTest, AppliesBoundedExponentialBackoff) {
  std::vector<int> delays;
  const mygramdb::app::StartupConnectRetryPolicy policy{5, 500, 5000};

  auto result = mygramdb::app::ConnectWithStartupRetry(
      []() -> mygram::utils::Expected<void, mygram::utils::Error> {
        return mygram::utils::MakeUnexpected(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLConnectionFailed, "fail"));
      },
      policy, [&delays](int delay_ms) { delays.push_back(delay_ms); });

  ASSERT_FALSE(result.has_value());
  // 5 attempts -> 4 backoff sleeps: 500, 1000, 2000, 4000 (all below the 5000 cap).
  const std::vector<int> expected_delays{500, 1000, 2000, 4000};
  EXPECT_EQ(delays, expected_delays);
}

TEST(ServerOrchestratorStartupRetryTest, ShutdownDuringBackoffCancelsWithoutFurtherAttempts) {
  int attempts = 0;
  int sleeps = 0;
  bool shutdown = false;
  const mygramdb::app::StartupConnectRetryPolicy policy{10, 500, 5000};

  auto result = mygramdb::app::ConnectWithStartupRetry(
      [&attempts]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        ++attempts;
        return mygram::utils::MakeUnexpected(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLConnectionFailed, "unreachable"));
      },
      policy,
      [&](int /*delay_ms*/) {
        ++sleeps;
        shutdown = true;  // SIGTERM arrives while backing off
      },
      [&shutdown]() { return shutdown; });

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kCancelled);
  EXPECT_TRUE(mygramdb::app::IsGracefulStartupCancellation(result.error(), shutdown))
      << "classified as an orderly shutdown, so the process exits 0";
  EXPECT_EQ(attempts, 1);
  EXPECT_EQ(sleeps, 1);
}

TEST(ServerOrchestratorStartupRetryTest, ShutdownAlreadyRequestedCancelsBeforeTheFirstBackoff) {
  int sleeps = 0;
  auto result = mygramdb::app::ConnectWithStartupRetry(
      []() -> mygram::utils::Expected<void, mygram::utils::Error> {
        return mygram::utils::MakeUnexpected(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLConnectionFailed, "unreachable"));
      },
      mygramdb::app::StartupConnectRetryPolicy{10, 500, 5000}, [&sleeps](int) { ++sleeps; }, []() { return true; });

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kCancelled);
  EXPECT_EQ(sleeps, 0);
}

TEST(StartupConnectAuthFailure, RefusedCredentialsStopRetryingAndKeepTheirCode) {
  int attempts = 0;
  int sleeps = 0;
  auto result = mygramdb::app::ConnectWithStartupRetry(
      [&attempts]() -> mygram::utils::Expected<void, mygram::utils::Error> {
        ++attempts;
        return mygram::utils::MakeUnexpected(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLAuthFailed, "Access denied"));
      },
      mygramdb::app::StartupConnectRetryPolicy{10, 500, 5000}, [&sleeps](int) { ++sleeps; });

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLAuthFailed);
  EXPECT_EQ(attempts, 1);
  EXPECT_EQ(sleeps, 0);
}

TEST(StartupConnectAuthFailure, StartupReportKeepsTheConnectCode) {
  const auto described = mygramdb::app::DescribeStartupConnectFailure(
      mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLAuthFailed, "Access denied"));

  EXPECT_EQ(described.code(), mygram::utils::ErrorCode::kMySQLAuthFailed);
  EXPECT_NE(described.message().find("Access denied"), std::string::npos) << described.message();
}

TEST_F(ServerOrchestratorStartupTest, CacheThatCannotBeEnabledAnswersSetWithCacheDisabled) {
  mygramdb::config::Config config;
  config.replication.enable = false;
  config.cache.enabled = false;
  config.cache.max_memory_bytes = 1024 * 1024;
  mygramdb::cache::CacheManager cache_manager(config.cache, {}, [](std::function<void()>) -> std::thread {
    throw std::runtime_error("deterministic thread factory failure");
  });
  auto variable_manager = mygramdb::config::RuntimeVariableManager::Create(config);
  ASSERT_TRUE(variable_manager);
  (*variable_manager)->SetCacheManager(&cache_manager);

  auto result = (*variable_manager)->SetVariable("cache.enabled", "true");

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kCacheDisabled) << "spec/error-codes.md documents 8001";
  auto reported = (*variable_manager)->GetVariable("cache.enabled");
  ASSERT_TRUE(reported);
  EXPECT_EQ(*reported, "false");
}

TEST(ServerOrchestratorShutdownTest, TcpFailureStillTearsDownEveryDependentComponentInOrder) {
  std::vector<std::string> calls;
  const auto tcp_error = mygram::utils::MakeError(mygram::utils::ErrorCode::kTimeout, "TCP connections did not drain");
  mygramdb::app::ServerShutdownActions actions;
  actions.begin_shutdown = [&calls]() { calls.emplace_back("begin"); };
  actions.stop_http_server = [&calls]() { calls.emplace_back("http"); };
  actions.stop_tcp_server = [&calls, &tcp_error]() -> mygram::utils::Expected<void, mygram::utils::Error> {
    calls.emplace_back("tcp");
    return mygram::utils::MakeUnexpected(tcp_error);
  };
  actions.stop_binlog_reader = [&calls]() { calls.emplace_back("binlog"); };
  actions.close_mysql_connection = [&calls]() { calls.emplace_back("mysql"); };

  auto result = mygramdb::app::StopServerComponentsBestEffort(actions);

  ASSERT_FALSE(result.has_value());
  EXPECT_STREQ(result.error().component, "tcp_server");
  EXPECT_EQ(result.error().error.code(), mygram::utils::ErrorCode::kTimeout);
  EXPECT_EQ(calls, (std::vector<std::string>{"begin", "http", "tcp", "binlog", "mysql"}));
}

TEST(ServerOrchestratorShutdownTest, AStepThatThrowsDoesNotKeepTheLaterOnesFromRunning) {
  const std::vector<std::string> steps = {"begin", "http", "tcp", "binlog", "mysql"};
  const std::vector<std::string> components = {"tcp_server", "http_server", "tcp_server", "binlog_reader",
                                               "mysql_connection"};
  for (size_t i = 0; i < steps.size(); ++i) {
    const std::string& failing = steps[i];
    SCOPED_TRACE(failing);
    std::vector<std::string> calls;
    const auto step = [&calls, &failing](const char* name) {
      return [&calls, &failing, name]() {
        calls.emplace_back(name);
        if (failing == name) {
          throw std::runtime_error("no memory");
        }
      };
    };
    mygramdb::app::ServerShutdownActions actions;
    actions.begin_shutdown = step("begin");
    actions.stop_http_server = step("http");
    actions.stop_tcp_server = [stop = step("tcp")]() -> mygram::utils::Expected<void, mygram::utils::Error> {
      stop();
      return {};
    };
    actions.stop_binlog_reader = step("binlog");
    actions.close_mysql_connection = step("mysql");

    const auto result = mygramdb::app::StopServerComponentsBestEffort(actions);

    ASSERT_FALSE(result.has_value()) << "an incomplete stop is not a graceful one";
    EXPECT_EQ(result.error().component, components[i]);
    const auto& error = result.error().error;
    EXPECT_EQ(error.code(), mygram::utils::ErrorCode::kInternalError);
    EXPECT_NE(error.message().find("no memory"), std::string::npos) << error.message();
    EXPECT_EQ(calls, steps);
  }
}

TEST(ServerOrchestratorShutdownTest, ReaderRestartedWhileTcpDrainsIsStoppedAfterwards) {
  class PausedReader final : public mygramdb::mysql::IBinlogReader {
   public:
    mygram::utils::Expected<void, mygram::utils::Error> Start() override {
      running_ = true;
      return {};
    }
    void Stop() override { running_ = false; }
    bool IsRunning() const override { return running_; }
    std::string GetCurrentGTID() const override { return {}; }
    void SetCurrentGTID(const std::string&) override {}
    std::string GetLastError() const override { return {}; }
    uint64_t GetProcessedEvents() const override { return 0; }
    size_t GetQueueSize() const override { return 0; }

   private:
    bool running_ = false;
  };
  PausedReader reader;
  mygramdb::app::ServerShutdownActions actions;
  actions.stop_tcp_server = [&reader]() { return reader.Start(); };
  actions.stop_binlog_reader = mygramdb::app::MakeBinlogReaderStopAction(&reader);

  ASSERT_TRUE(mygramdb::app::StopServerComponentsBestEffort(actions));

  EXPECT_FALSE(reader.IsRunning()) << "a running reader would use the cache the TCP server is about to destroy";
  EXPECT_FALSE(mygramdb::app::MakeBinlogReaderStopAction(nullptr));
}

TEST(ServerOrchestratorShutdownTest, MissingComponentsAreSkippedAndSuccessfulShutdownReturnsSuccess) {
  std::vector<std::string> calls;
  mygramdb::app::ServerShutdownActions actions;
  actions.stop_tcp_server = [&calls]() -> mygram::utils::Expected<void, mygram::utils::Error> {
    calls.emplace_back("tcp");
    return {};
  };
  actions.close_mysql_connection = [&calls]() { calls.emplace_back("mysql"); };

  auto result = mygramdb::app::StopServerComponentsBestEffort(actions);

  ASSERT_TRUE(result.has_value()) << result.error().error.to_string();
  EXPECT_EQ(calls, (std::vector<std::string>{"tcp", "mysql"}));
}

TEST_F(DumpDirectoryValidationTest, ReopenLogFileSwapsDefaultLoggerForRotatedFile) {
  std::filesystem::path log_path = base_dir_ / "mygramdb.log";
  std::filesystem::path rotated_path = base_dir_ / "mygramdb.log.1";
  std::filesystem::path config_path = base_dir_ / "config.yaml";

  std::ofstream config(config_path);
  config << "mysql:\n"
         << "  host: \"127.0.0.1\"\n"
         << "  port: 3306\n"
         << "  user: \"test\"\n"
         << "  password: \"test\"\n"
         << "  database: \"test\"\n"
         << "tables:\n"
         << "  - name: \"test_table\"\n"
         << "    primary_key: \"id\"\n"
         << "    text_source:\n"
         << "      column: \"content\"\n"
         << "replication:\n"
         << "  enable: false\n"
         << "  server_id: 12345\n"
         << "dump:\n"
         << "  dir: \"" << base_dir_.string() << "\"\n"
         << "logging:\n"
         << "  level: \"info\"\n"
         << "  format: \"text\"\n"
         << "  file: \"" << log_path.string() << "\"\n";
  config.close();

  auto manager = mygramdb::app::ConfigurationManager::Create(config_path.string());
  ASSERT_TRUE(manager.has_value()) << manager.error().to_string();
  ASSERT_TRUE((*manager)->ApplyLoggingConfig().has_value());

  spdlog::info("before_rotate_marker");
  spdlog::default_logger()->flush();
  std::filesystem::rename(log_path, rotated_path);

  auto reopen = (*manager)->ReopenLogFile();
  ASSERT_TRUE(reopen.has_value()) << reopen.error().to_string();

  spdlog::info("after_rotate_marker");
  spdlog::default_logger()->flush();

  std::ifstream rotated(rotated_path);
  ASSERT_TRUE(rotated.is_open());
  const std::string rotated_contents((std::istreambuf_iterator<char>(rotated)), std::istreambuf_iterator<char>());

  std::ifstream reopened(log_path);
  ASSERT_TRUE(reopened.is_open());
  const std::string reopened_contents((std::istreambuf_iterator<char>(reopened)), std::istreambuf_iterator<char>());

  EXPECT_NE(rotated_contents.find("before_rotate_marker"), std::string::npos);
  EXPECT_EQ(rotated_contents.find("after_rotate_marker"), std::string::npos);
  EXPECT_NE(reopened_contents.find("after_rotate_marker"), std::string::npos);

  spdlog::drop_all();
  auto console_sink = std::make_shared<spdlog::sinks::stdout_sink_mt>();
  auto logger = std::make_shared<spdlog::logger>("default", console_sink);
  spdlog::set_default_logger(logger);
}

}  // namespace
