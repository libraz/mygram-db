/**
 * @file application.cpp
 * @brief Main application class implementation
 */

#include "app/application.h"

#include <spdlog/spdlog.h>

#include <filesystem>
#include <fstream>
#include <iostream>

#include "app/application_lifecycle.h"
#include "app/surface_descriptor.h"
#ifdef USE_MYSQL
#include "mysql/connection.h"
#include "mysql/source_requirements.h"
#endif
#include "server/log_field_names.h"
#include "utils/daemon_utils.h"
#include "utils/structured_log.h"
#include "version.h"

#ifndef _WIN32
#include <unistd.h>  // for getuid(), geteuid()
#endif

namespace mygramdb::app {

bool IsGracefulStartupCancellation(const mygram::utils::Error& error, bool shutdown_requested) {
  return shutdown_requested && error.code() == mygram::utils::ErrorCode::kCancelled;
}

namespace {
constexpr int kShutdownCheckIntervalMs = 100;  // Shutdown check interval (ms)

#ifdef USE_MYSQL
/// `--check-source`: connect and check the source under the conditions startup uses; returns the exit status.
int RunSourceCheck(const config::Config& config) {
  if (!RequiresMysqlConnectionForStartup(config)) {
    std::cout << "Source check skipped: this configuration does not connect to MySQL\n";
    return 0;
  }

  mysql::Connection connection(mysql::BuildConnectionConfig(config.mysql));
  auto connected = connection.Connect("source check");
  if (!connected) {
    std::cerr << DescribeStartupConnectFailure(connected.error()).to_string() << '\n';
    return ExitStatusFor(ClassifyConnectFailure(connected.error()));
  }

  if (!config.replication.enable) {
    std::cout << "Source requirement checks skipped: replication is disabled\n";
    return 0;
  }

  const auto refusals = mysql::CheckSourceRequirements(connection, config);
  if (!refusals.empty()) {
    for (const auto& refusal : refusals) {
      std::cerr << refusal.to_string() << '\n';
    }
    return ExitStatusFor(ClassifySourceCheckFailure(refusals.front()));
  }
  std::cout << "Source meets the requirements\n";
  return 0;
}
#endif

bool HasParentDirectoryComponent(const std::filesystem::path& path) {
  for (const auto& component : path) {
    if (component == "..") {
      return true;
    }
  }
  return false;
}
}  // namespace

// NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays) - Standard C/C++ main signature
mygram::utils::Expected<std::unique_ptr<Application>, mygram::utils::Error> Application::Create(
    int argc, char* argv[]) {  // NOLINT(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays)
  // Step 1: Parse command-line arguments
  auto args_result = CommandLineParser::Parse(argc, argv);
  if (!args_result) {
    return mygram::utils::MakeUnexpected(args_result.error());
  }

  CommandLineArgs args = std::move(*args_result);

  // Handle help and version early (before loading config)
  if (args.show_help) {
    CommandLineParser::PrintHelp(argv[0]);  // NOLINT
    // Return special "success" application that exits immediately
    auto app = std::unique_ptr<Application>(new Application(std::move(args), nullptr));
    return app;
  }

  if (args.show_version) {
    CommandLineParser::PrintVersion();
    // Return special "success" application that exits immediately
    auto app = std::unique_ptr<Application>(new Application(std::move(args), nullptr));
    return app;
  }

  // Rendered from static tables only, so no configuration is loaded and no
  // socket or file is touched.
  if (args.show_surface) {
    std::cout << RenderSurfaceSnapshot();
    auto app = std::unique_ptr<Application>(new Application(std::move(args), nullptr));
    return app;
  }

  // A server run keeps its lines until Run() knows where and in which format they go.
  std::optional<mygram::utils::ScopedLogHold> log_hold;
  if (!args.config_test_mode) {
    log_hold.emplace();
  }

  // Step 2: Load configuration
  auto config_mgr = ConfigurationManager::Create(args.config_file, args.schema_file);
  if (!config_mgr) {
    return mygram::utils::MakeUnexpected(config_mgr.error());
  }

  // Create application instance
  auto app =
      std::unique_ptr<Application>(new Application(std::move(args), std::move(*config_mgr), std::move(log_hold)));
  return app;
}

Application::Application(CommandLineArgs args, std::unique_ptr<ConfigurationManager> config_mgr,
                         std::optional<mygram::utils::ScopedLogHold> log_hold)
    : args_(std::move(args)), log_hold_(std::move(log_hold)), config_manager_(std::move(config_mgr)) {}

Application::~Application() {
  if (started_) {
    (void)Stop();
  }
}

int Application::Run() {
  // Handle special modes (--help, --version, --config-test)
  int special_exit_code = HandleSpecialModes();
  if (special_exit_code >= 0) {
    return special_exit_code;  // Early exit
  }

  // Reject forbidden identities before resolving paths or opening the
  // configured log file. This keeps root invocations side-effect free.
  auto pre_file_result = RunPreFileStartupChecks(
      args_.daemon_mode, [] { return CheckRootPrivilege(); },
      [this] { return config_manager_->AbsolutizeDaemonPaths(); });
  if (!pre_file_result) {
    config_manager_->ApplyLogFormat();
    const bool root_rejected = pre_file_result.error().code() == mygram::utils::ErrorCode::kPermissionDenied;
    mygram::utils::StructuredLog()
        .Event("application_error")
        .Field("type", root_rejected ? "root_privilege_check_failed" : "daemon_path_resolution_failed")
        .Field("phase", "startup")
        .Field("error", pre_file_result.error().to_string())
        .Error();
    return ExitStatusFor(root_rejected ? StartupFailureKind::kConfiguration : StartupFailureKind::kRuntime);
  }

  // Apply logging configuration
  auto logging_result = config_manager_->ApplyLoggingConfig();
  log_hold_.reset();
  if (!logging_result) {
    mygram::utils::StructuredLog()
        .Event("application_error")
        .Field("type", "logging_config_failed")
        .Field("phase", "startup")
        .Field("error", logging_result.error().to_string())
        .Error();
    return kExitFailure;
  }

  // Log startup message after applying the configured logger.
  mygram::utils::StructuredLog().Event("application_starting").Field("version", Version::FullString()).Info();

  // Daemonize if requested (must be done before opening files/sockets)
  auto daemon_result = DaemonizeIfRequested();
  if (!daemon_result) {
    mygram::utils::StructuredLog()
        .Event("application_error")
        .Field("type", "daemonization_failed")
        .Field("phase", "startup")
        .Field("error", daemon_result.error().to_string())
        .Error();
    return kExitFailure;
  }

  // Verify dump directory permissions
  auto dump_check = VerifyDumpDirectory();
  if (!dump_check) {
    mygram::utils::StructuredLog()
        .Event("application_error")
        .Field("type", "dump_directory_verification_failed")
        .Field("phase", "startup")
        .Field("error", dump_check.error().to_string())
        .Error();
    return kExitFailure;
  }

  // Initialize components
  auto init_result = Initialize();
  if (!init_result) {
    if (IsGracefulStartupCancellation(init_result.error().error, SignalManager::IsShutdownRequested())) {
      mygram::utils::StructuredLog()
          .Event("application_startup_cancelled")
          .Field("phase", "initialization")
          .Field("reason", "shutdown_requested")
          .Info();
      return 0;
    }
    mygram::utils::StructuredLog()
        .Event("application_error")
        .Field("type", "initialization_failed")
        .Field("phase", "startup")
        .Field("error", init_result.error().error.to_string())
        .Error();
    return ExitStatusFor(init_result.error().kind);
  }

  // Start servers
  auto start_result = Start();
  if (!start_result) {
    if (IsGracefulStartupCancellation(start_result.error().error, SignalManager::IsShutdownRequested())) {
      mygram::utils::StructuredLog()
          .Event("application_startup_cancelled")
          .Field("phase", "server_startup")
          .Field("reason", "shutdown_requested")
          .Info();
      return 0;
    }
    mygram::utils::StructuredLog()
        .Event("application_error")
        .Field("type", "server_startup_failed")
        .Field("phase", "startup")
        .Field("error", start_result.error().error.to_string())
        .Error();
    return ExitStatusFor(start_result.error().kind);
  }

  // Run main loop (blocks until shutdown signal)
  RunMainLoop();

  // Graceful shutdown
  auto stop_result = Stop();
  if (!stop_result) {
    mygram::utils::StructuredLog()
        .Event("application_error")
        .Field("type", "shutdown_incomplete")
        .Field("phase", "shutdown")
        .Field("error", stop_result.error().to_string())
        .Error();
    return kExitFailure;
  }

  mygram::utils::StructuredLog().Event("application_stopped").Info();
  return 0;
}

mygram::utils::Expected<void, StartupFailure> Application::Initialize() {
  if (initialized_) {
    return MakeStartupFailure(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Application already initialized"),
        StartupFailureKind::kRuntime);
  }

  // Setup signal handlers
  auto signal_mgr = SignalManager::Create();
  if (!signal_mgr) {
    return MakeStartupFailure(signal_mgr.error(), StartupFailureKind::kRuntime);
  }
  signal_manager_ = std::move(*signal_mgr);

  // Initialize server orchestrator
  // Dependencies contains references, so C++17 requires construction in the
  // declaration order shown in ServerOrchestrator::Dependencies.
  const auto& config = config_manager_->GetConfig();
  ServerOrchestrator::Dependencies deps{config, *signal_manager_, config.dump.dir};

  auto orchestrator = ServerOrchestrator::Create(deps);
  if (!orchestrator) {
    return MakeStartupFailure(orchestrator.error(), StartupFailureKind::kRuntime);
  }
  server_orchestrator_ = std::move(*orchestrator);

  // Initialize server components (tables, MySQL, servers)
  auto init_result = server_orchestrator_->Initialize();
  if (!init_result) {
    return init_result;
  }

  initialized_ = true;
  return {};
}

mygram::utils::Expected<void, StartupFailure> Application::Start() {
  if (!initialized_) {
    return MakeStartupFailure(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Cannot start: not initialized"),
        StartupFailureKind::kRuntime);
  }

  if (started_) {
    return MakeStartupFailure(mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Already started"),
                              StartupFailureKind::kRuntime);
  }

  // Start servers
  auto start_result = server_orchestrator_->Start();
  if (!start_result) {
    return start_result;
  }

  started_ = true;
  return {};
}

void Application::RunMainLoop() {
  mygram::utils::StructuredLog().Event("main_loop_entered").Debug();

  while (!signal_manager_->IsShutdownRequested()) {
    // Check for log rotation signal (SIGUSR1)
    if (signal_manager_->ConsumeLogReopenRequest()) {
      auto reopen_result = config_manager_->ReopenLogFile();
      if (!reopen_result) {
        // The previous file is still open; a daemon's stderr is /dev/null.
        mygram::utils::StructuredLog()
            .Event("log_file_reopen_failed")
            .Field("action", "logging_to_previous_file")
            .FieldError(reopen_result.error())
            .Error();
        std::cerr << "Failed to reopen log file: " << reopen_result.error().to_string() << '\n';
      }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(kShutdownCheckIntervalMs));
  }

  mygram::utils::StructuredLog().Event("shutdown_requested").Debug();
}

mygram::utils::Expected<void, mygram::utils::Error> Application::Stop() {
  if (!started_) {
    return {};  // Nothing to stop
  }

  mygram::utils::Expected<void, mygram::utils::Error> stop_result;

  // Stop server orchestrator (stops all servers in reverse order)
  if (server_orchestrator_) {
    stop_result = server_orchestrator_->Stop();
  }

  started_ = false;
  return stop_result;
}

int Application::HandleSpecialModes() {
  // Help, version, and surface printing are handled in Create()
  if (args_.show_help || args_.show_version || args_.show_surface) {
    return 0;  // Success exit
  }

  // Config test mode
  if (args_.config_test_mode) {
    return HandleConfigTestMode();
  }

  return -1;  // Not a special mode, continue normal execution
}

int Application::HandleConfigTestMode() {
  auto config_test = config_manager_->PrintConfigTest();
  if (!config_test) {
    return kExitConfig;
  }
  if (!args_.check_source_mode) {
    return 0;
  }
#ifdef USE_MYSQL
  return RunSourceCheck(config_manager_->GetConfig());
#else
  std::cout << "Source check skipped: this build does not connect to MySQL\n";
  return 0;
#endif
}

mygram::utils::Expected<void, mygram::utils::Error> Application::CheckRootPrivilege() {  // static
#ifndef _WIN32
  if (getuid() == 0 || geteuid() == 0) {
    std::cerr << "ERROR: Running MygramDB as root is not allowed for security reasons.\n";
    std::cerr << "Please run as a non-privileged user.\n";
    std::cerr << "\n";
    std::cerr << "Recommended approaches:\n";
    std::cerr << "  - systemd: Use User= and Group= directives in service file\n";
    std::cerr << "  - Docker: Use USER directive in Dockerfile (already configured)\n";
    std::cerr << "  - Manual: Run as a dedicated user (e.g., 'sudo -u mygramdb mygramdb -c config.yaml')\n";
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kPermissionDenied, "Running as root is not allowed"));
  }
#endif
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> Application::VerifyDumpDirectory() {
  const std::string& dump_dir = config_manager_->GetConfig().dump.dir;

  try {
    std::filesystem::path dump_path(dump_dir);

    // SECURITY: Reject traversal before create_directories(). Canonical checks
    // after creation are too late because the path may already have escaped.
    if (HasParentDirectoryComponent(dump_path)) {
      return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
          mygram::utils::ErrorCode::kPermissionDenied,
          "Dump directory path contains '..' component before creation: " + dump_path.string()));
    }

    // Create directory if it doesn't exist
    if (!std::filesystem::exists(dump_path)) {
      mygram::utils::StructuredLog()
          .Event("dump_directory_creating")
          .Field(server::log_fields::kFieldFilepath, dump_dir)
          .Info();
      std::filesystem::create_directories(dump_path);
    }

    // SECURITY: Reject paths containing ".." components to prevent directory traversal attacks.
    // Use weakly_canonical to resolve symlinks without requiring the path to exist,
    // then check the normalized form for any remaining ".." components.
    std::filesystem::path canonical_dump = std::filesystem::weakly_canonical(dump_path);
    std::filesystem::path normalized = canonical_dump.lexically_normal();

    for (const auto& component : normalized) {
      if (component == "..") {
        return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
            mygram::utils::ErrorCode::kPermissionDenied,
            "Dump directory path contains '..' component after normalization: " + normalized.string()));
      }
    }

    // Check if directory is writable by attempting to create a test file
    std::filesystem::path test_file = dump_path / ".write_test";
    std::ofstream test_stream(test_file);
    if (!test_stream.is_open()) {
      return mygram::utils::MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kPermissionDenied,
                                                                    "Dump directory is not writable: " + dump_dir));
    }
    test_stream.close();
    std::filesystem::remove(test_file);

    mygram::utils::StructuredLog()
        .Event("dump_directory_verified")
        .Field(server::log_fields::kFieldFilepath, dump_dir)
        .Field("canonical_path", canonical_dump.string())
        .Debug();
  } catch (const std::exception& e) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kIOError, "Failed to verify dump directory: " + std::string(e.what())));
  }

  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> Application::DaemonizeIfRequested() const {
  if (!args_.daemon_mode) {
    return {};  // Not requested, nothing to do
  }

  mygram::utils::StructuredLog().Event("process_daemonizing").Info();
  if (!mygram::utils::Daemonize()) {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Failed to daemonize process"));
  }

  // Note: After daemonization, stdout/stderr are redirected to /dev/null
  // All output must go through spdlog to be visible (configure file logging if needed)
  return {};
}

}  // namespace mygramdb::app
