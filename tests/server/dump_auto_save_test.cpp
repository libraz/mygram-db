/**
 * @file dump_auto_save_test.cpp
 * @brief Tests for dump auto-save functionality
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <spdlog/spdlog.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <mutex>
#include <set>
#include <sstream>
#include <string>
#include <thread>

#include "config/config.h"
#include "index/index.h"
#include "server/tcp_server.h"
#include "storage/document_store.h"
#include "utils/atomic_file_writer.h"

using namespace mygramdb::server;
using namespace mygramdb;

namespace {

/**
 * @brief Test fixture for dump auto-save tests
 */
class DumpAutoSaveTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Set log level to error to reduce test noise
    spdlog::set_level(spdlog::level::err);

    // Create unique temporary test directory for parallel test execution
    // Include PID, thread ID, and timestamp to ensure uniqueness
    std::stringstream ss;
    ss << "mygramdb_dump_test_" << getpid() << "_" << std::hash<std::thread::id>{}(std::this_thread::get_id()) << "_"
       << std::chrono::steady_clock::now().time_since_epoch().count();
    test_dir_ = std::filesystem::temp_directory_path() / ss.str();
    std::filesystem::create_directories(test_dir_);

    // Create test table context
    auto index = std::make_unique<index::Index>(2);
    auto doc_store = std::make_unique<storage::DocumentStore>();

    // Add test data
    ASSERT_TRUE(doc_store->AddDocument("test1", {}).has_value());
    ASSERT_TRUE(doc_store->AddDocument("test2", {}).has_value());
    index->AddDocument(1, "hello world");
    index->AddDocument(2, "test data");

    table_context_.name = "test_table";
    table_context_.config.ngram_size = 2;
    table_context_.index = std::move(index);
    table_context_.doc_store = std::move(doc_store);

    table_contexts_["test_table"] = &table_context_;
  }

  void TearDown() override {
    // Clean up test directory
    if (std::filesystem::exists(test_dir_)) {
      std::filesystem::remove_all(test_dir_);
    }

    // Reset log level
    spdlog::set_level(spdlog::level::info);
  }

  std::filesystem::path test_dir_;
  TableContext table_context_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
};

/**
 * @brief Test dump directory creation
 */
TEST_F(DumpAutoSaveTest, DumpDirectoryCreation) {
  std::filesystem::path new_dir = test_dir_ / "new_dump_dir";

  // Directory should not exist initially
  EXPECT_FALSE(std::filesystem::exists(new_dir));

  // Create config with new directory
  config::Config config;
  config.dump.dir = new_dir.string();
  config.dump.interval_sec = 0;  // Disable auto-save

  // Create server (should create directory)
  ServerConfig server_config;
  server_config.port = 0;  // Random port

  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);

  // Start and immediately stop
  EXPECT_TRUE(server.Start());
  EXPECT_TRUE(server.Stop().has_value());

  // Directory should exist but may not have been created by server
  // (main.cpp does the creation, not TcpServer)
}

/**
 * @brief Test dump directory permission check
 */
TEST_F(DumpAutoSaveTest, DumpDirectoryPermission) {
  // Create a read-only directory
  std::filesystem::path readonly_dir = test_dir_ / "readonly";
  std::filesystem::create_directories(readonly_dir);

  // Make directory read-only
  std::filesystem::permissions(readonly_dir, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::replace);

  // Try to create a test file (should fail)
  std::filesystem::path test_file = readonly_dir / ".write_test";
  std::ofstream test_stream(test_file);
  EXPECT_FALSE(test_stream.is_open());

  // Restore permissions for cleanup
  std::filesystem::permissions(readonly_dir, std::filesystem::perms::owner_all, std::filesystem::perm_options::replace);
}

/**
 * @brief Test auto-save disabled
 */
TEST_F(DumpAutoSaveTest, AutoSaveDisabled) {
  config::Config config;
  config.dump.dir = test_dir_.string();
  config.dump.interval_sec = 0;  // Disabled
  config.dump.retain = 3;

  ServerConfig server_config;
  server_config.port = 0;  // Random port

  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);

  EXPECT_TRUE(server.Start());

  // Wait a bit
  std::this_thread::sleep_for(std::chrono::milliseconds(500));

  EXPECT_TRUE(server.Stop().has_value());

  // No auto-saved files should be created
  int auto_file_count = 0;
  for (const auto& entry : std::filesystem::directory_iterator(test_dir_)) {
    if (entry.is_regular_file() && entry.path().filename().string().rfind("auto_", 0) == 0) {
      auto_file_count++;
    }
  }

  EXPECT_EQ(auto_file_count, 0);
}

/**
 * @brief Test auto-save functionality
 */
TEST_F(DumpAutoSaveTest, AutoSaveEnabled) {
  config::Config config;
  config.dump.dir = test_dir_.string();
  config.dump.interval_sec = 1;  // 1 second for fast test
  config.dump.retain = 3;

  ServerConfig server_config;
  server_config.port = 0;  // Random port

  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);

  EXPECT_TRUE(server.Start());

  // Wait for at least one auto-save
  std::this_thread::sleep_for(std::chrono::seconds(2));

  EXPECT_TRUE(server.Stop().has_value());

  // Check that at least one auto-saved file was created
  int auto_file_count = 0;
  std::filesystem::path found_file;

  for (const auto& entry : std::filesystem::directory_iterator(test_dir_)) {
    if (entry.is_regular_file() && entry.path().filename().string().rfind("auto_", 0) == 0 &&
        entry.path().extension() == ".dmp") {
      auto_file_count++;
      found_file = entry.path();
    }
  }

  EXPECT_GE(auto_file_count, 1) << "Expected at least one auto-saved file";

  // Verify file is valid
  if (!found_file.empty()) {
    EXPECT_TRUE(std::filesystem::exists(found_file));
    EXPECT_GT(std::filesystem::file_size(found_file), 0);
  }
}

/**
 * @brief Test dump file cleanup based on retain count
 */
TEST_F(DumpAutoSaveTest, DumpFileCleanup) {
  config::Config config;
  config.dump.dir = test_dir_.string();
  config.dump.interval_sec = 1;  // 1 second for fast test
  config.dump.retain = 2;        // Keep only 2 files

  ServerConfig server_config;
  server_config.port = 0;  // Random port

  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);

  EXPECT_TRUE(server.Start());

  // Wait for multiple auto-saves
  std::this_thread::sleep_for(std::chrono::seconds(4));

  EXPECT_TRUE(server.Stop().has_value());

  // Count auto-saved files
  int auto_file_count = 0;
  for (const auto& entry : std::filesystem::directory_iterator(test_dir_)) {
    if (entry.is_regular_file() && entry.path().filename().string().rfind("auto_", 0) == 0 &&
        entry.path().extension() == ".dmp") {
      auto_file_count++;
    }
  }

  // Should have at most 'retain' files
  EXPECT_LE(auto_file_count, config.dump.retain) << "Expected at most " << config.dump.retain << " files";
}

/**
 * @brief Test manual dumps are not affected by cleanup
 */
TEST_F(DumpAutoSaveTest, ManualDumpsNotAffected) {
  config::Config config;
  config.dump.dir = test_dir_.string();
  config.dump.interval_sec = 1;  // 1 second for fast test
  config.dump.retain = 1;        // Keep only 1 auto-saved file

  // Create manual dump files (without "auto_" prefix)
  std::filesystem::path manual_file1 = test_dir_ / "manual_backup_20231201.dmp";
  std::filesystem::path manual_file2 = test_dir_ / config.dump.default_filename;

  std::ofstream(manual_file1) << "manual dump 1";
  std::ofstream(manual_file2) << "manual dump 2";

  ServerConfig server_config;
  server_config.port = 0;  // Random port

  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);

  EXPECT_TRUE(server.Start());

  // Wait for multiple auto-saves
  std::this_thread::sleep_for(std::chrono::seconds(3));

  EXPECT_TRUE(server.Stop().has_value());

  // Neither removed nor written over
  const auto contents = [](const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
  };
  EXPECT_EQ(contents(manual_file1), "manual dump 1");
  EXPECT_EQ(contents(manual_file2), "manual dump 2");

  // Count auto-saved files
  int auto_file_count = 0;
  for (const auto& entry : std::filesystem::directory_iterator(test_dir_)) {
    if (entry.is_regular_file() && entry.path().filename().string().rfind("auto_", 0) == 0 &&
        entry.path().extension() == ".dmp") {
      auto_file_count++;
    }
  }

  // Should have at most 'retain' auto-saved files
  EXPECT_GE(auto_file_count, 1);
  EXPECT_LE(auto_file_count, config.dump.retain);
}

/**
 * @brief An interrupted save's temp file is reclaimed at start, also below a symlinked dump directory
 */
TEST_F(DumpAutoSaveTest, StartReclaimsOrphanTempFilesThroughASymlinkedDumpDirectory) {
  const pid_t dead_pid = fork();
  ASSERT_GE(dead_pid, 0);
  if (dead_pid == 0) {
    _exit(0);
  }
  ASSERT_EQ(waitpid(dead_pid, nullptr, 0), dead_pid);

  const auto real_dir = test_dir_ / "real";
  const auto linked_dir = test_dir_ / "linked";
  std::filesystem::create_directory(real_dir);
  std::filesystem::create_directory_symlink(real_dir, linked_dir);

  const std::string temp_name = "backup.dmp.tmp." + std::to_string(dead_pid) + ".1";
  const auto temp_path = real_dir / temp_name;
  const auto marker_path =
      real_dir / (std::string(mygram::utils::kDumpTempOwnerMarkerPrefix) + std::to_string(dead_pid) + ".1");
  std::ofstream(temp_path) << "interrupted";
  std::ofstream(marker_path) << "MYGRAMDB_DUMP_TEMP_OWNER\n1\n"
                             << dead_pid << "\n0\n0\n"
                             << temp_name.size() << "\n"
                             << temp_name;
  std::filesystem::permissions(marker_path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
  const auto old_time = std::filesystem::file_time_type::clock::now() - std::chrono::hours(2);
  std::filesystem::last_write_time(temp_path, old_time);
  std::filesystem::last_write_time(marker_path, old_time);

  config::Config config;
  config.dump.dir = linked_dir.string();
  config.dump.interval_sec = 0;
  ServerConfig server_config;
  server_config.port = 0;
  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);
  ASSERT_TRUE(server.Start());
  EXPECT_TRUE(server.Stop().has_value());

  EXPECT_FALSE(std::filesystem::exists(temp_path));
  EXPECT_FALSE(std::filesystem::exists(marker_path));
}

/**
 * @brief Snapshots are written when dump.dir is a symlink, as DUMP SAVE does
 */
TEST_F(DumpAutoSaveTest, AutoSaveThroughASymlinkedDumpDirectory) {
  const auto real_dir = test_dir_ / "real";
  const auto linked_dir = test_dir_ / "linked";
  std::filesystem::create_directory(real_dir);
  std::filesystem::create_directory_symlink(real_dir, linked_dir);

  config::Config config;
  config.dump.dir = linked_dir.string();
  config.dump.interval_sec = 1;
  config.dump.retain = 3;
  ServerConfig server_config;
  server_config.port = 0;
  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);
  ASSERT_TRUE(server.Start());
  std::this_thread::sleep_for(std::chrono::seconds(2));
  EXPECT_TRUE(server.Stop().has_value());

  EXPECT_FALSE(std::filesystem::is_empty(real_dir));
}

/**
 * @brief Test filename format
 */
TEST_F(DumpAutoSaveTest, FilenameFormat) {
  config::Config config;
  config.dump.dir = test_dir_.string();
  config.dump.interval_sec = 1;  // 1 second for fast test
  config.dump.retain = 5;

  ServerConfig server_config;
  server_config.port = 0;  // Random port

  TcpServer server(server_config, table_contexts_, config.dump.dir, &config, nullptr);

  EXPECT_TRUE(server.Start());

  // Wait for one auto-save
  std::this_thread::sleep_for(std::chrono::seconds(2));

  EXPECT_TRUE(server.Stop().has_value());

  // Check filename format: auto_YYYYMMDD_HHMMSS.dmp
  bool found_valid_filename = false;
  for (const auto& entry : std::filesystem::directory_iterator(test_dir_)) {
    std::string filename = entry.path().filename().string();
    if (filename.rfind("auto_", 0) == 0 && entry.path().extension() == ".dmp") {
      // Extract timestamp part: auto_YYYYMMDD_HHMMSS.dmp
      std::string timestamp = filename.substr(5, 15);  // "YYYYMMDD_HHMMSS"

      // Verify format (should be digits and underscore)
      bool valid_format = timestamp.length() == 15 && timestamp[8] == '_' && std::isdigit(timestamp[0]) &&
                          std::isdigit(timestamp[1]) && std::isdigit(timestamp[2]) && std::isdigit(timestamp[3]);

      if (valid_format) {
        found_valid_filename = true;
        break;
      }
    }
  }

  EXPECT_TRUE(found_valid_filename) << "Expected to find a file with format auto_YYYYMMDD_HHMMSS.dmp";
}

// Test that default filenames with timestamps are unique and thread-safe
TEST_F(DumpAutoSaveTest, DefaultFilenameUniqueness) {
  // This test verifies that localtime_r produces consistent results
  // by generating multiple timestamps in quick succession

  // Get multiple timestamps and format them
  std::vector<std::string> timestamps;
  for (int i = 0; i < 10; ++i) {
    auto now = std::time(nullptr);
    std::tm tm_buf{};
    localtime_r(&now, &tm_buf);

    char buffer[64];
    std::strftime(buffer, sizeof(buffer), "dump_%Y%m%d_%H%M%S.dmp", &tm_buf);
    timestamps.push_back(buffer);

    // Small sleep to potentially get different timestamps
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  // Verify all timestamps were generated successfully (no corruption)
  for (const auto& ts : timestamps) {
    // Should start with dump_ and end with .dmp
    EXPECT_TRUE(ts.rfind("dump_", 0) == 0) << "Timestamp should start with 'dump_': " << ts;
    EXPECT_TRUE(ts.find(".dmp") != std::string::npos) << "Timestamp should contain '.dmp': " << ts;

    // Should have valid format: dump_YYYYMMDD_HHMMSS.dmp
    // Extract the date/time part
    std::string datetime = ts.substr(5, 15);  // "YYYYMMDD_HHMMSS"
    EXPECT_EQ(datetime.length(), 15) << "DateTime part should be 15 chars: " << datetime;
    EXPECT_EQ(datetime[8], '_') << "Character at position 8 should be '_': " << datetime;

    // Verify all other characters are digits
    for (size_t i = 0; i < datetime.length(); ++i) {
      if (i != 8) {  // Skip the underscore
        EXPECT_TRUE(std::isdigit(datetime[i])) << "Character at position " << i << " should be digit in: " << datetime;
      }
    }
  }

  // Note: We don't check for uniqueness here because multiple calls within
  // the same second will produce identical timestamps, which is expected behavior.
  // The important part is that localtime_r doesn't corrupt the data.
}

}  // namespace
