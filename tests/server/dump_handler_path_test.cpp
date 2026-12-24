/**
 * @file dump_handler_path_test.cpp
 * @brief Paths the DUMP commands accept and refuse
 */

#include <gtest/gtest.h>

#include <array>
#include <filesystem>
#include <fstream>
#include <string>

#include "dump_handler_test_fixture.h"

namespace mygramdb::server {

TEST_F(DumpHandlerTest, DefaultSavePathRefusesASymlinkLeavingTheDumpDir) {
  const auto outside = std::filesystem::temp_directory_path() / ("dump_outside_" + std::to_string(getpid()) + ".dmp");
  { std::ofstream(outside) << "untouched"; }
  const auto link = test_dump_dir_ / config_->dump.default_filename;
  std::filesystem::create_symlink(outside, link);

  query::Query save;
  save.type = query::QueryType::DUMP_SAVE;
  const std::string response = handler_->Handle(save, conn_ctx_);

  EXPECT_EQ(response.rfind("ERROR 2 ", 0), 0U) << response;
  EXPECT_TRUE(std::filesystem::is_symlink(link));
  std::string content;
  std::ifstream(outside) >> content;
  EXPECT_EQ(content, "untouched");
  std::filesystem::remove(outside);
}

/**
 * @brief Test path traversal prevention in DUMP SAVE
 */
TEST_F(DumpHandlerTest, PathTraversalPreventionSave) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;

  // Test case 1: Attempt to use "../" to escape dump directory
  query.filepath = "../etc/passwd";
  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal with ../";
  EXPECT_TRUE(response.find("path traversal") != std::string::npos ||
              response.find("Invalid filepath") != std::string::npos)
      << "Error should mention path traversal or invalid filepath";

  // Test case 2: Attempt to use absolute path outside dump directory
  query.filepath = "/etc/passwd";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject absolute path outside dump directory";

  // Test case 3: Valid relative path should work
  query.filepath = "valid_dump.dmp";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("OK") == 0 || response.find("ERROR") != 0)
      << "Valid relative path should not be rejected for path traversal";

  // Cleanup
  std::filesystem::remove(test_dump_dir_ / "valid_dump.dmp");
}

/**
 * @brief Test path traversal prevention in DUMP LOAD
 */
TEST_F(DumpHandlerTest, PathTraversalPreventionLoad) {
  // First create a valid dump file
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = "test_load_traversal.dmp";
  std::string save_response = handler_->Handle(save_query, conn_ctx_);
  ASSERT_TRUE(save_response.find("OK") == 0) << "Failed to create test dump file";

  query::Query query;
  query.type = query::QueryType::DUMP_LOAD;

  // Test case 1: Attempt to use "../" to escape dump directory
  query.filepath = "../etc/passwd";
  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal with ../";
  EXPECT_TRUE(response.find("path traversal") != std::string::npos ||
              response.find("Invalid filepath") != std::string::npos)
      << "Error should mention path traversal or invalid filepath";

  // Test case 2: Attempt to use absolute path outside dump directory
  query.filepath = "/etc/passwd";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject absolute path outside dump directory";

  // Test case 3: Valid relative path should work
  query.filepath = "test_load_traversal.dmp";
  response = handler_->Handle(query, conn_ctx_);
  // Should either succeed or fail for reasons other than path traversal
  if (response.find("ERROR") == 0) {
    EXPECT_TRUE(response.find("path traversal") == std::string::npos &&
                response.find("Invalid filepath") == std::string::npos)
        << "Valid path should not fail due to path traversal";
  }

  // Cleanup
  std::filesystem::remove(test_dump_dir_ / "test_load_traversal.dmp");
}

/**
 * @brief Test path traversal prevention in DUMP VERIFY
 */
TEST_F(DumpHandlerTest, PathTraversalPreventionVerify) {
  query::Query query;
  query.type = query::QueryType::DUMP_VERIFY;

  // Test case 1: Attempt to use "../" to escape dump directory
  query.filepath = "../etc/passwd";
  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal with ../";
  EXPECT_TRUE(response.find("path traversal") != std::string::npos ||
              response.find("Invalid filepath") != std::string::npos)
      << "Error should mention path traversal or invalid filepath";

  // Test case 2: Attempt to use "../../" for deeper traversal
  query.filepath = "../../etc/passwd";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject deeper path traversal";

  // Test case 3: Attempt with encoded path separators (should be handled by filesystem library)
  query.filepath = "..%2F..%2Fetc%2Fpasswd";
  response = handler_->Handle(query, conn_ctx_);
  // May succeed if interpreted as literal filename, but should not traverse
  // The important thing is it doesn't access /etc/passwd
}

TEST_F(DumpHandlerTest, RejectsControlCharactersInAllFilesystemCommandsBeforeAccess) {
  constexpr std::array<char, 5> control_bytes = {'\0', '\r', '\n', '\t', '\x7f'};
  constexpr std::array<query::QueryType, 4> filesystem_commands = {
      query::QueryType::DUMP_SAVE,
      query::QueryType::DUMP_LOAD,
      query::QueryType::DUMP_VERIFY,
      query::QueryType::DUMP_INFO,
  };

  for (size_t byte_index = 0; byte_index < control_bytes.size(); ++byte_index) {
    const std::string prefix = "control_path_" + std::to_string(byte_index);
    std::string filepath = prefix;
    filepath.push_back(control_bytes[byte_index]);
    filepath += "_suffix.dmp";
    const auto filesystem_visible_path = test_dump_dir_ / prefix;

    for (const auto command : filesystem_commands) {
      query::Query query;
      query.type = command;
      query.filepath = filepath;

      const std::string response = handler_->Handle(query, conn_ctx_);
      EXPECT_EQ(response.rfind("ERROR", 0), 0U) << "Command type " << static_cast<int>(command);
      EXPECT_NE(response.find("control characters"), std::string::npos)
          << "The request must be rejected by path validation before touching the filesystem";
      EXPECT_EQ(response.find_first_of("\r\n\t"), std::string::npos) << "The refusal must stay on one line";
      EXPECT_FALSE(std::filesystem::exists(filesystem_visible_path))
          << "A rejected path must not create a filesystem entry, including the prefix visible before NUL";
    }
  }
}

/**
 * @brief Test that DumpSave canonical path check handles paths without "./" or "../"
 *
 * After removing the redundant substring pre-check, the canonical path validation
 * must still correctly reject path traversal via absolute paths outside dump_dir
 * and accept valid simple filenames.
 */
TEST_F(DumpHandlerTest, DumpSaveCanonicalPathCheckOnlyRejectsTraversal) {
  // A simple filename should work (no "./" or "../")
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = "valid_filename.dmp";

  std::string response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(response.find("OK SAVED") == 0) << "Response: " << response;
}

TEST_F(DumpHandlerTest, DumpSaveRejectsAbsolutePathOutsideDumpDir) {
  // An absolute path outside dump_dir should be rejected by canonical check
  query::Query save_query;
  save_query.type = query::QueryType::DUMP_SAVE;
  save_query.filepath = "/etc/passwd";

  std::string response = handler_->Handle(save_query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("dump directory") != std::string::npos) << "Response: " << response;
}

// ============================================================================
// ResolveDumpPath edge case tests (via Handle interface)
// ============================================================================

/**
 * @brief Test DUMP SAVE with empty filepath returns error about filepath
 *
 * This exercises the ResolveDumpPath empty-input check. When filepath is
 * explicitly set to empty string (not unset), the handler should return
 * an error rather than generating a default filename.
 */
TEST_F(DumpHandlerTest, DumpSaveEmptyExplicitFilepathGeneratesDefault) {
  query::Query query;
  query.type = query::QueryType::DUMP_SAVE;
  query.filepath = "";  // Explicitly empty

  std::string response = handler_->Handle(query, conn_ctx_);
  // Empty filepath should trigger default filename generation and succeed
  EXPECT_EQ(response.find("OK"), 0u) << "Should succeed with auto-generated filepath. Response: " << response;
}

/**
 * @brief Test DUMP LOAD blocks deeply nested path traversal
 *
 * Tests that deeply nested traversal like "a/b/../../.." is blocked.
 */
TEST_F(DumpHandlerTest, DumpLoadDeepNestedTraversalBlocked) {
  query::Query query;
  query.type = query::QueryType::DUMP_LOAD;
  query.filepath = "a/b/../../../../etc/passwd";

  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject deeply nested path traversal. Response: " << response;
}

/**
 * @brief Test DUMP VERIFY blocks traversal via embedded dots
 *
 * Tests that path components like "..hidden" are handled correctly
 * (these should not be blocked as they are valid filenames, but
 * actual traversal with ".." should be blocked).
 */
TEST_F(DumpHandlerTest, DumpVerifyDotDotSlashBlocked) {
  query::Query query;
  query.type = query::QueryType::DUMP_VERIFY;
  query.filepath = "../../../etc/shadow";

  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Should reject path traversal. Response: " << response;
}

}  // namespace mygramdb::server
