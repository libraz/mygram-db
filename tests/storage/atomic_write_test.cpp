/**
 * @file atomic_write_test.cpp
 * @brief Tests for atomic write (temp file + rename) strategy
 *
 * Verifies that dump writes use atomic temp-file-then-rename strategy
 * to prevent file corruption during crashes.
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <thread>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "storage/document_store.h"
#include "storage/dump_format_v1.h"

using namespace mygramdb::storage;
using namespace mygramdb::storage::dump_v1;

namespace fs = std::filesystem;

class AtomicWriteTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create test directory
    // One directory per process, so two runs on one host do not remove each other's files.
    test_dir_ = "/tmp/mygram_atomic_write_test_" + std::to_string(::getpid());
    fs::create_directories(test_dir_);

    // Create test data
    index_ = std::make_unique<mygramdb::index::Index>(2);
    doc_store_ = std::make_unique<DocumentStore>();

    // Add some test documents
    for (int i = 0; i < 100; ++i) {
      std::string pk = "pk" + std::to_string(i);
      FilterMap filters;
      filters["status"] = static_cast<int64_t>(i % 10);
      ASSERT_TRUE(doc_store_->AddDocument(pk, filters).has_value());
    }
  }

  void TearDown() override {
    // Clean up test directory
    std::error_code ec;
    fs::remove_all(test_dir_, ec);
  }

  std::vector<std::string> DirectoryEntries() const {
    std::vector<std::string> names;
    for (const auto& entry : fs::directory_iterator(test_dir_)) {
      names.push_back(entry.path().filename().string());
    }
    return names;
  }

  std::string test_dir_;
  std::unique_ptr<mygramdb::index::Index> index_;
  std::unique_ptr<DocumentStore> doc_store_;
};

/**
 * @test Verify that successful write produces a valid file
 */
TEST_F(AtomicWriteTest, SuccessfulWriteProducesValidFile) {
  std::string dump_path = test_dir_ + "/test.dmp";
  std::string gtid = "test-gtid-12345";

  mygramdb::config::Config config;
  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> table_contexts;
  table_contexts["test_table"] = {index_.get(), doc_store_.get()};

  // Write dump
  auto result = WriteDumpV1(dump_path, gtid, config, table_contexts);
  ASSERT_TRUE(result.has_value()) << "Write should succeed";

  // Verify file exists and is valid
  EXPECT_TRUE(fs::exists(dump_path)) << "Dump file should exist";

  // Verify integrity
  dump_format::IntegrityError integrity_error;
  auto verify_result = VerifyDumpIntegrity(dump_path, integrity_error);
  EXPECT_TRUE(verify_result.has_value()) << "Integrity check should pass: " << integrity_error.message;
}

/**
 * @test Verify that no temp file remains after successful write
 */
TEST_F(AtomicWriteTest, NoTempFileAfterSuccessfulWrite) {
  std::string dump_path = test_dir_ + "/test.dmp";
  std::string gtid = "test-gtid-12345";

  mygramdb::config::Config config;
  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> table_contexts;
  table_contexts["test_table"] = {index_.get(), doc_store_.get()};

  // Write dump
  auto result = WriteDumpV1(dump_path, gtid, config, table_contexts);
  ASSERT_TRUE(result.has_value()) << "Write should succeed";

  // The temp file's name is not predictable, so nothing but the dump may be there.
  EXPECT_EQ(DirectoryEntries(), std::vector<std::string>{"test.dmp"});
}

/**
 * @test Verify that a write that fails leaves the existing file as it was
 */
TEST_F(AtomicWriteTest, ExistingFilePreservedOnFailure) {
  const std::string dump_path = test_dir_ + "/test.dmp";
  const auto content = [&dump_path] {
    std::ifstream file(dump_path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(file), {});
  };

  mygramdb::config::Config config;
  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> table_contexts;
  table_contexts["test_table"] = {index_.get(), doc_store_.get()};
  ASSERT_TRUE(WriteDumpV1(dump_path, "gtid-version-1", config, table_contexts).has_value());
  const std::string original = content();
  ASSERT_FALSE(original.empty());

  // No temp file can be created beside the dump.
  fs::permissions(test_dir_, fs::perms::owner_read | fs::perms::owner_exec);
  const auto result = WriteDumpV1(dump_path, "gtid-version-2", config, table_contexts);
  fs::permissions(test_dir_, fs::perms::owner_all);

  EXPECT_FALSE(result.has_value());
  EXPECT_TRUE(content() == original);
  EXPECT_EQ(DirectoryEntries(), std::vector<std::string>{"test.dmp"});
}

/**
 * @test Verify that a second write to the same path replaces the first dump
 */
TEST_F(AtomicWriteTest, SecondWriteReplacesTheExistingFile) {
  std::string dump_path = test_dir_ + "/test.dmp";
  std::string gtid_v1 = "gtid-version-1";
  std::string gtid_v2 = "gtid-version-2";

  mygramdb::config::Config config;
  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> table_contexts;
  table_contexts["test_table"] = {index_.get(), doc_store_.get()};

  // Write initial dump (version 1)
  auto result = WriteDumpV1(dump_path, gtid_v1, config, table_contexts);
  ASSERT_TRUE(result.has_value()) << "Initial write should succeed";

  // Record file size
  auto original_size = fs::file_size(dump_path);
  EXPECT_GT(original_size, 0) << "Original file should have content";

  // Write another dump (version 2) to the same path
  // This should atomically replace the original
  auto result2 = WriteDumpV1(dump_path, gtid_v2, config, table_contexts);
  ASSERT_TRUE(result2.has_value()) << "Second write should succeed";

  // Verify file still exists and is valid
  EXPECT_TRUE(fs::exists(dump_path)) << "Dump file should still exist";

  dump_format::IntegrityError integrity_error;
  auto verify_result = VerifyDumpIntegrity(dump_path, integrity_error);
  EXPECT_TRUE(verify_result.has_value()) << "Integrity check should pass";

  // Verify GTID was updated to version 2
  std::string loaded_gtid;
  mygramdb::config::Config loaded_config;
  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> loaded_contexts;

  auto new_index = std::make_unique<mygramdb::index::Index>(2);
  auto new_doc_store = std::make_unique<DocumentStore>();
  loaded_contexts["test_table"] = {new_index.get(), new_doc_store.get()};

  auto read_result = ReadDumpV1(dump_path, loaded_gtid, loaded_config, loaded_contexts);
  ASSERT_TRUE(read_result.has_value()) << "Read should succeed";
  EXPECT_EQ(loaded_gtid, gtid_v2) << "GTID should be version 2";
}

/**
 * @test Verify concurrent writes don't corrupt the file
 *
 * Multiple writers should either succeed completely or fail completely,
 * never leaving a corrupted file.
 */
TEST_F(AtomicWriteTest, ConcurrentWritesSafe) {
  std::string dump_path = test_dir_ + "/concurrent.dmp";
  mygramdb::config::Config config;

  const int num_threads = 10;
  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};
  std::atomic<int> failure_count{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&, t]() {
      // Each thread creates its own data
      auto thread_index = std::make_unique<mygramdb::index::Index>(2);
      auto thread_doc_store = std::make_unique<DocumentStore>();

      for (int i = 0; i < 10; ++i) {
        std::string pk = "t" + std::to_string(t) + "_pk" + std::to_string(i);
        EXPECT_TRUE(thread_doc_store->AddDocument(pk).has_value());
      }

      std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> contexts;
      contexts["test_table"] = {thread_index.get(), thread_doc_store.get()};

      std::string gtid = "gtid-thread-" + std::to_string(t);

      auto result = WriteDumpV1(dump_path, gtid, config, contexts);
      if (result.has_value()) {
        success_count++;
      } else {
        failure_count++;
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // At least one write should succeed
  EXPECT_GT(success_count.load(), 0) << "At least one write should succeed";

  // Verify final file is valid
  if (fs::exists(dump_path)) {
    dump_format::IntegrityError integrity_error;
    auto verify_result = VerifyDumpIntegrity(dump_path, integrity_error);
    EXPECT_TRUE(verify_result.has_value()) << "Final file should be valid: " << integrity_error.message;
  }
}

/**
 * @test Verify write to read-only directory fails gracefully
 */
TEST_F(AtomicWriteTest, WriteToReadOnlyDirectoryFails) {
  std::string readonly_dir = test_dir_ + "/readonly";
  fs::create_directories(readonly_dir);

  // Make directory read-only
  fs::permissions(readonly_dir, fs::perms::owner_read | fs::perms::owner_exec);

  std::string dump_path = readonly_dir + "/test.dmp";
  std::string gtid = "test-gtid";

  mygramdb::config::Config config;
  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> table_contexts;
  table_contexts["test_table"] = {index_.get(), doc_store_.get()};

  auto result = WriteDumpV1(dump_path, gtid, config, table_contexts);
  EXPECT_FALSE(result.has_value()) << "Write to read-only directory should fail";

  // Restore permissions for cleanup
  fs::permissions(readonly_dir, fs::perms::owner_all);
}

/**
 * @test Verify fsync is called before rename (data durability)
 *
 * This test verifies the write order:
 * 1. Write to temp file
 * 2. fsync temp file
 * 3. Rename to final path
 *
 * We can't directly test fsync, but we can verify the file is complete
 * and matches expected checksum after write.
 */
TEST_F(AtomicWriteTest, DataDurabilityCheck) {
  std::string dump_path = test_dir_ + "/durability.dmp";
  std::string gtid = "test-gtid-durability";

  mygramdb::config::Config config;
  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> table_contexts;
  table_contexts["test_table"] = {index_.get(), doc_store_.get()};

  // Write dump
  auto result = WriteDumpV1(dump_path, gtid, config, table_contexts);
  ASSERT_TRUE(result.has_value()) << "Write should succeed";

  // Verify file integrity (CRC check)
  dump_format::IntegrityError integrity_error;
  auto verify_result = VerifyDumpIntegrity(dump_path, integrity_error);
  ASSERT_TRUE(verify_result.has_value()) << "Integrity check should pass";

  // Read back and verify data
  std::string loaded_gtid;
  mygramdb::config::Config loaded_config;

  auto new_index = std::make_unique<mygramdb::index::Index>(2);
  auto new_doc_store = std::make_unique<DocumentStore>();

  std::unordered_map<std::string, std::pair<mygramdb::index::Index*, DocumentStore*>> loaded_contexts;
  loaded_contexts["test_table"] = {new_index.get(), new_doc_store.get()};

  auto read_result = ReadDumpV1(dump_path, loaded_gtid, loaded_config, loaded_contexts);
  ASSERT_TRUE(read_result.has_value()) << "Read should succeed";

  EXPECT_EQ(loaded_gtid, gtid) << "GTID should match";
  EXPECT_EQ(new_doc_store->Size(), 100) << "Document count should match";
}
