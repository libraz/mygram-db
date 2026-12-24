/**
 * @file dump_restore_cancellation_test.cpp
 * @brief Giving up a restore that is no longer wanted, in both dump containers, and a save.
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <unordered_map>
#include <utility>

#include "config/config.h"
#include "index/index.h"
#include "storage/document_store.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"
#include "utils/error.h"

namespace mygramdb::storage {
namespace {

using ContextMap = std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>;

struct Tables {
  index::Index first_index;
  DocumentStore first_store;
  index::Index second_index;
  DocumentStore second_store;

  ContextMap Contexts() {
    return {{"first", {&first_index, &first_store}}, {"second", {&second_index, &second_store}}};
  }

  void Fill(const std::string& primary_key, const std::string& text) {
    ASSERT_TRUE(first_index.AddDocument(1, text));
    ASSERT_TRUE(first_store.AddDocument(primary_key));
    ASSERT_TRUE(second_index.AddDocument(1, text));
    ASSERT_TRUE(second_store.AddDocument(primary_key));
  }
};

/// Parameter: whether the container is V1.
class DumpRestoreCancellationTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    path_ = (std::filesystem::temp_directory_path() /
             ("restore_cancellation_" + std::to_string(getpid()) + (GetParam() ? "_v1.dmp" : "_v2.dmp")))
                .string();
    for (const char* name : {"first", "second"}) {
      config::TableConfig table;
      table.name = name;
      config_.tables.push_back(table);
    }
    Tables source;
    source.Fill("dumped", "dumped text");
    auto contexts = source.Contexts();
    ASSERT_TRUE(GetParam() ? dump_v1::WriteDumpV1(path_, "dumped-gtid", config_, contexts)
                           : dump_v2::WriteDump(path_, "dumped-gtid", config_, contexts));
  }

  void TearDown() override { std::filesystem::remove(path_); }

  std::string path_;
  config::Config config_;
};

TEST_P(DumpRestoreCancellationTest, StopsAtEveryCheckWithoutTouchingLiveTables) {
  int checks = 0;
  {
    Tables live;
    auto contexts = live.Contexts();
    std::string gtid;
    config::Config loaded_config;
    const auto result =
        dump_v2::ReadDump(path_, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, {}, nullptr, [&checks] {
          ++checks;
          return false;
        });
    ASSERT_TRUE(result.has_value()) << result.error().message();
    EXPECT_EQ(gtid, "dumped-gtid");
    EXPECT_TRUE(live.first_store.GetDocId("dumped").has_value());
    EXPECT_TRUE(live.second_store.GetDocId("dumped").has_value());
  }
  // Before each table, between its index and its documents, and before the swap.
  EXPECT_GE(checks, 5);

  for (int stop_at = 1; stop_at <= checks; ++stop_at) {
    SCOPED_TRACE(::testing::Message() << "check " << stop_at << " of " << checks);
    Tables live;
    live.Fill("live", "live text");
    auto contexts = live.Contexts();
    std::string gtid = "live-gtid";
    config::Config loaded_config;
    bool validated = false;
    int seen = 0;
    const auto result = dump_v2::ReadDump(
        path_, gtid, loaded_config, contexts, nullptr, nullptr, nullptr,
        [&validated](const config::Config&) -> mygram::utils::Expected<void, mygram::utils::Error> {
          validated = true;
          return {};
        },
        {}, nullptr, [&seen, stop_at] { return ++seen == stop_at; });

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kCancelled);
    EXPECT_FALSE(validated) << "a cancelled restore must stop before the caller prepares for the swap";
    EXPECT_EQ(gtid, "live-gtid");
    EXPECT_TRUE(loaded_config.tables.empty());
    for (const auto* store : {&live.first_store, &live.second_store}) {
      EXPECT_EQ(store->Size(), 1U);
      EXPECT_TRUE(store->GetDocId("live").has_value());
    }
    EXPECT_EQ(live.first_index.Count("li"), 1U);
    EXPECT_EQ(live.second_index.Count("li"), 1U);
  }
}

TEST_P(DumpRestoreCancellationTest, InstallCallbackRunsOnceAfterValidationWithTheLiveTablesStillInPlace) {
  Tables live;
  live.Fill("live", "live text");
  auto contexts = live.Contexts();
  std::string gtid;
  config::Config loaded_config;
  bool accept = false;
  bool validated = false;
  int installs = 0;
  const auto read = [&] {
    return dump_v2::ReadDump(
        path_, gtid, loaded_config, contexts, nullptr, nullptr, nullptr,
        [&](const config::Config&) -> mygram::utils::Expected<void, mygram::utils::Error> {
          validated = true;
          if (!accept) {
            return mygram::utils::MakeUnexpected(
                mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageVersionMismatch, "refused"));
          }
          return {};
        },
        {}, nullptr, {},
        [&] {
          ++installs;
          EXPECT_TRUE(validated);
          EXPECT_TRUE(live.first_store.GetDocId("live").has_value());
          EXPECT_TRUE(live.second_store.GetDocId("live").has_value());
        });
  };
  EXPECT_FALSE(read().has_value());
  EXPECT_EQ(installs, 0) << "a refused dump must not reach the install step";

  accept = true;
  ASSERT_TRUE(read().has_value());
  EXPECT_EQ(installs, 1);
  EXPECT_TRUE(live.first_store.GetDocId("dumped").has_value());
}

TEST(DumpSaveCancellationTest, StopsAtEveryCheckAndKeepsThePreviousDump) {
  const auto directory = std::filesystem::temp_directory_path() / ("save_cancellation_" + std::to_string(getpid()));
  std::filesystem::create_directories(directory);
  const std::string path = (directory / "kept.dmp").string();
  const auto read_file = [&path] {
    std::ifstream file(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(file), {});
  };

  Tables tables;
  tables.Fill("before", "before text");
  const auto contexts = tables.Contexts();
  const config::Config config;
  ASSERT_TRUE(dump_v2::WriteDump(path, "old-gtid", config, contexts));
  const std::string previous = read_file();
  // Larger than the write buffer, so that a save is also cancelled inside a payload.
  for (uint32_t doc = 2; doc < 400; ++doc) {
    ASSERT_TRUE(tables.first_index.AddDocument(doc, "text " + std::to_string(doc)));
    ASSERT_TRUE(tables.first_store.AddDocument("a primary key of some length " + std::to_string(doc)));
  }

  int stop_at = 1;
  for (;; ++stop_at) {
    SCOPED_TRACE(::testing::Message() << "check " << stop_at);
    int checks = 0;
    const auto result = dump_v2::WriteDump(path, "new-gtid", config, contexts, nullptr, nullptr, {}, {}, {},
                                           [&checks, stop_at] { return ++checks >= stop_at; });
    if (result.has_value()) {
      EXPECT_LT(checks, stop_at) << "a save that was cancelled replaced the dump";
      break;
    }
    ASSERT_EQ(result.error().code(), mygram::utils::ErrorCode::kCancelled) << result.error().message();
    ASSERT_EQ(read_file(), previous);
    ASSERT_EQ(std::distance(std::filesystem::directory_iterator(directory), {}), 1) << "a temporary file remains";
  }
  EXPECT_GT(stop_at, 10);
  EXPECT_NE(read_file(), previous);
  std::filesystem::remove_all(directory);
}

INSTANTIATE_TEST_SUITE_P(Containers, DumpRestoreCancellationTest, ::testing::Bool(),
                         [](const auto& info) { return info.param ? "V1" : "V2"; });

}  // namespace
}  // namespace mygramdb::storage
