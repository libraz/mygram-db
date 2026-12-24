/**
 * @file search_pipeline_fixture.h
 * @brief Documents, index and synonyms shared by the search pipeline tests
 */

#pragma once

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {

inline std::unique_ptr<query::SynonymDictionary> MakeSynonymDictionary(
    const std::vector<std::vector<std::string>>& groups) {
  static std::atomic<uint64_t> counter{0};
  const auto path = std::filesystem::temp_directory_path() /
                    ("mygramdb_pipeline_synonyms_" + std::to_string(::getpid()) + "_" +
                     std::to_string(counter.fetch_add(1, std::memory_order_relaxed)) + ".tsv");
  std::ofstream output(path);
  for (const auto& group : groups) {
    for (size_t i = 0; i < group.size(); ++i) {
      if (i != 0) {
        output << '\t';
      }
      output << group[i];
    }
    output << '\n';
  }
  output.close();

  auto dictionary = std::make_unique<query::SynonymDictionary>();
  const auto loaded = dictionary->LoadFromFile(path.string(), [](std::string_view term) { return std::string(term); });
  std::error_code remove_error;
  std::filesystem::remove(path, remove_error);
  if (!loaded) {
    return nullptr;
  }
  return dictionary;
}

class SearchPipelineFilterTest : public ::testing::Test {
 protected:
  void SetUp() override {
    doc_store_ = std::make_unique<storage::DocumentStore>();

    // Add documents with various filter types
    // Doc 0: status=1, name="alice", score=85.5
    auto d0 = doc_store_->AddDocument("pk0",
                                      {{"status", storage::FilterValue{int64_t{1}}},
                                       {"name", storage::FilterValue{std::string("alice")}},
                                       {"score", storage::FilterValue{85.5}}},
                                      "alice likes cats");
    ASSERT_TRUE(d0.has_value());
    doc_ids_.push_back(d0.value());

    // Doc 1: status=2, name="bob", score=92.0
    auto d1 = doc_store_->AddDocument("pk1",
                                      {{"status", storage::FilterValue{int64_t{2}}},
                                       {"name", storage::FilterValue{std::string("bob")}},
                                       {"score", storage::FilterValue{92.0}}},
                                      "bob likes dogs");
    ASSERT_TRUE(d1.has_value());
    doc_ids_.push_back(d1.value());

    // Doc 2: status=1, name="charlie", score=78.0
    auto d2 = doc_store_->AddDocument("pk2",
                                      {{"status", storage::FilterValue{int64_t{1}}},
                                       {"name", storage::FilterValue{std::string("charlie")}},
                                       {"score", storage::FilterValue{78.0}}},
                                      "charlie likes cats and dogs");
    ASSERT_TRUE(d2.has_value());
    doc_ids_.push_back(d2.value());

    // Doc 3: no filters (NULL values for all columns)
    auto d3 = doc_store_->AddDocument("pk3", {}, "empty filters document");
    ASSERT_TRUE(d3.has_value());
    doc_ids_.push_back(d3.value());
  }

  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::vector<storage::DocId> doc_ids_;
};

class FullPipelineTest : public ::testing::Test {
 protected:
  void SetUp() override {
    index_ = std::make_unique<index::Index>(2);
    doc_store_ = std::make_unique<storage::DocumentStore>();

    // Add documents
    auto d1 = doc_store_->AddDocument("pk1", {{"status", storage::FilterValue{int64_t{1}}}}, "machine learning basics");
    auto d2 =
        doc_store_->AddDocument("pk2", {{"status", storage::FilterValue{int64_t{1}}}}, "deep learning techniques");
    auto d3 = doc_store_->AddDocument("pk3", {{"status", storage::FilterValue{int64_t{0}}}}, "old article about cats");
    ASSERT_TRUE(d1.has_value());
    ASSERT_TRUE(d2.has_value());
    ASSERT_TRUE(d3.has_value());

    index_->AddDocument(*d1, "machine learning basics");
    index_->AddDocument(*d2, "deep learning techniques");
    index_->AddDocument(*d3, "old article about cats");

    doc_ids_.push_back(*d1);
    doc_ids_.push_back(*d2);
    doc_ids_.push_back(*d3);
  }

  FullPipelineParams MakeParams() {
    FullPipelineParams params;
    params.current_index = index_.get();
    params.current_doc_store = doc_store_.get();
    params.ngram_size = 2;
    params.kanji_ngram_size = 0;
    params.cross_boundary_ngrams = false;
    params.filter_threshold = 1000;
    params.primary_key_column = "id";
    return params;
  }

  std::unique_ptr<index::Index> index_;
  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::vector<storage::DocId> doc_ids_;
};

inline void ExpectShortTermError(const mygram::utils::Expected<FullPipelineOutput, mygram::utils::Error>& output) {
  ASSERT_FALSE(output.has_value());
  EXPECT_EQ(output.error().code(), mygram::utils::ErrorCode::kIndexNotFound);
  EXPECT_NE(output.error().message().find("too short for n-gram search"), std::string::npos);
  EXPECT_NE(output.error().message().find("memory.verify_text controls substring post-filtering only"),
            std::string::npos);
  EXPECT_EQ(output.error().message().find("Set memory.verify_text"), std::string::npos);
}

}  // namespace mygramdb::server::search_pipeline
