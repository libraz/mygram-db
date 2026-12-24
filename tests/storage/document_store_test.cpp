/**
 * @file document_store_test.cpp
 * @brief Unit tests for document store
 */

#include "storage/document_store.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <numeric>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "storage/dump_format_limits.h"
#include "storage/filter_index.h"
#include "utils/string_utils.h"

using namespace mygramdb::storage;

/**
 * @brief Test basic document addition
 */
TEST(DocumentStoreTest, AddDocument) {
  DocumentStore store;

  DocId doc_id = *store.AddDocument("pk1");
  EXPECT_EQ(doc_id, 1);
  EXPECT_EQ(store.Size(), 1);

  // Add another document
  DocId doc_id2 = *store.AddDocument("pk2");
  EXPECT_EQ(doc_id2, 2);
  EXPECT_EQ(store.Size(), 2);
}

/**
 * @brief Test document addition with filters
 */
TEST(DocumentStoreTest, AddDocumentWithFilters) {
  DocumentStore store;

  FilterMap filters;
  filters["status"] = static_cast<int64_t>(1);
  filters["category"] = static_cast<int64_t>(10);
  filters["score"] = 95.5;

  DocId doc_id = *store.AddDocument("pk1", filters);
  EXPECT_EQ(doc_id, 1);

  // Verify filters
  auto status = store.GetFilterValue(doc_id, "status");
  ASSERT_TRUE(status.has_value());
  EXPECT_EQ(std::get<int64_t>(status.value()), 1);

  auto category = store.GetFilterValue(doc_id, "category");
  ASSERT_TRUE(category.has_value());
  EXPECT_EQ(std::get<int64_t>(category.value()), 10);

  auto score = store.GetFilterValue(doc_id, "score");
  ASSERT_TRUE(score.has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(score.value()), 95.5);
}

TEST(DocumentStoreTest, AddDocumentAcceptsFieldsAtTheirLimits) {
  using namespace dump_format_limits::docstore;
  DocumentStore store;
  const std::string primary_key(kMaxPrimaryKeyLength, 'p');
  const std::string filter_name(kMaxFilterNameLength, 'n');
  const std::string filter_value(kMaxFilterStringLength, 'v');
  const std::string normalized(kMaxNormalizedTextLength, 'x');
  const std::string original(kMaxOriginalTextLength, 'o');
  FilterMap filters{{filter_name, filter_value}};

  auto added = store.AddDocument(primary_key, filters, normalized, original);
  ASSERT_TRUE(added.has_value()) << added.error().message();
  auto stored_primary_key = store.GetPrimaryKey(*added);
  ASSERT_TRUE(stored_primary_key.has_value());
  EXPECT_EQ(stored_primary_key->size(), primary_key.size());
  auto stored_filter = store.GetFilterValue(*added, filter_name);
  ASSERT_TRUE(stored_filter.has_value());
  EXPECT_EQ(std::get<std::string>(*stored_filter).size(), filter_value.size());
  auto stored_normalized = store.GetNormalizedText(*added);
  ASSERT_TRUE(stored_normalized.has_value());
  EXPECT_EQ(stored_normalized->size(), normalized.size());
  auto stored_original = store.GetOriginalText(*added);
  ASSERT_TRUE(stored_original.has_value());
  EXPECT_EQ(stored_original->size(), original.size());

  FilterMap max_count;
  max_count.reserve(kMaxFilterCount);
  for (size_t i = 0; i < kMaxFilterCount; ++i) {
    max_count.emplace("f" + std::to_string(i), static_cast<int32_t>(i));
  }
  DocumentStore count_store;
  EXPECT_TRUE(count_store.AddDocument("max-count", max_count));
}

TEST(DocumentStoreTest, AddDocumentRejectsEveryOversizedFieldWithoutMutation) {
  using namespace dump_format_limits::docstore;
  DocumentStore store;

  auto expect_limit_error = [](const auto& result, std::string_view field, size_t actual, size_t limit) {
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
    EXPECT_NE(result.error().message().find(field), std::string::npos) << result.error().message();
    EXPECT_NE(result.error().message().find(std::to_string(actual)), std::string::npos) << result.error().message();
    EXPECT_NE(result.error().message().find(std::to_string(limit)), std::string::npos) << result.error().message();
    EXPECT_LT(result.error().message().size(), 128U) << "the diagnostic must not echo field contents";
  };

  const std::string oversized_primary_key(kMaxPrimaryKeyLength + 1, 'p');
  expect_limit_error(store.AddDocument(oversized_primary_key), "primary_key", oversized_primary_key.size(),
                     kMaxPrimaryKeyLength);
  EXPECT_EQ(store.Size(), 0U);

  FilterMap too_many_filters;
  for (size_t i = 0; i <= kMaxFilterCount; ++i) {
    too_many_filters.emplace("f" + std::to_string(i), static_cast<int32_t>(i));
  }
  expect_limit_error(store.AddDocument("too-many-filters", too_many_filters), "filter_count", kMaxFilterCount + 1,
                     kMaxFilterCount);
  EXPECT_EQ(store.Size(), 0U);

  FilterMap too_long_name{{std::string(kMaxFilterNameLength + 1, 'n'), int32_t{1}}};
  expect_limit_error(store.AddDocument("too-long-name", too_long_name), "filter_name", kMaxFilterNameLength + 1,
                     kMaxFilterNameLength);
  EXPECT_EQ(store.Size(), 0U);

  FilterMap too_long_value{{"category", std::string(kMaxFilterStringLength + 1, 'v')}};
  expect_limit_error(store.AddDocument("too-long-value", too_long_value), "filter_string", kMaxFilterStringLength + 1,
                     kMaxFilterStringLength);
  EXPECT_EQ(store.Size(), 0U);

  const std::string oversized_normalized(kMaxNormalizedTextLength + 1, 'x');
  expect_limit_error(store.AddDocument("too-long-normalized", {}, oversized_normalized), "normalized_text",
                     oversized_normalized.size(), kMaxNormalizedTextLength);
  EXPECT_EQ(store.Size(), 0U);

  const std::string oversized_original(kMaxOriginalTextLength + 1, 'o');
  expect_limit_error(store.AddDocument("too-long-original", {}, {}, oversized_original), "original_text",
                     oversized_original.size(), kMaxOriginalTextLength);
  EXPECT_EQ(store.Size(), 0U);

  auto first_valid = store.AddDocument("valid-after-rejections");
  ASSERT_TRUE(first_valid.has_value());
  EXPECT_EQ(*first_valid, 1U);
}

TEST(DocumentStoreTest, AddDocumentRejectsOversizedTextWhenTextStorageIsDisabled) {
  DocumentStore store;
  store.SetStoreTexts(false);

  const std::string oversized(dump_format_limits::docstore::kMaxNormalizedTextLength + 1, 'x');
  auto result = store.AddDocument("pk", {}, oversized);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(result.error().message().find("normalized_text"), std::string::npos);
  EXPECT_EQ(store.Size(), 0U);
  auto valid = store.AddDocument("valid");
  ASSERT_TRUE(valid.has_value());
  EXPECT_EQ(*valid, 1U);
}

/**
 * @brief Test duplicate primary key
 */
TEST(DocumentStoreTest, DuplicatePrimaryKey) {
  DocumentStore store;

  DocId doc_id1 = *store.AddDocument("pk1");
  DocId doc_id2 = *store.AddDocument("pk1");  // Duplicate

  // Should return same DocID
  EXPECT_EQ(doc_id1, doc_id2);
  EXPECT_EQ(store.Size(), 1);
}

/**
 * @brief Test document retrieval
 */
TEST(DocumentStoreTest, GetDocument) {
  DocumentStore store;

  FilterMap filters;
  filters["status"] = static_cast<int64_t>(1);

  DocId doc_id = *store.AddDocument("pk1", filters);

  // Get document
  auto doc = store.GetDocument(doc_id);
  ASSERT_TRUE(doc.has_value());
  EXPECT_EQ(doc->doc_id, doc_id);
  EXPECT_EQ(doc->primary_key, "pk1");
  EXPECT_EQ(doc->filters.size(), 1);
  EXPECT_EQ(std::get<int64_t>(doc->filters["status"]), 1);
}

/**
 * @brief Test non-existent document
 */
TEST(DocumentStoreTest, GetNonExistentDocument) {
  DocumentStore store;

  auto doc = store.GetDocument(999);
  EXPECT_FALSE(doc.has_value());
}

/**
 * @brief Test DocID lookup
 */
TEST(DocumentStoreTest, GetDocId) {
  DocumentStore store;

  DocId doc_id = *store.AddDocument("pk1");

  auto found_id = store.GetDocId("pk1");
  ASSERT_TRUE(found_id.has_value());
  EXPECT_EQ(found_id.value(), doc_id);

  // Non-existent
  auto not_found = store.GetDocId("pk_not_exist");
  EXPECT_FALSE(not_found.has_value());
}

/**
 * @brief Test primary key lookup
 */
TEST(DocumentStoreTest, GetPrimaryKey) {
  DocumentStore store;

  DocId doc_id = *store.AddDocument("pk1");

  auto pk = store.GetPrimaryKey(doc_id);
  ASSERT_TRUE(pk.has_value());
  EXPECT_EQ(pk.value(), "pk1");

  // Non-existent
  auto not_found = store.GetPrimaryKey(999);
  EXPECT_FALSE(not_found.has_value());
}

/**
 * @brief Test document update
 */
TEST(DocumentStoreTest, UpdateDocument) {
  DocumentStore store;

  FilterMap filters1;
  filters1["status"] = static_cast<int64_t>(1);

  DocId doc_id = *store.AddDocument("pk1", filters1);

  // Update filters
  FilterMap filters2;
  filters2["status"] = static_cast<int64_t>(2);
  filters2["category"] = static_cast<int64_t>(10);

  auto updated = store.UpdateDocument(doc_id, filters2);
  ASSERT_TRUE(updated.has_value());
  EXPECT_TRUE(*updated);

  // Verify updated filters
  auto doc = store.GetDocument(doc_id);
  ASSERT_TRUE(doc.has_value());
  EXPECT_EQ(doc->filters.size(), 2);
  EXPECT_EQ(std::get<int64_t>(doc->filters["status"]), 2);
  EXPECT_EQ(std::get<int64_t>(doc->filters["category"]), 10);
}

/**
 * @brief Test update non-existent document
 */
TEST(DocumentStoreTest, UpdateNonExistentDocument) {
  DocumentStore store;

  FilterMap filters;
  filters["status"] = static_cast<int64_t>(1);

  auto updated = store.UpdateDocument(999, filters);
  ASSERT_TRUE(updated.has_value());
  EXPECT_FALSE(*updated);
}

/**
 * @brief Test document removal
 */
TEST(DocumentStoreTest, RemoveDocument) {
  DocumentStore store;

  DocId doc_id = *store.AddDocument("pk1");
  EXPECT_EQ(store.Size(), 1);

  bool removed = store.RemoveDocument(doc_id);
  EXPECT_TRUE(removed);
  EXPECT_EQ(store.Size(), 0);

  // Verify removal
  auto doc = store.GetDocument(doc_id);
  EXPECT_FALSE(doc.has_value());

  auto pk = store.GetPrimaryKey(doc_id);
  EXPECT_FALSE(pk.has_value());

  auto doc_id_lookup = store.GetDocId("pk1");
  EXPECT_FALSE(doc_id_lookup.has_value());
}

/**
 * @brief Test remove non-existent document
 */
TEST(DocumentStoreTest, RemoveNonExistentDocument) {
  DocumentStore store;

  bool removed = store.RemoveDocument(999);
  EXPECT_FALSE(removed);
}

/**
 * @brief Test filter by value (int)
 */
TEST(DocumentStoreTest, FilterByValueInt) {
  DocumentStore store;

  FilterMap filters1;
  filters1["status"] = static_cast<int64_t>(1);

  FilterMap filters2;
  filters2["status"] = static_cast<int64_t>(2);

  FilterMap filters3;
  filters3["status"] = static_cast<int64_t>(1);

  EXPECT_TRUE(store.AddDocument("pk1", filters1));
  EXPECT_TRUE(store.AddDocument("pk2", filters2));
  EXPECT_TRUE(store.AddDocument("pk3", filters3));

  // Filter by status=1
  auto results = store.FilterByValue("status", static_cast<int64_t>(1));
  EXPECT_EQ(results.size(), 2);
  EXPECT_EQ(results[0], 1);
  EXPECT_EQ(results[1], 3);

  // Filter by status=2
  results = store.FilterByValue("status", static_cast<int64_t>(2));
  EXPECT_EQ(results.size(), 1);
  EXPECT_EQ(results[0], 2);
}

/**
 * @brief Test filter by value (string)
 */
TEST(DocumentStoreTest, FilterByValueString) {
  DocumentStore store;

  FilterMap filters1;
  filters1["tag"] = std::string("important");

  FilterMap filters2;
  filters2["tag"] = std::string("normal");

  FilterMap filters3;
  filters3["tag"] = std::string("important");

  EXPECT_TRUE(store.AddDocument("pk1", filters1));
  EXPECT_TRUE(store.AddDocument("pk2", filters2));
  EXPECT_TRUE(store.AddDocument("pk3", filters3));

  // Filter by tag="important"
  auto results = store.FilterByValue("tag", std::string("important"));
  EXPECT_EQ(results.size(), 2);
  EXPECT_EQ(results[0], 1);
  EXPECT_EQ(results[1], 3);
}

/**
 * @brief Test filter by non-existent column
 */
TEST(DocumentStoreTest, FilterByNonExistentColumn) {
  DocumentStore store;

  FilterMap filters;
  filters["status"] = static_cast<int64_t>(1);

  EXPECT_TRUE(store.AddDocument("pk1", filters));

  auto results = store.FilterByValue("non_existent", static_cast<int64_t>(1));
  EXPECT_EQ(results.size(), 0);
}

/**
 * @brief Test memory usage
 */
TEST(DocumentStoreTest, MemoryUsage) {
  DocumentStore store;

  size_t initial = store.MemoryUsage();

  FilterMap filters;
  filters["status"] = static_cast<int64_t>(1);

  EXPECT_TRUE(store.AddDocument("pk1", filters));

  size_t after = store.MemoryUsage();
  EXPECT_GT(after, initial);
}

/**
 * @test MemoryUsage should not double-count slot overhead
 *
 * With N documents, slot overhead (sizeof(pair<DocId,string>) per capacity)
 * should be counted once via capacity-based accounting. The per-element loop
 * should only add the heap-allocated part (string::capacity()), not the
 * in-slot sizeof(DocId) + sizeof(string) again.
 */
TEST(DocumentStoreTest, MemoryUsageNoDoubleCount) {
  DocumentStore store;

  // Add enough documents to make the double-counting measurable
  constexpr int kNumDocs = 500;
  for (int i = 0; i < kNumDocs; ++i) {
    EXPECT_TRUE(store.AddDocument("pk" + std::to_string(i)).has_value());
  }

  size_t usage = store.MemoryUsage();

  // Sanity: usage should be positive and reasonable
  EXPECT_GT(usage, 0u);

  // Upper bound: each document has a short primary key (~4-6 chars).
  // With 500 docs, total memory should be well under 1 MB.
  // Each entry is counted once: double-counting (~80 bytes * 500 * 2 maps = 80KB) would exceed this.
  constexpr size_t kReasonableUpperBound = 512 * 1024;  // 512 KB
  EXPECT_LT(usage, kReasonableUpperBound)
      << "MemoryUsage() returned " << usage << " bytes for 500 small documents, which suggests double-counting";
}

/**
 * @brief Test clear
 */
TEST(DocumentStoreTest, Clear) {
  DocumentStore store;

  EXPECT_TRUE(store.AddDocument("pk1"));
  EXPECT_TRUE(store.AddDocument("pk2"));
  EXPECT_EQ(store.Size(), 2);

  store.Clear();
  EXPECT_EQ(store.Size(), 0);

  // Verify all data is cleared
  auto doc = store.GetDocument(1);
  EXPECT_FALSE(doc.has_value());

  auto pk = store.GetDocId("pk1");
  EXPECT_FALSE(pk.has_value());
}

/**
 * @brief Test large document set
 */
TEST(DocumentStoreTest, LargeDocumentSet) {
  DocumentStore store;

  // Add 10000 documents
  for (int i = 0; i < 10000; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["status"] = static_cast<int64_t>(i % 10);

    DocId doc_id = *store.AddDocument(pk, filters);
    EXPECT_EQ(doc_id, static_cast<DocId>(i + 1));
  }

  EXPECT_EQ(store.Size(), 10000);

  // Verify lookup
  auto doc_id = store.GetDocId("pk5000");
  ASSERT_TRUE(doc_id.has_value());
  EXPECT_EQ(doc_id.value(), 5001);

  // Filter by status=5 (should have 1000 documents)
  auto results = store.FilterByValue("status", static_cast<int64_t>(5));
  EXPECT_EQ(results.size(), 1000);
}

/**
 * @brief Test concurrent read access (simulating 10000 parallel clients)
 *
 * Note: DocumentStore is designed for read-heavy workloads.
 * Writes are typically from a single binlog thread.
 */
TEST(DocumentStoreTest, ConcurrentReads) {
  DocumentStore store;

  // Add documents
  for (int i = 0; i < 1000; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["status"] = static_cast<int64_t>(i % 10);
    EXPECT_TRUE(store.AddDocument(pk, filters));
  }

  // Simulate concurrent reads
  const int num_threads = 100;       // Simulate 100 concurrent threads
  const int reads_per_thread = 100;  // Each thread does 100 reads

  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &success_count]() {
      for (int i = 0; i < reads_per_thread; ++i) {
        // Random lookups
        DocId doc_id = (i % 1000) + 1;
        auto doc = store.GetDocument(doc_id);
        if (doc.has_value()) {
          success_count++;
        }

        // Filter lookups
        auto results = store.FilterByValue("status", static_cast<int64_t>(i % 10));
        if (!results.empty()) {
          success_count++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All reads should succeed
  EXPECT_EQ(success_count, num_threads * reads_per_thread * 2);
}

/**
 * @brief Test DocID auto-increment
 */
TEST(DocumentStoreTest, DocIdAutoIncrement) {
  DocumentStore store;

  DocId id1 = *store.AddDocument("pk1");
  DocId id2 = *store.AddDocument("pk2");
  DocId id3 = *store.AddDocument("pk3");

  EXPECT_EQ(id1, 1);
  EXPECT_EQ(id2, 2);
  EXPECT_EQ(id3, 3);

  // Remove middle document
  store.RemoveDocument(id2);

  // Next ID should still be 4 (not reusing removed IDs)
  DocId id4 = *store.AddDocument("pk4");
  EXPECT_EQ(id4, 4);
}

/**
 * @brief Test DocID sequential assignment and size tracking
 *
 * Verifies that the DocumentStore assigns monotonically increasing DocIDs
 * and correctly tracks the number of documents.
 */
TEST(DocumentStoreTest, DocIdSequentialAssignmentAndSize) {
  DocumentStore store;

  // This test requires access to internal state for setting next_doc_id_
  // We can't easily test the actual overflow without adding 4 billion documents,
  // so we verify the logic by checking error handling near the boundary.

  // Add a few documents normally
  DocId id1 = *store.AddDocument("pk1");
  EXPECT_EQ(id1, 1);

  // The overflow check should prevent assignment of UINT32_MAX
  // and should detect when next_doc_id_ == 0 or UINT32_MAX
  // This test documents the expected behavior:
  // 1. IDs 1 through UINT32_MAX-1 are valid
  // 2. UINT32_MAX is NOT assigned (reserved as sentinel)
  // 3. The check happens BEFORE increment to prevent wraparound

  // Since we can't manipulate internal state without making it public,
  // we document the boundary conditions here:
  // - If next_doc_id_ == UINT32_MAX, AddDocument should fail
  // - If next_doc_id_ == 0, AddDocument should fail
  // - This prevents any document from getting ID 0 or UINT32_MAX

  // Normal operation should continue to work
  DocId id2 = *store.AddDocument("pk2");
  EXPECT_EQ(id2, 2);
  DocId id3 = *store.AddDocument("pk3");
  EXPECT_EQ(id3, 3);

  EXPECT_EQ(store.Size(), 3);
}

/**
 * @brief Test mixed filter types
 */
TEST(DocumentStoreTest, MixedFilterTypes) {
  DocumentStore store;

  FilterMap filters;
  filters["status"] = static_cast<int64_t>(1);
  filters["tag"] = std::string("important");
  filters["score"] = 98.5;

  DocId doc_id = *store.AddDocument("pk1", filters);

  // Verify all types
  auto status = store.GetFilterValue(doc_id, "status");
  ASSERT_TRUE(status.has_value());
  EXPECT_EQ(std::get<int64_t>(status.value()), 1);

  auto tag = store.GetFilterValue(doc_id, "tag");
  ASSERT_TRUE(tag.has_value());
  EXPECT_EQ(std::get<std::string>(tag.value()), "important");

  auto score = store.GetFilterValue(doc_id, "score");
  ASSERT_TRUE(score.has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(score.value()), 98.5);
}

/**
 * @brief Test batch document addition
 */
TEST(DocumentStoreTest, AddDocumentBatch) {
  DocumentStore store;

  // Prepare batch of documents
  std::vector<DocumentStore::DocumentItem> batch;
  batch.push_back({"pk1", {}, "", ""});
  batch.push_back({"pk2", {{"status", static_cast<int32_t>(1)}}, "", ""});
  batch.push_back({"pk3", {{"status", static_cast<int32_t>(2)}}, "", ""});

  // Add batch
  std::vector<DocId> doc_ids = *store.AddDocumentBatch(batch);

  // Verify doc_ids were assigned sequentially
  EXPECT_EQ(doc_ids.size(), 3);
  EXPECT_EQ(doc_ids[0], 1);
  EXPECT_EQ(doc_ids[1], 2);
  EXPECT_EQ(doc_ids[2], 3);

  // Verify documents can be retrieved
  auto doc1 = store.GetDocument(doc_ids[0]);
  ASSERT_TRUE(doc1.has_value());
  EXPECT_EQ(doc1->primary_key, "pk1");

  auto doc2 = store.GetDocument(doc_ids[1]);
  ASSERT_TRUE(doc2.has_value());
  EXPECT_EQ(doc2->primary_key, "pk2");

  // Verify filter values
  auto status2 = store.GetFilterValue(doc_ids[1], "status");
  ASSERT_TRUE(status2.has_value());
  EXPECT_EQ(std::get<int32_t>(status2.value()), 1);
}

/**
 * @brief Test empty batch addition
 */
TEST(DocumentStoreTest, AddDocumentBatchEmpty) {
  DocumentStore store;

  std::vector<DocumentStore::DocumentItem> batch;
  std::vector<DocId> doc_ids = *store.AddDocumentBatch(batch);

  EXPECT_EQ(doc_ids.size(), 0);
  EXPECT_EQ(store.Size(), 0);
}

/**
 * @brief Test large batch addition
 */
TEST(DocumentStoreTest, AddDocumentBatchLarge) {
  DocumentStore store;

  // Create large batch (10000 documents)
  std::vector<DocumentStore::DocumentItem> batch;
  for (int i = 1; i <= 10000; ++i) {
    std::string pk = "pk" + std::to_string(i);
    batch.push_back({pk, {{"index", static_cast<int32_t>(i)}}, "", ""});
  }

  std::vector<DocId> doc_ids = *store.AddDocumentBatch(batch);

  // Verify all documents were added
  EXPECT_EQ(doc_ids.size(), 10000);
  EXPECT_EQ(store.Size(), 10000);

  // Verify sequential doc_id assignment
  for (size_t i = 0; i < doc_ids.size(); ++i) {
    EXPECT_EQ(doc_ids[i], static_cast<DocId>(i + 1));
  }

  // Spot check a few documents
  auto doc1 = store.GetDocument(1);
  ASSERT_TRUE(doc1.has_value());
  EXPECT_EQ(doc1->primary_key, "pk1");

  auto doc5000 = store.GetDocument(5000);
  ASSERT_TRUE(doc5000.has_value());
  EXPECT_EQ(doc5000->primary_key, "pk5000");
}

/**
 * @brief Test batch addition with duplicate primary keys
 */
TEST(DocumentStoreTest, AddDocumentBatchDuplicates) {
  DocumentStore store;

  // Add initial document
  EXPECT_TRUE(store.AddDocument("pk1", {{"status", static_cast<int32_t>(1)}}));

  // Try to add batch with duplicate primary key
  std::vector<DocumentStore::DocumentItem> batch;
  batch.push_back({"pk1", {{"status", static_cast<int32_t>(2)}}, "", ""});  // Duplicate
  batch.push_back({"pk2", {{"status", static_cast<int32_t>(3)}}, "", ""});  // New

  std::vector<DocId> doc_ids = *store.AddDocumentBatch(batch);

  // Verify duplicate returns existing doc_id
  EXPECT_EQ(doc_ids[0], 1);  // Existing doc_id
  EXPECT_EQ(doc_ids[1], 2);  // New doc_id

  // Verify only 2 documents in store (not 3)
  EXPECT_EQ(store.Size(), 2);

  // Verify first document was not modified
  auto status1 = store.GetFilterValue(1, "status");
  ASSERT_TRUE(status1.has_value());
  EXPECT_EQ(std::get<int32_t>(status1.value()), 1);  // Original value
}

TEST(DocumentStoreTest, AddDocumentBatchExistingIdsOnlyContainsPreexistingDocuments) {
  DocumentStore store;
  ASSERT_TRUE(store.AddDocument("preexisting"));

  const std::vector<DocumentStore::DocumentItem> batch = {
      {"preexisting", {}, "", ""},
      {"new", {}, "", ""},
      {"new", {}, "", ""},
  };
  std::unordered_set<DocId> existing_doc_ids{777};

  auto result = store.AddDocumentBatch(batch, &existing_doc_ids);
  ASSERT_TRUE(result.has_value()) << result.error().message();
  ASSERT_EQ(result->size(), 3U);
  EXPECT_EQ((*result)[0], 1U);
  EXPECT_EQ((*result)[1], 2U);
  EXPECT_EQ((*result)[2], 2U);
  EXPECT_EQ(existing_doc_ids, (std::unordered_set<DocId>{777, 1}));
  EXPECT_EQ(store.Size(), 2U);
}

TEST(DocumentStoreTest, AddDocumentBatchPreflightsAllNewRowsBeforeMutation) {
  using namespace dump_format_limits::docstore;
  DocumentStore store;
  auto existing = store.AddDocument("existing", {{"status", int32_t{1}}});
  ASSERT_TRUE(existing.has_value());

  DocumentStore::DocumentItem duplicate_with_invalid_payload{
      "existing",
      {{"category", std::string(kMaxFilterStringLength + 1, 'x')}},
      std::string(kMaxNormalizedTextLength + 1, 'n'),
      std::string(kMaxOriginalTextLength + 1, 'o')};
  std::vector<DocumentStore::DocumentItem> invalid_batch;
  invalid_batch.push_back({"valid-before-error", {{"status", int32_t{2}}}, "", ""});
  invalid_batch.push_back(std::move(duplicate_with_invalid_payload));
  invalid_batch.push_back({"invalid-new-row", {}, std::string(kMaxNormalizedTextLength + 1, 'x'), ""});
  std::unordered_set<DocId> existing_ids{777};

  auto result = store.AddDocumentBatch(invalid_batch, &existing_ids);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(result.error().message().find("normalized_text"), std::string::npos);
  EXPECT_EQ(store.Size(), 1U);
  EXPECT_FALSE(store.GetDocId("valid-before-error").has_value());
  EXPECT_EQ(existing_ids, (std::unordered_set<DocId>{777}));
  auto next_id = store.AddDocument("next-after-error");
  ASSERT_TRUE(next_id.has_value());
  EXPECT_EQ(*next_id, 2U);

  DocumentStore duplicate_store;
  ASSERT_TRUE(duplicate_store.AddDocument("existing"));
  std::vector<DocumentStore::DocumentItem> duplicate_payload_batch;
  duplicate_payload_batch.push_back(
      {"existing", {}, std::string(kMaxNormalizedTextLength + 1, 'x'), std::string(kMaxOriginalTextLength + 1, 'y')});
  duplicate_payload_batch.push_back({"new", {}, "", ""});
  std::unordered_set<DocId> duplicate_ids;
  auto duplicate_result = duplicate_store.AddDocumentBatch(duplicate_payload_batch, &duplicate_ids);
  ASSERT_TRUE(duplicate_result.has_value()) << duplicate_result.error().message();
  EXPECT_EQ((*duplicate_result)[0], 1U);
  EXPECT_EQ((*duplicate_result)[1], 2U);
  EXPECT_EQ(duplicate_ids, (std::unordered_set<DocId>{1}));
}

TEST(DocumentStoreTest, UpdateDocumentRejectsOversizedFieldsBeforeIndexOrTextChanges) {
  using namespace dump_format_limits::docstore;
  DocumentStore store;
  auto doc_id = store.AddDocument("pk", {{"status", int32_t{1}}}, "old normalized", "old original");
  ASSERT_TRUE(doc_id.has_value());

  FilterMap too_many_filters;
  for (size_t i = 0; i <= kMaxFilterCount; ++i) {
    too_many_filters.emplace("f" + std::to_string(i), static_cast<int32_t>(i));
  }
  auto filter_result = store.UpdateDocument(*doc_id, too_many_filters);
  ASSERT_FALSE(filter_result.has_value());
  EXPECT_EQ(filter_result.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(filter_result.error().message().find("filter_count"), std::string::npos);

  FilterMap replacement_filters{{"status", int32_t{2}}};
  const std::string oversized_text(kMaxNormalizedTextLength + 1, 'x');
  auto text_result = store.UpdateDocument(*doc_id, replacement_filters, oversized_text, "new original");
  ASSERT_FALSE(text_result.has_value());
  EXPECT_EQ(text_result.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(text_result.error().message().find("normalized_text"), std::string::npos);

  auto stored_status = store.GetFilterValue(*doc_id, "status");
  ASSERT_TRUE(stored_status.has_value());
  EXPECT_EQ(std::get<int32_t>(*stored_status), 1);
  EXPECT_EQ(store.GetNormalizedText(*doc_id), std::optional<std::string>("old normalized"));
  EXPECT_EQ(store.GetOriginalText(*doc_id), std::optional<std::string>("old original"));

  std::vector<DocId> selected_doc_ids;
  const auto index = store.GetFilterIndex();
  EXPECT_TRUE(
      index->CollectEqDocIds("status", FilterIndex::SerializeFilterValue(FilterValue{int32_t{1}}), selected_doc_ids));
  EXPECT_EQ(selected_doc_ids, (std::vector<DocId>{*doc_id}));
  EXPECT_FALSE(
      index->CollectEqDocIds("status", FilterIndex::SerializeFilterValue(FilterValue{int32_t{2}}), selected_doc_ids));

  auto updated = store.UpdateDocument(*doc_id, replacement_filters, "new normalized", "new original");
  ASSERT_TRUE(updated.has_value()) << updated.error().message();
  EXPECT_TRUE(*updated);
  EXPECT_EQ(store.GetNormalizedText(*doc_id), std::optional<std::string>("new normalized"));
  EXPECT_EQ(store.GetOriginalText(*doc_id), std::optional<std::string>("new original"));
  auto updated_status = store.GetFilterValue(*doc_id, "status");
  ASSERT_TRUE(updated_status.has_value());
  EXPECT_EQ(std::get<int32_t>(*updated_status), 2);
}

TEST(DocumentStoreTest, CheckedTextSettersReportBoundsAndPreservePreviousText) {
  using namespace dump_format_limits::docstore;
  DocumentStore store;
  auto doc_id = store.AddDocument("pk", {}, "old normalized", "old original");
  ASSERT_TRUE(doc_id.has_value());

  const std::string oversized_normalized(kMaxNormalizedTextLength + 1, 'x');
  auto normalized_result = store.SetNormalizedTextChecked(*doc_id, oversized_normalized);
  ASSERT_FALSE(normalized_result.has_value());
  EXPECT_EQ(normalized_result.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(normalized_result.error().message().find("normalized_text"), std::string::npos);
  EXPECT_EQ(store.GetNormalizedText(*doc_id), std::optional<std::string>("old normalized"));

  const std::string oversized_original(kMaxOriginalTextLength + 1, 'o');
  auto original_result = store.SetOriginalTextChecked(*doc_id, oversized_original);
  ASSERT_FALSE(original_result.has_value());
  EXPECT_EQ(original_result.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(original_result.error().message().find("original_text"), std::string::npos);
  EXPECT_EQ(store.GetOriginalText(*doc_id), std::optional<std::string>("old original"));

  EXPECT_THROW(store.SetNormalizedText(*doc_id, oversized_normalized), std::length_error);
  EXPECT_THROW(store.SetOriginalText(*doc_id, oversized_original), std::length_error);
  EXPECT_EQ(store.GetNormalizedText(*doc_id), std::optional<std::string>("old normalized"));
  EXPECT_EQ(store.GetOriginalText(*doc_id), std::optional<std::string>("old original"));
}

/**
 * @brief Test storing documents with 4-byte emoji characters
 */
TEST(DocumentStoreTest, EmojiInDocuments) {
  DocumentStore store;

  // Add document with emoji in primary key
  DocId doc_id1 = *store.AddDocument("😀_pk1", {});
  EXPECT_GT(doc_id1, 0);

  // Add document with emoji in filter value (string)
  FilterMap filters;
  filters["title"] = FilterValue("Tutorial😀🎉");
  filters["category"] = FilterValue("楽しい😀学習");
  DocId doc_id2 = *store.AddDocument("pk2", filters);
  EXPECT_GT(doc_id2, 0);

  // Verify retrieval
  auto doc1 = store.GetDocument(doc_id1);
  ASSERT_TRUE(doc1.has_value());
  EXPECT_EQ(doc1->primary_key, "😀_pk1");

  auto doc2 = store.GetDocument(doc_id2);
  ASSERT_TRUE(doc2.has_value());
  auto title = store.GetFilterValue(doc_id2, "title");
  ASSERT_TRUE(title.has_value());
  EXPECT_EQ(std::get<std::string>(title.value()), "Tutorial😀🎉");

  auto category = store.GetFilterValue(doc_id2, "category");
  ASSERT_TRUE(category.has_value());
  EXPECT_EQ(std::get<std::string>(category.value()), "楽しい😀学習");
}

/**
 * @brief Test GetDocId with emoji
 */
TEST(DocumentStoreTest, EmojiPrimaryKeyLookup) {
  DocumentStore store;

  // Add documents with emoji primary keys
  EXPECT_TRUE(store.AddDocument("😀", {}));
  EXPECT_TRUE(store.AddDocument("🎉", {}));
  EXPECT_TRUE(store.AddDocument("👍", {}));

  // Lookup by emoji
  auto doc_id1 = store.GetDocId("😀");
  ASSERT_TRUE(doc_id1.has_value());
  EXPECT_EQ(doc_id1.value(), 1);

  auto doc_id2 = store.GetDocId("🎉");
  ASSERT_TRUE(doc_id2.has_value());
  EXPECT_EQ(doc_id2.value(), 2);

  auto doc_id3 = store.GetDocId("👍");
  ASSERT_TRUE(doc_id3.has_value());
  EXPECT_EQ(doc_id3.value(), 3);

  // Non-existent emoji
  auto not_found = store.GetDocId("🚀");
  EXPECT_FALSE(not_found.has_value());
}

/**
 * @brief Test emoji in filter values
 */
TEST(DocumentStoreTest, EmojiFilterValues) {
  DocumentStore store;

  // Add document with various emoji filter values
  FilterMap filters;
  filters["mood"] = FilterValue("😀");
  filters["celebration"] = FilterValue("🎉");
  filters["rating"] = FilterValue("👍");
  filters["mixed"] = FilterValue("Hello😀World🎉");

  DocId doc_id = *store.AddDocument("pk1", filters);

  // Verify all emoji filter values
  auto mood = store.GetFilterValue(doc_id, "mood");
  ASSERT_TRUE(mood.has_value());
  EXPECT_EQ(std::get<std::string>(mood.value()), "😀");

  auto celebration = store.GetFilterValue(doc_id, "celebration");
  ASSERT_TRUE(celebration.has_value());
  EXPECT_EQ(std::get<std::string>(celebration.value()), "🎉");

  auto rating = store.GetFilterValue(doc_id, "rating");
  ASSERT_TRUE(rating.has_value());
  EXPECT_EQ(std::get<std::string>(rating.value()), "👍");

  auto mixed = store.GetFilterValue(doc_id, "mixed");
  ASSERT_TRUE(mixed.has_value());
  EXPECT_EQ(std::get<std::string>(mixed.value()), "Hello😀World🎉");
}

/**
 * @brief Test batch operations with emojis
 */
TEST(DocumentStoreTest, EmojiBatchOperations) {
  DocumentStore store;

  // Create batch with emoji data
  std::vector<DocumentStore::DocumentItem> batch;
  for (int i = 0; i < 100; ++i) {
    FilterMap filters;
    filters["emoji"] = FilterValue("😀");
    filters["number"] = FilterValue(i);
    batch.push_back({"emoji_pk_" + std::to_string(i), filters, "", ""});
  }

  // Add batch
  std::vector<DocId> doc_ids = *store.AddDocumentBatch(batch);
  EXPECT_EQ(doc_ids.size(), 100);
  EXPECT_EQ(store.Size(), 100);

  // Verify emoji filter values
  for (size_t i = 0; i < doc_ids.size(); ++i) {
    auto emoji = store.GetFilterValue(doc_ids[i], "emoji");
    ASSERT_TRUE(emoji.has_value());
    EXPECT_EQ(std::get<std::string>(emoji.value()), "😀");
  }
}

/**
 * @brief Test complex emoji (with modifiers)
 */
TEST(DocumentStoreTest, ComplexEmoji) {
  DocumentStore store;

  // Emoji with skin tone modifier
  FilterMap filters;
  filters["thumbs"] = FilterValue("👍🏽");                       // Medium skin tone
  filters["family"] = FilterValue("👨‍👩‍👧‍👦");  // Family with ZWJ

  DocId doc_id = *store.AddDocument("complex", filters);

  // Verify retrieval
  auto thumbs = store.GetFilterValue(doc_id, "thumbs");
  ASSERT_TRUE(thumbs.has_value());
  EXPECT_EQ(std::get<std::string>(thumbs.value()), "👍🏽");

  auto family = store.GetFilterValue(doc_id, "family");
  ASSERT_TRUE(family.has_value());
  EXPECT_EQ(std::get<std::string>(family.value()), "👨‍👩‍👧‍👦");
}

/**
 * @brief Test concurrent writes from multiple threads
 *
 * DocumentStore should handle concurrent writes safely.
 * This test simulates multiple binlog threads or concurrent updates.
 */
TEST(DocumentStoreTest, ConcurrentWrites) {
  DocumentStore store;

  const int num_threads = 10;
  const int writes_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &success_count, t]() {
      for (int i = 0; i < writes_per_thread; ++i) {
        std::string pk = "pk_thread" + std::to_string(t) + "_doc" + std::to_string(i);
        FilterMap filters;
        filters["thread_id"] = static_cast<int64_t>(t);
        filters["doc_num"] = static_cast<int64_t>(i);

        DocId doc_id = *store.AddDocument(pk, filters);
        if (doc_id > 0) {
          success_count++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All writes should succeed
  EXPECT_EQ(success_count.load(), num_threads * writes_per_thread);
  EXPECT_EQ(store.Size(), static_cast<size_t>(num_threads * writes_per_thread));

  // Verify data integrity - spot check some documents
  auto doc_id = store.GetDocId("pk_thread0_doc0");
  ASSERT_TRUE(doc_id.has_value());

  auto thread_id = store.GetFilterValue(doc_id.value(), "thread_id");
  ASSERT_TRUE(thread_id.has_value());
  EXPECT_EQ(std::get<int64_t>(thread_id.value()), 0);
}

/**
 * @brief Test concurrent mixed read and write operations
 *
 * Simulates realistic workload with both reads and writes happening concurrently.
 */
TEST(DocumentStoreTest, ConcurrentReadWrite) {
  DocumentStore store;

  // Pre-populate store with some documents
  for (int i = 0; i < 100; ++i) {
    std::string pk = "initial_pk" + std::to_string(i);
    FilterMap filters;
    filters["status"] = static_cast<int64_t>(i % 10);
    EXPECT_TRUE(store.AddDocument(pk, filters));
  }

  const int num_reader_threads = 20;
  const int num_writer_threads = 5;
  const int operations_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> read_success{0};
  std::atomic<int> write_success{0};

  // Launch reader threads
  for (int t = 0; t < num_reader_threads; ++t) {
    threads.emplace_back([&store, &read_success]() {
      for (int i = 0; i < operations_per_thread; ++i) {
        // Read operations
        DocId doc_id = (i % 100) + 1;
        auto doc = store.GetDocument(doc_id);
        if (doc.has_value()) {
          read_success++;
        }

        // Filter operations
        auto results = store.FilterByValue("status", static_cast<int64_t>(i % 10));
        if (!results.empty()) {
          read_success++;
        }
      }
    });
  }

  // Launch writer threads
  for (int t = 0; t < num_writer_threads; ++t) {
    threads.emplace_back([&store, &write_success, t]() {
      for (int i = 0; i < operations_per_thread; ++i) {
        std::string pk = "new_pk_thread" + std::to_string(t) + "_doc" + std::to_string(i);
        FilterMap filters;
        filters["status"] = static_cast<int64_t>(i % 10);
        filters["thread_id"] = static_cast<int64_t>(t);

        DocId doc_id = *store.AddDocument(pk, filters);
        if (doc_id > 0) {
          write_success++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All operations should succeed
  EXPECT_EQ(write_success.load(), num_writer_threads * operations_per_thread);
  // Reads should mostly succeed (some may fail due to concurrent modifications)
  EXPECT_GT(read_success.load(), 0);

  // Verify final size
  EXPECT_EQ(store.Size(), 100 + static_cast<size_t>(num_writer_threads * operations_per_thread));
}

/**
 * @brief Test concurrent updates to the same documents
 *
 * Multiple threads updating different fields of the same documents.
 */
TEST(DocumentStoreTest, ConcurrentUpdates) {
  DocumentStore store;

  // Add documents
  std::vector<DocId> doc_ids;
  for (int i = 0; i < 100; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["value"] = static_cast<int64_t>(0);
    doc_ids.push_back(*store.AddDocument(pk, filters));
  }

  const int num_threads = 10;
  const int updates_per_thread = 50;

  std::vector<std::thread> threads;
  std::atomic<int> update_success{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &doc_ids, &update_success, t]() {
      for (int i = 0; i < updates_per_thread; ++i) {
        DocId doc_id = doc_ids[i % doc_ids.size()];
        FilterMap filters;
        filters["thread_" + std::to_string(t)] = static_cast<int64_t>(i);

        auto updated = store.UpdateDocument(doc_id, filters);
        if (updated.has_value() && *updated) {
          update_success++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All updates should succeed
  EXPECT_EQ(update_success.load(), num_threads * updates_per_thread);

  // Verify some documents have been updated
  for (auto doc_id : doc_ids) {
    auto doc = store.GetDocument(doc_id);
    ASSERT_TRUE(doc.has_value());
    // Document should have multiple filters from different threads
    EXPECT_GE(doc->filters.size(), 1);
  }
}

/**
 * @brief Test concurrent deletes
 *
 * Multiple threads deleting different documents concurrently.
 */
TEST(DocumentStoreTest, ConcurrentDeletes) {
  DocumentStore store;

  // Add documents
  std::vector<DocId> doc_ids;
  for (int i = 0; i < 1000; ++i) {
    std::string pk = "pk" + std::to_string(i);
    doc_ids.push_back(*store.AddDocument(pk));
  }

  const int num_threads = 10;
  const int deletes_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> delete_success{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &doc_ids, &delete_success, t]() {
      for (int i = 0; i < deletes_per_thread; ++i) {
        int doc_index = t * deletes_per_thread + i;
        DocId doc_id = doc_ids[doc_index];

        bool removed = store.RemoveDocument(doc_id);
        if (removed) {
          delete_success++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All deletes should succeed
  EXPECT_EQ(delete_success.load(), num_threads * deletes_per_thread);
  EXPECT_EQ(store.Size(), 1000 - static_cast<size_t>(num_threads * deletes_per_thread));

  // Verify deleted documents are gone
  for (int i = 0; i < num_threads * deletes_per_thread; ++i) {
    auto doc = store.GetDocument(doc_ids[i]);
    EXPECT_FALSE(doc.has_value());
  }
}

/**
 * @brief Test concurrent batch operations
 *
 * Multiple threads performing batch additions concurrently.
 */
TEST(DocumentStoreTest, ConcurrentBatchOperations) {
  DocumentStore store;

  const int num_threads = 10;
  const int batch_size = 100;

  std::vector<std::thread> threads;
  std::atomic<int> total_added{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &total_added, t]() {
      std::vector<DocumentStore::DocumentItem> batch;
      for (int i = 0; i < 100; ++i) {
        std::string pk = "batch_thread" + std::to_string(t) + "_doc" + std::to_string(i);
        FilterMap filters;
        filters["batch_id"] = static_cast<int64_t>(t);
        batch.push_back({pk, filters, "", ""});
      }

      std::vector<DocId> doc_ids = *store.AddDocumentBatch(batch);
      total_added += doc_ids.size();
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All documents should be added
  EXPECT_EQ(total_added.load(), num_threads * batch_size);
  EXPECT_EQ(store.Size(), static_cast<size_t>(num_threads * batch_size));
}

/**
 * @brief Test concurrent read-write with filter queries
 *
 * Realistic scenario: reads and writes with filter-based queries.
 */
TEST(DocumentStoreTest, ConcurrentFilterOperations) {
  DocumentStore store;

  // Pre-populate
  for (int i = 0; i < 500; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["category"] = static_cast<int64_t>(i % 20);
    EXPECT_TRUE(store.AddDocument(pk, filters));
  }

  const int num_threads = 20;
  const int operations_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> filter_queries{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &filter_queries]() {
      for (int i = 0; i < operations_per_thread; ++i) {
        // Perform filter query
        auto results = store.FilterByValue("category", static_cast<int64_t>(i % 20));
        if (!results.empty()) {
          filter_queries++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // Most filter queries should succeed
  EXPECT_GT(filter_queries.load(), num_threads * operations_per_thread * 0.9);
}

// =============================================================================
// DocumentStore filter map buckets not reclaimed
// =============================================================================
// After many insertions and deletions, the unordered_map bucket count doesn't
// shrink, causing memory waste. The Compact() method should reduce memory usage.
// =============================================================================

/**
 * @test Memory should be reclaimed after Compact()
 *
 * After adding and removing many documents, calling Compact() should
 * reduce memory usage by rehashing the internal hash maps.
 */
TEST(DocumentStoreTest, Bug20_CompactReducesMemoryUsage) {
  DocumentStore store;

  // Add many documents
  const int num_docs = 10000;
  for (int i = 0; i < num_docs; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["category"] = static_cast<int64_t>(i % 100);
    filters["status"] = std::string("active");
    EXPECT_TRUE(store.AddDocument(pk, filters).has_value());
  }

  // Record peak memory with all documents
  size_t memory_peak = store.MemoryUsage();

  // Remove most documents (keep only 100)
  for (int i = 100; i < num_docs; ++i) {
    store.RemoveDocument(static_cast<DocId>(i + 1));  // DocId starts at 1
  }

  // Verify only 100 documents remain
  EXPECT_EQ(100, store.Size());

  // Memory before compact: documents removed but hash map buckets not reclaimed
  size_t memory_before_compact = store.MemoryUsage();

  // Compact the store
  store.Compact();

  // Get memory usage after compact
  size_t memory_after_compact = store.MemoryUsage();

  // Compact() should rehash maps and reduce bucket overhead.
  // After compaction, memory should be less than before compaction.
  EXPECT_LT(memory_after_compact, memory_before_compact) << "Compact() should reduce memory usage. "
                                                         << "Before compact: " << memory_before_compact << " bytes, "
                                                         << "After compact: " << memory_after_compact << " bytes";

  // After removing 99% of documents and compacting, memory should be
  // significantly less than the peak with all 10000 documents.
  EXPECT_LT(memory_after_compact, memory_peak * 0.5) << "Memory after removing 99% of docs and compacting should be "
                                                     << "well below peak. Peak: " << memory_peak << " bytes, "
                                                     << "After compact: " << memory_after_compact << " bytes";
}

/**
 * @test Clear() should also reclaim memory
 */
TEST(DocumentStoreTest, Bug20_ClearReclaimsMemory) {
  DocumentStore store;

  // Add many documents
  for (int i = 0; i < 5000; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["value"] = static_cast<int64_t>(i);
    EXPECT_TRUE(store.AddDocument(pk, filters).has_value());
  }

  // Memory should be significant
  size_t memory_after_add = store.MemoryUsage();
  EXPECT_GT(memory_after_add, 0);

  // Clear all documents
  store.Clear();

  // Memory should be minimal after clear
  size_t memory_after_clear = store.MemoryUsage();

  // Clear() should release most memory
  EXPECT_LT(memory_after_clear, memory_after_add * 0.1) << "Clear() should release most memory";
}

/**
 * @test Stream error checking during LoadFromFile
 *
 * This test verifies that stream read operations during snapshot loading
 * have proper error checking to detect corrupted or truncated files.
 * ifs.good() is checked after each ifs.read().
 *
 * Note: Direct testing of stream errors requires creating corrupted files,
 * which is complex in unit tests. This test verifies basic load functionality.
 */
TEST(DocumentStoreTest, Bug36_LoadFromFileBasicValidation) {
  DocumentStore store;

  // Add documents with various filter types to exercise all read paths
  FilterMap filters1;
  filters1["status"] = static_cast<int32_t>(1);
  filters1["name"] = std::string("test document with long name");
  filters1["score"] = 95.5;
  EXPECT_TRUE(store.AddDocument("pk1", filters1).has_value());

  FilterMap filters2;
  filters2["status"] = static_cast<int64_t>(2);
  filters2["is_active"] = true;
  EXPECT_TRUE(store.AddDocument("pk2", filters2).has_value());

  // Save to file
  std::string filepath = "/tmp/bug36_test_snapshot.bin";
  auto save_result = store.SaveToFile(filepath);
  ASSERT_TRUE(save_result.has_value()) << "Save should succeed";

  // Load into a new store
  DocumentStore store2;
  auto load_result = store2.LoadFromFile(filepath);
  ASSERT_TRUE(load_result.has_value()) << "Load should succeed for valid file";

  // Verify loaded data
  EXPECT_EQ(store2.Size(), 2);
  EXPECT_TRUE(store2.GetDocId("pk1").has_value());
  EXPECT_TRUE(store2.GetDocId("pk2").has_value());

  // Verify filters are loaded correctly
  auto doc1 = store2.GetDocId("pk1");
  auto status = store2.GetFilterValue(*doc1, "status");
  ASSERT_TRUE(status.has_value());
  EXPECT_EQ(std::get<int32_t>(*status), 1);

  auto name = store2.GetFilterValue(*doc1, "name");
  ASSERT_TRUE(name.has_value());
  EXPECT_EQ(std::get<std::string>(*name), "test document with long name");

  // Clean up
  std::remove(filepath.c_str());
}

// =============================================================================
// GetNormalizedText / SetNormalizedText tests (verify_text feature)
// =============================================================================

/**
 * @brief Test that GetNormalizedText returns the text set via SetNormalizedText
 */
TEST(DocumentStoreTest, GetNormalizedText_ReturnsText) {
  DocumentStore store;

  DocId doc_id = *store.AddDocument("pk1");

  store.SetNormalizedText(doc_id, "hello world");

  auto text = store.GetNormalizedText(doc_id);
  ASSERT_TRUE(text.has_value());
  EXPECT_EQ(text.value(), "hello world");
}

/**
 * @brief Test that GetNormalizedText returns nullopt for a non-existent doc
 */
TEST(DocumentStoreTest, GetNormalizedText_ReturnsNulloptForMissingDoc) {
  DocumentStore store;

  auto text = store.GetNormalizedText(999);
  EXPECT_FALSE(text.has_value());
}

/**
 * @brief Test that GetNormalizedText returns an owned copy not invalidated by
 *        subsequent operations on the same doc
 */
TEST(DocumentStoreTest, GetNormalizedText_ReturnsOwnedString) {
  DocumentStore store;

  DocId doc_id = *store.AddDocument("pk1");

  store.SetNormalizedText(doc_id, "original text");

  // Get the text - should be an owned copy
  auto text = store.GetNormalizedText(doc_id);
  ASSERT_TRUE(text.has_value());
  EXPECT_EQ(text.value(), "original text");

  // Overwrite the normalized text for the same doc
  store.SetNormalizedText(doc_id, "replaced text");

  // The previously returned string should still hold the original value
  EXPECT_EQ(text.value(), "original text");

  // A new call should return the updated text
  auto text2 = store.GetNormalizedText(doc_id);
  ASSERT_TRUE(text2.has_value());
  EXPECT_EQ(text2.value(), "replaced text");
}

// =============================================================================
// doc_texts_ snapshot serialization tests (v2 format)
// =============================================================================

/**
 * @brief SaveToStream/LoadFromStream round-trip preserves doc_texts_
 */
TEST(DocumentStoreTest, StreamRoundTrip_PreservesDocTexts) {
  DocumentStore store;

  auto doc_id1 = *store.AddDocument("pk1", {{"status", static_cast<int32_t>(1)}});
  auto doc_id2 = *store.AddDocument("pk2", {{"status", static_cast<int32_t>(2)}});
  auto doc_id3 = *store.AddDocument("pk3");

  store.SetNormalizedText(doc_id1, "hello world");
  store.SetNormalizedText(doc_id2, "goodbye universe");
  // doc_id3: no normalized text set

  // Save to stream
  std::stringstream ss;
  auto save_result = store.SaveToStream(ss);
  ASSERT_TRUE(save_result.has_value()) << "SaveToStream should succeed";

  // Load into a new store
  DocumentStore store2;
  auto load_result = store2.LoadFromStream(ss);
  ASSERT_TRUE(load_result.has_value()) << "LoadFromStream should succeed";

  // Verify doc_texts_ are preserved
  auto text1 = store2.GetNormalizedText(doc_id1);
  ASSERT_TRUE(text1.has_value());
  EXPECT_EQ(*text1, "hello world");

  auto text2 = store2.GetNormalizedText(doc_id2);
  ASSERT_TRUE(text2.has_value());
  EXPECT_EQ(*text2, "goodbye universe");

  // doc_id3 should still have no text
  auto text3 = store2.GetNormalizedText(doc_id3);
  EXPECT_FALSE(text3.has_value());
}

/**
 * @brief SaveToFile/LoadFromFile preserves doc_texts_ (v2 format)
 *
 * SaveToFile writes v2 format which includes doc_texts_.
 * This test verifies that both documents and normalized texts are preserved.
 */
TEST(DocumentStoreTest, FileRoundTrip_PreservesDocTexts) {
  DocumentStore store;

  auto doc_id1 = *store.AddDocument("pk1");
  auto doc_id2 = *store.AddDocument("pk2");

  store.SetNormalizedText(doc_id1, "normalized text for doc1");
  store.SetNormalizedText(doc_id2, "日本語テキスト");

  std::string filepath = "/tmp/doc_texts_roundtrip_test.bin";
  auto save_result = store.SaveToFile(filepath);
  ASSERT_TRUE(save_result.has_value()) << "SaveToFile should succeed";

  DocumentStore store2;
  auto load_result = store2.LoadFromFile(filepath);
  ASSERT_TRUE(load_result.has_value()) << "LoadFromFile should succeed";

  // Documents themselves are preserved
  EXPECT_EQ(store2.Size(), 2);
  EXPECT_TRUE(store2.GetDocId("pk1").has_value());
  EXPECT_TRUE(store2.GetDocId("pk2").has_value());

  // doc_texts_ are preserved (SaveToFile uses the current format)
  auto text1 = store2.GetNormalizedText(doc_id1);
  ASSERT_TRUE(text1.has_value()) << "current file format should serialize doc_texts_";
  EXPECT_EQ(*text1, "normalized text for doc1");

  auto text2 = store2.GetNormalizedText(doc_id2);
  ASSERT_TRUE(text2.has_value()) << "current file format should serialize doc_texts_";
  EXPECT_EQ(*text2, "日本語テキスト");

  std::remove(filepath.c_str());
}

/**
 * @brief v1 snapshot backward compatibility: doc_texts_ is empty after load
 *
 * Simulates loading a v1 snapshot by creating a stream with version=1 format
 * (without doc_texts_), verifying the new code handles it gracefully.
 */
TEST(DocumentStoreTest, LoadFromStream_V1BackwardCompatibility) {
  // Create a v1 snapshot: save with a store that has doc_texts_, then
  // manually create a v1-format stream without doc_texts_
  DocumentStore store;
  auto doc_id1 = *store.AddDocument("pk1");
  store.SetNormalizedText(doc_id1, "some text");

  // Save and load the current format.
  std::stringstream current_stream;
  auto save_result = store.SaveToStream(current_stream);
  ASSERT_TRUE(save_result.has_value());

  DocumentStore current_store;
  auto load_current = current_store.LoadFromStream(current_stream);
  ASSERT_TRUE(load_current.has_value());
  EXPECT_EQ(current_store.GetNormalizedText(doc_id1), std::optional<std::string>("some text"));

  // Create a v2 stream manually: normalized text is present, original text is not.
  std::stringstream v2_stream;
  v2_stream.write("MGDS", 4);
  uint32_t v2_version = 2;
  v2_stream.write(reinterpret_cast<const char*>(&v2_version), sizeof(v2_version));
  uint32_t v2_next_id = 2;
  v2_stream.write(reinterpret_cast<const char*>(&v2_next_id), sizeof(v2_next_id));
  uint32_t v2_gtid_len = 0;
  v2_stream.write(reinterpret_cast<const char*>(&v2_gtid_len), sizeof(v2_gtid_len));
  uint64_t v2_doc_count = 1;
  v2_stream.write(reinterpret_cast<const char*>(&v2_doc_count), sizeof(v2_doc_count));
  uint32_t v2_doc_id = 1;
  v2_stream.write(reinterpret_cast<const char*>(&v2_doc_id), sizeof(v2_doc_id));
  uint32_t v2_pk_len = 3;
  v2_stream.write(reinterpret_cast<const char*>(&v2_pk_len), sizeof(v2_pk_len));
  v2_stream.write("pk1", 3);
  uint32_t v2_filter_count = 0;
  v2_stream.write(reinterpret_cast<const char*>(&v2_filter_count), sizeof(v2_filter_count));
  const std::string v2_text = "some text";
  auto v2_text_len = static_cast<uint32_t>(v2_text.size());
  v2_stream.write(reinterpret_cast<const char*>(&v2_text_len), sizeof(v2_text_len));
  v2_stream.write(v2_text.data(), static_cast<std::streamsize>(v2_text.size()));

  DocumentStore store_v2;
  auto load_v2 = store_v2.LoadFromStream(v2_stream);
  ASSERT_TRUE(load_v2.has_value());
  EXPECT_EQ(store_v2.GetNormalizedText(doc_id1), std::optional<std::string>("some text"));
  EXPECT_FALSE(store_v2.GetOriginalText(doc_id1).has_value());

  // Now create a v1-format stream manually
  // v1 format: [magic "MGDS"][version=1][next_doc_id][gtid_len=0][doc_count=1]
  //   per doc: [doc_id][pk_len][pk][filter_count=0]
  // (no doc_texts_ field)
  std::stringstream v1_stream;
  v1_stream.write("MGDS", 4);
  uint32_t v1_version = 1;
  v1_stream.write(reinterpret_cast<const char*>(&v1_version), sizeof(v1_version));
  uint32_t next_id = 2;  // next_doc_id after adding 1 doc
  v1_stream.write(reinterpret_cast<const char*>(&next_id), sizeof(next_id));
  uint32_t gtid_len = 0;
  v1_stream.write(reinterpret_cast<const char*>(&gtid_len), sizeof(gtid_len));
  uint64_t doc_count = 1;
  v1_stream.write(reinterpret_cast<const char*>(&doc_count), sizeof(doc_count));
  // Document: doc_id=1, pk="pk1", filter_count=0
  uint32_t did = 1;
  v1_stream.write(reinterpret_cast<const char*>(&did), sizeof(did));
  uint32_t pk_len = 3;
  v1_stream.write(reinterpret_cast<const char*>(&pk_len), sizeof(pk_len));
  v1_stream.write("pk1", 3);
  uint32_t filter_count = 0;
  v1_stream.write(reinterpret_cast<const char*>(&filter_count), sizeof(filter_count));

  // Load v1 stream
  DocumentStore store_v1;
  auto load_v1 = store_v1.LoadFromStream(v1_stream);
  ASSERT_TRUE(load_v1.has_value()) << "v1 snapshot should load successfully";

  // Document should exist but doc_texts_ should be empty
  EXPECT_EQ(store_v1.Size(), 1);
  EXPECT_TRUE(store_v1.GetDocId("pk1").has_value());
  auto text_v1 = store_v1.GetNormalizedText(static_cast<DocId>(1));
  EXPECT_FALSE(text_v1.has_value()) << "v1 snapshot should have no doc_texts_";
}

// =============================================================================
// UINT32_MAX wraparound tests for AddDocument and AddDocumentBatch
// =============================================================================

/**
 * @brief Test helper: DocumentStore subclass that uses protected accessors for testing
 *
 * The protected GetNextDocId()/SetNextDocId() accessors allow subclasses to set
 * the counter to values near UINT32_MAX without adding 4 billion documents.
 */
class TestableDocumentStore : public DocumentStore {
 public:
  void SetNextDocIdForTest(DocId id) { SetNextDocId(id); }
  DocId GetNextDocIdForTest() const { return GetNextDocId(); }
};

/**
 * @brief Test AddDocument UINT32_MAX boundary: assigns UINT32_MAX then errors
 *
 * When next_doc_id_ == UINT32_MAX, AddDocument should:
 * 1. Successfully assign UINT32_MAX as the DocId
 * 2. Set next_doc_id_ to 0 (sentinel)
 * 3. Return an error on the subsequent call
 */
TEST(DocumentStoreTest, AddDocument_Uint32MaxBoundary) {
  TestableDocumentStore store;

  // Position next_doc_id_ at UINT32_MAX
  store.SetNextDocIdForTest(UINT32_MAX);

  // Should succeed and assign UINT32_MAX
  auto result = store.AddDocument("pk_max");
  ASSERT_TRUE(result.has_value()) << "AddDocument should succeed at UINT32_MAX";
  EXPECT_EQ(*result, UINT32_MAX);

  // next_doc_id_ should now be 0 (sentinel)
  EXPECT_EQ(store.GetNextDocIdForTest(), 0);

  // Next call should fail with DocID exhaustion
  auto result2 = store.AddDocument("pk_overflow");
  EXPECT_FALSE(result2.has_value()) << "AddDocument should fail after UINT32_MAX is assigned";
}

/**
 * @brief Test AddDocument: next_doc_id_ == 0 returns error immediately
 */
TEST(DocumentStoreTest, AddDocument_ZeroSentinelReturnsError) {
  TestableDocumentStore store;

  // Set sentinel value
  store.SetNextDocIdForTest(0);

  auto result = store.AddDocument("pk_fail");
  EXPECT_FALSE(result.has_value()) << "AddDocument should fail when next_doc_id_ == 0";
}

/**
 * @brief A batch requiring more IDs than remain fails before consuming any ID.
 */
TEST(DocumentStoreTest, AddDocumentBatch_Uint32MaxBoundary) {
  TestableDocumentStore store;

  // Position next_doc_id_ at UINT32_MAX
  store.SetNextDocIdForTest(UINT32_MAX);

  // Batch with two new documents cannot fit in the one remaining ID.
  std::vector<DocumentStore::DocumentItem> batch;
  batch.push_back({"pk_max", {}, "", ""});
  batch.push_back({"pk_overflow", {}, "", ""});

  auto result = store.AddDocumentBatch(batch);
  EXPECT_FALSE(result.has_value()) << "AddDocumentBatch should reject a batch that cannot fit in remaining IDs";
  EXPECT_EQ(store.Size(), 0U);
  EXPECT_EQ(store.GetNextDocIdForTest(), UINT32_MAX);
}

/**
 * @brief Test AddDocumentBatch: single document at UINT32_MAX succeeds
 */
TEST(DocumentStoreTest, AddDocumentBatch_Uint32MaxSingleDoc) {
  TestableDocumentStore store;

  // Position next_doc_id_ at UINT32_MAX
  store.SetNextDocIdForTest(UINT32_MAX);

  // Single document batch should succeed
  std::vector<DocumentStore::DocumentItem> batch;
  batch.push_back({"pk_max", {}, "", ""});

  auto result = store.AddDocumentBatch(batch);
  ASSERT_TRUE(result.has_value()) << "Single-doc batch at UINT32_MAX should succeed";
  EXPECT_EQ(result->size(), 1);
  EXPECT_EQ((*result)[0], UINT32_MAX);

  // Sentinel should be set
  EXPECT_EQ(store.GetNextDocIdForTest(), 0);

  // Next batch should fail
  std::vector<DocumentStore::DocumentItem> batch2;
  batch2.push_back({"pk_next", {}, "", ""});
  auto result2 = store.AddDocumentBatch(batch2);
  EXPECT_FALSE(result2.has_value()) << "Batch after UINT32_MAX should fail";
}

/**
 * @brief Test AddDocumentBatch: duplicate at UINT32_MAX does not consume the ID
 */
TEST(DocumentStoreTest, AddDocumentBatch_DuplicateAtUint32Max) {
  TestableDocumentStore store;

  // Add a document first via normal path
  store.SetNextDocIdForTest(1);
  auto pre = store.AddDocument("pk_existing");
  ASSERT_TRUE(pre.has_value());

  // Position next_doc_id_ at UINT32_MAX
  store.SetNextDocIdForTest(UINT32_MAX);

  // Batch: duplicate (should return existing ID) + new (should get UINT32_MAX)
  std::vector<DocumentStore::DocumentItem> batch;
  batch.push_back({"pk_existing", {}, "", ""});  // Duplicate - returns existing DocId
  batch.push_back({"pk_max", {}, "", ""});       // New - should get UINT32_MAX

  auto result = store.AddDocumentBatch(batch);
  ASSERT_TRUE(result.has_value()) << "Batch with duplicate + new at UINT32_MAX should succeed";
  EXPECT_EQ(result->size(), 2);
  EXPECT_EQ((*result)[0], *pre);        // Existing DocId for duplicate
  EXPECT_EQ((*result)[1], UINT32_MAX);  // Last valid DocId for new document

  // Sentinel should be set after using UINT32_MAX
  EXPECT_EQ(store.GetNextDocIdForTest(), 0);
}

// ============================================================
// SetStoreTexts / IsStoreTextsEnabled tests
// ============================================================

TEST(DocumentStoreTest, IsStoreTextsEnabledDefault) {
  DocumentStore store;
  EXPECT_TRUE(store.IsStoreTextsEnabled());
}

TEST(DocumentStoreTest, SetStoreTextsFalseDisablesTextStorage) {
  DocumentStore store;
  store.SetStoreTexts(false);
  EXPECT_FALSE(store.IsStoreTextsEnabled());

  // Add document with normalized text
  auto doc_id = store.AddDocument("pk1", {}, "hello world");
  ASSERT_TRUE(doc_id.has_value());

  // Text should NOT be stored
  auto text = store.GetNormalizedText(*doc_id);
  EXPECT_FALSE(text.has_value());
}

TEST(DocumentStoreTest, SetStoreTextsTrueEnablesTextStorage) {
  DocumentStore store;
  store.SetStoreTexts(true);

  auto doc_id = store.AddDocument("pk1", {}, "hello world");
  ASSERT_TRUE(doc_id.has_value());

  // Text should be stored
  auto text = store.GetNormalizedText(*doc_id);
  ASSERT_TRUE(text.has_value());
  EXPECT_EQ(text.value(), "hello world");
}

TEST(DocumentStoreTest, SetStoreTextsFalseBatchSkipsText) {
  DocumentStore store;
  store.SetStoreTexts(false);

  std::vector<DocumentStore::DocumentItem> batch;
  batch.push_back({"pk1", {}, "text1", ""});
  batch.push_back({"pk2", {}, "text2", ""});

  auto result = store.AddDocumentBatch(batch);
  ASSERT_TRUE(result.has_value());

  // No text should be stored
  EXPECT_FALSE(store.GetNormalizedText((*result)[0]).has_value());
  EXPECT_FALSE(store.GetNormalizedText((*result)[1]).has_value());
}

/**
 * @brief Test GetFilterValuesBatchMultiColumn retrieves multiple columns in one call
 */
TEST(DocumentStoreTest, GetFilterValuesBatchMultiColumn) {
  DocumentStore store;

  FilterMap filters1;
  filters1["status"] = int32_t{1};
  filters1["score"] = double{3.14};
  filters1["name"] = std::string("alice");

  FilterMap filters2;
  filters2["status"] = int32_t{2};
  filters2["score"] = double{2.71};
  // name deliberately missing for doc2

  auto id1 = store.AddDocument("pk1", filters1);
  auto id2 = store.AddDocument("pk2", filters2);
  ASSERT_TRUE(id1.has_value());
  ASSERT_TRUE(id2.has_value());

  std::vector<DocId> doc_ids = {*id1, *id2};
  std::vector<std::string> columns = {"status", "score", "name"};

  auto results = store.GetFilterValuesBatchMultiColumn(doc_ids, columns);
  ASSERT_EQ(results.size(), 3);  // 3 columns

  // Column 0: "status"
  ASSERT_EQ(results[0].size(), 2);
  ASSERT_TRUE(results[0][0].has_value());
  EXPECT_EQ(std::get<int32_t>(*results[0][0]), 1);
  ASSERT_TRUE(results[0][1].has_value());
  EXPECT_EQ(std::get<int32_t>(*results[0][1]), 2);

  // Column 1: "score"
  ASSERT_EQ(results[1].size(), 2);
  ASSERT_TRUE(results[1][0].has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(*results[1][0]), 3.14);
  ASSERT_TRUE(results[1][1].has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(*results[1][1]), 2.71);

  // Column 2: "name" (missing for doc2)
  ASSERT_EQ(results[2].size(), 2);
  ASSERT_TRUE(results[2][0].has_value());
  EXPECT_EQ(std::get<std::string>(*results[2][0]), "alice");
  EXPECT_FALSE(results[2][1].has_value());  // doc2 has no "name" filter
}

/**
 * @brief Test GetFilterValuesBatchMultiColumn with empty inputs
 */
TEST(DocumentStoreTest, GetFilterValuesBatchMultiColumnEmpty) {
  DocumentStore store;

  // Empty doc_ids
  auto result1 = store.GetFilterValuesBatchMultiColumn({}, {"col1"});
  ASSERT_EQ(result1.size(), 1);
  EXPECT_TRUE(result1[0].empty());

  // Empty columns
  auto result2 = store.GetFilterValuesBatchMultiColumn({1, 2}, {});
  EXPECT_TRUE(result2.empty());
}

/**
 * @brief Test GetFilterValuesBatchMultiColumn with non-existent doc_ids
 */
TEST(DocumentStoreTest, GetFilterValuesBatchMultiColumnMissingDocs) {
  DocumentStore store;

  FilterMap filters;
  filters["x"] = int32_t{10};
  auto id1 = store.AddDocument("pk1", filters);
  ASSERT_TRUE(id1.has_value());

  std::vector<DocId> doc_ids = {*id1, 999};  // 999 does not exist
  std::vector<std::string> columns = {"x"};

  auto results = store.GetFilterValuesBatchMultiColumn(doc_ids, columns);
  ASSERT_EQ(results.size(), 1);
  ASSERT_EQ(results[0].size(), 2);
  ASSERT_TRUE(results[0][0].has_value());
  EXPECT_EQ(std::get<int32_t>(*results[0][0]), 10);
  EXPECT_FALSE(results[0][1].has_value());  // doc 999 does not exist
}

// =============================================================================
// AddDocument consistency tests (exception safety)
// =============================================================================

/**
 * @brief Test that AddDocument maintains mapping consistency
 *
 * When a document is added, both pk->DocId and DocId->pk mappings must be
 * consistent. A duplicate primary key should return the existing DocId
 * without creating a new one.
 */
TEST(DocumentStoreTest, AddDocumentMaintainsConsistency) {
  DocumentStore store;
  FilterMap filters;

  auto result = store.AddDocument("pk1", filters, "text1");
  ASSERT_TRUE(result.has_value());
  DocId doc1 = *result;

  // Duplicate returns same DocId
  auto result2 = store.AddDocument("pk1", filters, "text1");
  ASSERT_TRUE(result2.has_value());
  EXPECT_EQ(*result2, doc1);

  // Different key gets different DocId
  auto result3 = store.AddDocument("pk2", filters, "text2");
  ASSERT_TRUE(result3.has_value());
  EXPECT_NE(*result3, doc1);

  // Verify bidirectional mapping consistency
  auto pk_for_doc1 = store.GetPrimaryKey(doc1);
  ASSERT_TRUE(pk_for_doc1.has_value());
  EXPECT_EQ(*pk_for_doc1, "pk1");

  auto docid_for_pk1 = store.GetDocId("pk1");
  ASSERT_TRUE(docid_for_pk1.has_value());
  EXPECT_EQ(*docid_for_pk1, doc1);

  auto pk_for_doc2 = store.GetPrimaryKey(*result3);
  ASSERT_TRUE(pk_for_doc2.has_value());
  EXPECT_EQ(*pk_for_doc2, "pk2");

  auto docid_for_pk2 = store.GetDocId("pk2");
  ASSERT_TRUE(docid_for_pk2.has_value());
  EXPECT_EQ(*docid_for_pk2, *result3);

  // Size should reflect only unique documents
  EXPECT_EQ(store.Size(), 2);
}

/**
 * @brief Test that AddDocument with normalized text stores text correctly
 *
 * Verifies the three-argument AddDocument overload stores the normalized
 * text and that it can be retrieved consistently.
 */
TEST(DocumentStoreTest, AddDocumentWithNormalizedTextConsistency) {
  DocumentStore store;
  FilterMap filters;
  filters["status"] = static_cast<int64_t>(1);

  auto result = store.AddDocument("pk1", filters, "normalized hello world");
  ASSERT_TRUE(result.has_value());
  DocId doc1 = *result;

  // Verify document, filters, and text are all retrievable
  auto doc = store.GetDocument(doc1);
  ASSERT_TRUE(doc.has_value());
  EXPECT_EQ(doc->primary_key, "pk1");

  auto text = store.GetNormalizedText(doc1);
  ASSERT_TRUE(text.has_value());
  EXPECT_EQ(*text, "normalized hello world");

  auto status = store.GetFilterValue(doc1, "status");
  ASSERT_TRUE(status.has_value());
  EXPECT_EQ(std::get<int64_t>(*status), 1);
}

TEST(DocumentStoreTest, OriginalTextSurvivesBatchLookupAndSerialization) {
  DocumentStore store;
  auto doc_id = store.AddDocument("pk-original", {}, "tokyo tower", "Tokyo ＴＯＷＥＲ");
  ASSERT_TRUE(doc_id.has_value());

  EXPECT_EQ(store.GetOriginalText(*doc_id), std::optional<std::string>("Tokyo ＴＯＷＥＲ"));
  auto batch = store.GetOriginalTextBatch({*doc_id, 999});
  ASSERT_EQ(batch.size(), 2);
  EXPECT_EQ(batch[0], std::optional<std::string>("Tokyo ＴＯＷＥＲ"));
  EXPECT_FALSE(batch[1].has_value());

  std::stringstream stream;
  ASSERT_TRUE(store.SaveToStream(stream, "gtid-original"));
  DocumentStore restored;
  std::string gtid;
  ASSERT_TRUE(restored.LoadFromStream(stream, &gtid).has_value());
  EXPECT_EQ(gtid, "gtid-original");
  EXPECT_EQ(restored.GetNormalizedText(*doc_id), std::optional<std::string>("tokyo tower"));
  EXPECT_EQ(restored.GetOriginalText(*doc_id), std::optional<std::string>("Tokyo ＴＯＷＥＲ"));
}

TEST(DocumentStoreTest, PrimaryKeyDocIdOrderValidForMonotonicNumericKeys) {
  DocumentStore store;

  ASSERT_TRUE(store.AddDocument("1").has_value());
  ASSERT_TRUE(store.AddDocument("2").has_value());
  ASSERT_TRUE(store.AddDocument("10").has_value());

  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());
}

TEST(DocumentStoreTest, PrimaryKeyDocIdOrderInvalidatedByNonNumericKey) {
  DocumentStore store;

  ASSERT_TRUE(store.AddDocument("1").has_value());
  ASSERT_TRUE(store.AddDocument("pk2").has_value());

  EXPECT_FALSE(store.IsPrimaryKeyDocIdOrderValid());
}

TEST(DocumentStoreTest, PrimaryKeyDocIdOrderInvalidatedByOutOfOrderNumericKey) {
  DocumentStore store;

  ASSERT_TRUE(store.AddDocument("10").has_value());
  ASSERT_TRUE(store.AddDocument("2").has_value());

  EXPECT_FALSE(store.IsPrimaryKeyDocIdOrderValid());
}

TEST(DocumentStoreTest, PrimaryKeyDocIdOrderKeptByRemoveAndResetByClear) {
  DocumentStore store;

  auto doc_id = store.AddDocument("1");
  ASSERT_TRUE(doc_id.has_value());
  ASSERT_TRUE(store.AddDocument("2").has_value());

  EXPECT_TRUE(store.RemoveDocument(*doc_id));
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());

  auto out_of_order = store.AddDocument("1");
  ASSERT_TRUE(out_of_order.has_value());
  EXPECT_FALSE(store.IsPrimaryKeyDocIdOrderValid());
  EXPECT_TRUE(store.RemoveDocument(*out_of_order));
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());

  ASSERT_TRUE(store.AddDocument("3").has_value());
  ASSERT_TRUE(store.AddDocument("x").has_value());
  EXPECT_FALSE(store.IsPrimaryKeyDocIdOrderValid());

  store.Clear();
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());
  ASSERT_TRUE(store.AddDocument("1").has_value());
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());
}

TEST(DocumentStoreTest, VisitNormalizedTextChunksBoundsChunkSizeAndPreservesDocIdOrder) {
  DocumentStore store;
  constexpr size_t kDocumentCount = 4097;
  constexpr size_t kChunkSize = 31;

  std::vector<DocumentStore::DocumentItem> documents;
  documents.reserve(kDocumentCount);
  for (size_t i = 0; i < kDocumentCount; ++i) {
    documents.push_back({std::to_string(i + 1), {}, "normalized-" + std::to_string(i), ""});
  }
  auto added = store.AddDocumentBatch(documents);
  ASSERT_TRUE(added.has_value());
  ASSERT_EQ(added->size(), kDocumentCount);

  std::vector<DocId> visited;
  size_t callback_count = 0;
  store.VisitNormalizedTextChunks(kChunkSize, [&](const std::vector<DocumentStore::NormalizedTextView>& chunk) {
    ++callback_count;
    EXPECT_LE(chunk.size(), kChunkSize);
    for (const auto& entry : chunk) {
      visited.push_back(entry.doc_id);
    }
    return true;
  });

  EXPECT_GT(callback_count, 1);
  EXPECT_EQ(visited, *added);
}

TEST(DocumentStoreTest, VisitNormalizedTextChunksPassesStoredTextInPlaceAndStopsOnRequest) {
  DocumentStore store;
  ASSERT_TRUE(store.AddDocument("1", {}, "one").has_value());
  ASSERT_TRUE(store.AddDocument("2", {}, "two").has_value());

  std::vector<const char*> addresses;
  for (int walk = 0; walk < 2; ++walk) {
    size_t callback_count = 0;
    store.VisitNormalizedTextChunks(1, [&](const std::vector<DocumentStore::NormalizedTextView>& chunk) {
      ++callback_count;
      EXPECT_EQ(chunk.size(), 1U);
      EXPECT_EQ(chunk.front().text, "one");
      addresses.push_back(chunk.front().text.data());
      return false;
    });
    EXPECT_EQ(callback_count, 1U);
  }
  ASSERT_EQ(addresses.size(), 2U);
  EXPECT_EQ(addresses[0], addresses[1]);
}

TEST(DocumentStoreTest, VisitNormalizedTextChunksHandlesSparseIdsAtExhaustedHighWaterMark) {
  TestableDocumentStore store;
  const auto first = store.AddDocument("first", {}, "first text");
  const auto removed = store.AddDocument("removed", {}, "removed text");
  ASSERT_TRUE(first.has_value());
  ASSERT_TRUE(removed.has_value());

  store.SetNextDocIdForTest(UINT32_MAX);
  const auto last = store.AddDocument("last", {}, "last text");
  ASSERT_TRUE(last.has_value());
  EXPECT_EQ(*last, UINT32_MAX);
  EXPECT_TRUE(store.RemoveDocument(*removed));

  // SetNormalizedText historically allowed keys without a live document; the
  // high-water-bounded walk must continue to include those stored texts.
  store.SetNormalizedText(3, "orphan text");

  std::vector<DocId> visited;
  size_t callback_count = 0;
  store.VisitNormalizedTextChunks(2, [&](const std::vector<DocumentStore::NormalizedTextView>& chunk) {
    ++callback_count;
    EXPECT_LE(chunk.size(), 2U);
    for (const auto& entry : chunk) {
      visited.push_back(entry.doc_id);
    }
    return true;
  });

  EXPECT_EQ(callback_count, 2U);
  EXPECT_EQ(visited, (std::vector<DocId>{*first, 3, UINT32_MAX}));
}

TEST(DocumentStoreTest, CountNormalizedTextsMatchesCountingCopies) {
  DocumentStore store;
  EXPECT_EQ(store.CountNormalizedTexts().documents, 0U);
  const std::vector<std::string> texts{"glass", "ガラス", "", "a漢😀"};
  // Several chunks, with documents that store no text and removed ones between them.
  for (int i = 0; i < 5000; ++i) {
    ASSERT_TRUE(store.AddDocument(std::to_string(i), {}, texts[static_cast<size_t>(i) % texts.size()]));
  }
  for (DocId doc_id = 1; doc_id < 5000; doc_id += 7) {
    ASSERT_TRUE(store.RemoveDocument(doc_id));
  }

  uint64_t code_points = 0;
  uint64_t documents = 0;
  for (const auto& text : store.GetNormalizedTextBatch(store.GetAllDocIds())) {
    if (text.has_value() && !text->empty()) {
      code_points += mygramdb::utils::CountCodePoints(*text);
      ++documents;
    }
  }
  const auto totals = store.CountNormalizedTexts();
  EXPECT_EQ(totals.code_points, code_points);
  EXPECT_EQ(totals.documents, documents);
}

#ifndef NDEBUG
TEST(DocumentStoreDeathTest, VisitNormalizedTextChunksVisitorMustNotWriteToItsStore) {
  DocumentStore store;
  DocumentStore other;
  const auto doc_id = store.AddDocument("1", {}, "one");
  ASSERT_TRUE(doc_id.has_value());
  const auto visit = [&](DocumentStore& written) {
    store.VisitNormalizedTextChunks(1, [&](const std::vector<DocumentStore::NormalizedTextView>& /*chunk*/) {
      written.SetNormalizedText(*doc_id, "changed");
      return true;
    });
  };
  EXPECT_DEATH(visit(store), "text_visit_store_");
  visit(other);
  EXPECT_EQ(other.GetNormalizedText(*doc_id), std::optional<std::string>("changed"));
  store.SetNormalizedText(*doc_id, "after the walk");
  EXPECT_EQ(store.GetNormalizedText(*doc_id), std::optional<std::string>("after the walk"));
}
#endif

/// A writer queued during one chunk gets the store before a later chunk, and the walk then
/// neither returns the document it removed nor the one it added.
TEST(DocumentStoreTest, VisitNormalizedTextChunksSkipsDeletedAndLaterAddedIds) {
  DocumentStore store;
  constexpr DocId kDocumentCount = 5000;
  for (DocId i = 1; i <= kDocumentCount; ++i) {
    ASSERT_TRUE(store.AddDocument(std::to_string(i), {}, "text").has_value());
  }

  std::vector<DocId> visited;
  std::atomic<bool> writer_started{false};
  std::optional<DocId> later;
  std::thread writer;
  store.VisitNormalizedTextChunks(1, [&](const std::vector<DocumentStore::NormalizedTextView>& chunk) {
    visited.push_back(chunk.front().doc_id);
    if (!writer.joinable()) {
      writer = std::thread([&] {
        writer_started = true;
        if (const auto added = store.AddDocument("later", {}, "later text")) {
          later = *added;
        }
        EXPECT_TRUE(store.RemoveDocument(kDocumentCount));
      });
      while (!writer_started) {
        std::this_thread::yield();
      }
      // Let the writer reach the store lock, which this visitor holds shared.
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return true;
  });
  writer.join();

  EXPECT_EQ(later, std::optional<DocId>(kDocumentCount + 1));
  std::vector<DocId> expected(kDocumentCount - 1);
  std::iota(expected.begin(), expected.end(), DocId{1});
  EXPECT_EQ(visited, expected);
}

/**
 * @brief VisitNormalizedTextsFor reproduces GetNormalizedTextBatch without
 *        materializing every candidate's text at once
 *
 * Verification and BM25 scoring walk the whole candidate set, so copying every
 * text up front duplicates a large fraction of the corpus. The bounded walk has
 * to report the same documents, in the same order, including missing documents
 * and repeated DocIds.
 */
TEST(DocumentStoreTest, VisitNormalizedTextsForMatchesBatchWithBoundedChunks) {
  DocumentStore store;
  constexpr size_t kDocumentCount = 500;
  std::vector<DocumentStore::DocumentItem> documents;
  documents.reserve(kDocumentCount);
  for (size_t i = 0; i < kDocumentCount; ++i) {
    documents.push_back({std::to_string(i + 1), {}, "normalized-" + std::to_string(i), ""});
  }
  auto added = store.AddDocumentBatch(documents);
  ASSERT_TRUE(added.has_value());

  // Include a repeated DocId and one that was never stored.
  std::vector<DocId> requested = *added;
  requested.push_back(added->front());
  requested.push_back(1'000'000);

  const auto batch = store.GetNormalizedTextBatch(requested);
  ASSERT_EQ(batch.size(), requested.size());

  constexpr size_t kChunkSize = 7;
  std::vector<size_t> visited_indices;
  std::vector<DocId> visited_ids;
  std::vector<std::optional<std::string>> visited_texts;
  store.VisitNormalizedTextsFor(requested, kChunkSize, [&](size_t index, DocId doc_id, const std::string* text) {
    visited_indices.push_back(index);
    visited_ids.push_back(doc_id);
    visited_texts.emplace_back(text != nullptr ? std::optional<std::string>(*text) : std::nullopt);
    return true;
  });

  ASSERT_EQ(visited_ids.size(), requested.size());
  EXPECT_EQ(visited_ids, requested);
  EXPECT_EQ(visited_texts, batch);
  for (size_t i = 0; i < visited_indices.size(); ++i) {
    EXPECT_EQ(visited_indices[i], i);
  }
  EXPECT_FALSE(visited_texts.back().has_value()) << "an unknown DocId must be reported as absent";
}

/**
 * @brief Returning false stops the walk without visiting later chunks
 */
TEST(DocumentStoreTest, VisitNormalizedTextsForStopsWhenVisitorReturnsFalse) {
  DocumentStore store;
  std::vector<DocumentStore::DocumentItem> documents;
  documents.reserve(20);
  for (size_t i = 0; i < 20; ++i) {
    documents.push_back({std::to_string(i + 1), {}, "text-" + std::to_string(i), ""});
  }
  auto added = store.AddDocumentBatch(documents);
  ASSERT_TRUE(added.has_value());

  size_t visits = 0;
  store.VisitNormalizedTextsFor(*added, 4, [&](size_t /*index*/, DocId /*doc_id*/, const std::string* /*text*/) {
    ++visits;
    return visits < 5;
  });
  EXPECT_EQ(visits, 5);

  // Degenerate arguments visit nothing rather than reading out of range.
  size_t never = 0;
  auto count_visit = [&](size_t /*index*/, DocId /*doc_id*/, const std::string* /*text*/) {
    ++never;
    return true;
  };
  store.VisitNormalizedTextsFor(*added, 0, count_visit);
  store.VisitNormalizedTextsFor({}, 4, count_visit);
  EXPECT_EQ(never, 0);
}

/**
 * @brief Interned filter columns preserve every value-access path
 *
 * Column names are stored once per store rather than once per (document,
 * column) pair, so the interning has to be invisible through GetDocument, the
 * batch accessors, the multi-column accessor, the unindexed NULL scan and the
 * update/remove paths — including columns that only some documents carry and
 * names that were never seen at all.
 */
TEST(DocumentStoreTest, InternedFilterColumnsPreserveAllValueAccessPaths) {
  DocumentStore store;

  auto first = store.AddDocument(
      "pk1",
      {{"status", FilterValue{int64_t{1}}}, {"name", FilterValue{std::string("alice")}}, {"score", FilterValue{85.5}}},
      "alice");
  auto second = store.AddDocument("pk2", {{"status", FilterValue{int64_t{2}}}}, "bob");
  auto third = store.AddDocument("pk3", {}, "carol");
  ASSERT_TRUE(first.has_value());
  ASSERT_TRUE(second.has_value());
  ASSERT_TRUE(third.has_value());

  // Single-document access returns the full name-keyed map.
  const auto document = store.GetDocument(*first);
  ASSERT_TRUE(document.has_value());
  ASSERT_EQ(document->filters.size(), 3U);
  EXPECT_EQ(document->filters.at("name"), FilterValue{std::string("alice")});
  EXPECT_EQ(document->filters.at("status"), FilterValue{int64_t{1}});
  EXPECT_EQ(document->filters.at("score"), FilterValue{85.5});

  // Single-value access, including a column this document lacks and a column
  // the store has never seen.
  EXPECT_EQ(store.GetFilterValue(*first, "status"), std::optional<FilterValue>(FilterValue{int64_t{1}}));
  EXPECT_FALSE(store.GetFilterValue(*second, "name").has_value());
  EXPECT_FALSE(store.GetFilterValue(*first, "never_seen").has_value());
  EXPECT_FALSE(store.GetFilterValue(*third, "status").has_value());

  // Batch accessors keep the requested order and report absences as nullopt.
  const std::vector<DocId> requested{*first, *second, *third, 999999};
  const auto status_batch = store.GetFilterValuesBatch(requested, "status");
  ASSERT_EQ(status_batch.size(), requested.size());
  EXPECT_EQ(status_batch[0], std::optional<FilterValue>(FilterValue{int64_t{1}}));
  EXPECT_EQ(status_batch[1], std::optional<FilterValue>(FilterValue{int64_t{2}}));
  EXPECT_FALSE(status_batch[2].has_value());
  EXPECT_FALSE(status_batch[3].has_value());
  EXPECT_EQ(store.GetFilterValuesBatch(requested, "never_seen").size(), requested.size());

  const auto multi = store.GetFilterValuesBatchMultiColumn(requested, {"status", "name", "never_seen"});
  ASSERT_EQ(multi.size(), 3U);
  ASSERT_EQ(multi[0].size(), requested.size());
  EXPECT_EQ(multi[0][1], std::optional<FilterValue>(FilterValue{int64_t{2}}));
  EXPECT_EQ(multi[1][0], std::optional<FilterValue>(FilterValue{std::string("alice")}));
  EXPECT_FALSE(multi[1][1].has_value());
  EXPECT_FALSE(multi[2][0].has_value());

  // Updating replaces the whole value set, including dropping a column.
  ASSERT_TRUE(store.UpdateDocument(*first, {{"status", FilterValue{int64_t{9}}}}));
  EXPECT_EQ(store.GetFilterValue(*first, "status"), std::optional<FilterValue>(FilterValue{int64_t{9}}));
  EXPECT_FALSE(store.GetFilterValue(*first, "name").has_value());

  // The unindexed NULL scan resolves through the same interned id.
  ASSERT_TRUE(store.UpdateDocument(*second, {{"status", FilterValue{std::monostate{}}}}));
  EXPECT_EQ(store.FilterByValue("status", FilterValue{std::monostate{}}), (std::vector<DocId>{*second}));
  EXPECT_TRUE(store.FilterByValue("never_seen", FilterValue{std::monostate{}}).empty());

  EXPECT_TRUE(store.RemoveDocument(*first));
  EXPECT_FALSE(store.GetFilterValue(*first, "status").has_value());
}

/**
 * @brief Interned column ids survive a save/load round trip
 *
 * The ids are private to one store, so a snapshot has to keep writing the names
 * and the loading store has to rebuild its own name table.
 */
TEST(DocumentStoreTest, InternedFilterColumnsRoundTripThroughSnapshot) {
  DocumentStore source;
  ASSERT_TRUE(
      source.AddDocument("pk1", {{"alpha", FilterValue{int64_t{1}}}, {"beta", FilterValue{std::string("x")}}}, "first")
          .has_value());
  ASSERT_TRUE(source.AddDocument("pk2", {{"beta", FilterValue{std::string("y")}}}, "second").has_value());

  std::stringstream buffer;
  ASSERT_TRUE(source.SaveToStream(buffer, "gtid-1").has_value());

  // Load into a store that already interned a different column, so the loaded
  // ids cannot accidentally reuse the pre-existing table.
  DocumentStore target;
  ASSERT_TRUE(target.AddDocument("other", {{"unrelated", FilterValue{int64_t{7}}}}, "other").has_value());
  ASSERT_TRUE(target.LoadFromStream(buffer).has_value());

  const auto doc1 = target.GetDocId("pk1");
  const auto doc2 = target.GetDocId("pk2");
  ASSERT_TRUE(doc1.has_value());
  ASSERT_TRUE(doc2.has_value());
  EXPECT_EQ(target.GetFilterValue(*doc1, "alpha"), std::optional<FilterValue>(FilterValue{int64_t{1}}));
  EXPECT_EQ(target.GetFilterValue(*doc1, "beta"), std::optional<FilterValue>(FilterValue{std::string("x")}));
  EXPECT_EQ(target.GetFilterValue(*doc2, "beta"), std::optional<FilterValue>(FilterValue{std::string("y")}));
  EXPECT_FALSE(target.GetFilterValue(*doc2, "alpha").has_value());
  EXPECT_FALSE(target.GetDocId("other").has_value()) << "loading replaces the previous contents";
}
