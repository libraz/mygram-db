/**
 * @file document_store_batch_test.cpp
 * @brief Batch operations of DocumentStore: adding documents and reading filter values
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "storage/document_store.h"
#include "storage/dump_format_limits.h"

using namespace mygramdb::storage;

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
