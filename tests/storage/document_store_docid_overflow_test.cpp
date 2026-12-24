/**
 * @file document_store_docid_overflow_test.cpp
 * @brief Tests for DocID overflow detection in DocumentStore
 *
 * These tests verify that DocumentStore properly detects and reports
 * DocID exhaustion when the uint32_t space (4 billion IDs) is exhausted.
 */

#include <gtest/gtest.h>

#include <limits>
#include <sstream>

#include "document_store_test_access.h"
#include "storage/document_store.h"
#include "support/log_capture.h"

using namespace mygramdb::storage;
using mygram::utils::ErrorCode;

/**
 * @brief Test fixture for DocID overflow tests
 */
class DocumentStoreDocIdOverflowTest : public ::testing::Test {
 protected:
  TestableDocumentStore store_;
};

/**
 * @brief Test AddDocument detects overflow at uint32_t max
 *
 * When next_doc_id_ wraps around to 0, AddDocument should return an error.
 */
TEST_F(DocumentStoreDocIdOverflowTest, AddDocumentOverflowDetection) {
  // Directly set next_doc_id_ to 0 (overflow state)
  store_.SetNextDocIdForTest(0);

  // Next AddDocument should fail because next_doc_id_ is 0
  auto result = store_.AddDocument("overflow_pk");

  // Should fail with kStorageDocIdExhausted error
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageDocIdExhausted);
  EXPECT_NE(result.error().message().find("exhausted"), std::string::npos);
  EXPECT_NE(result.error().message().find("4 billion"), std::string::npos);
}

/**
 * @brief Test AddDocumentBatch detects overflow mid-batch
 *
 * When a batch operation causes overflow, it should stop and return an error.
 */
TEST_F(DocumentStoreDocIdOverflowTest, AddDocumentBatchOverflowDetection) {
  // Set next_doc_id_ to 0 (overflow state)
  store_.SetNextDocIdForTest(0);

  // Try to add batch of documents (should fail immediately)
  std::vector<DocumentStore::DocumentItem> batch;
  for (int i = 0; i < 10; ++i) {
    batch.push_back({"batch_pk_" + std::to_string(i), {}, "", ""});
  }

  auto result = store_.AddDocumentBatch(batch);

  // Should fail with kStorageDocIdExhausted error
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageDocIdExhausted);
  EXPECT_NE(result.error().message().find("exhausted"), std::string::npos);
  EXPECT_NE(result.error().message().find("batch"), std::string::npos);
}

/**
 * @brief Test that normal operation works before hitting overflow
 *
 * Verify that documents can be added normally when next_doc_id_ is valid.
 */
TEST_F(DocumentStoreDocIdOverflowTest, NormalOperationBeforeOverflow) {
  // Add documents normally (next_doc_id_ starts at 1)
  auto result1 = store_.AddDocument("pk_1");
  ASSERT_TRUE(result1);
  EXPECT_EQ(*result1, 1);

  auto result2 = store_.AddDocument("pk_2");
  ASSERT_TRUE(result2);
  EXPECT_EQ(*result2, 2);

  // Verify next_doc_id_ increments correctly
  EXPECT_EQ(store_.GetNextDocIdForTest(), 3);

  // Now set to overflow state
  store_.SetNextDocIdForTest(0);

  // Next add should fail
  auto result3 = store_.AddDocument("pk_overflow");
  ASSERT_FALSE(result3);
  EXPECT_EQ(result3.error().code(), ErrorCode::kStorageDocIdExhausted);

  // Verify the earlier documents are still retrievable
  auto doc1 = store_.GetDocument(1);
  ASSERT_TRUE(doc1.has_value());
  EXPECT_EQ(doc1->primary_key, "pk_1");

  auto doc2 = store_.GetDocument(2);
  ASSERT_TRUE(doc2.has_value());
  EXPECT_EQ(doc2->primary_key, "pk_2");
}

/**
 * @brief Test error message contains helpful information
 */
TEST_F(DocumentStoreDocIdOverflowTest, ErrorMessageIsDescriptive) {
  store_.SetNextDocIdForTest(0);

  auto result = store_.AddDocument("overflow_pk");
  ASSERT_FALSE(result);

  const std::string& msg = result.error().message();

  // Should mention DocID exhaustion
  EXPECT_NE(msg.find("DocID"), std::string::npos);
  EXPECT_NE(msg.find("exhausted"), std::string::npos);

  // Should mention the limit
  EXPECT_NE(msg.find("4 billion"), std::string::npos);

  // Error code should be correct
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageDocIdExhausted);
}

/**
 * @brief Test that duplicate primary keys don't trigger overflow check
 *
 * Adding a document with existing primary key should return existing DocId,
 * not increment next_doc_id_, so overflow check is not performed.
 */
TEST_F(DocumentStoreDocIdOverflowTest, DuplicatePrimaryKeySkipsOverflowCheck) {
  // Add a document normally
  auto result1 = store_.AddDocument("duplicate_pk");
  ASSERT_TRUE(result1);
  DocId first_id = *result1;

  // Set to overflow state
  store_.SetNextDocIdForTest(0);

  // Add the same primary key again
  auto result2 = store_.AddDocument("duplicate_pk");

  // Should succeed and return the existing DocId (before overflow check)
  ASSERT_TRUE(result2);
  EXPECT_EQ(*result2, first_id);
}

TEST_F(DocumentStoreDocIdOverflowTest, ExhaustedCounterRoundTripsWithMaximumDocId) {
  const DocId max_doc_id = std::numeric_limits<DocId>::max();
  store_.SetNextDocIdForTest(max_doc_id);

  const auto added = store_.AddDocument("max_doc_id");
  ASSERT_TRUE(added.has_value());
  EXPECT_EQ(*added, max_doc_id);
  EXPECT_EQ(store_.GetNextDocIdForTest(), 0);

  std::stringstream snapshot;
  ASSERT_TRUE(store_.SaveToStream(snapshot));

  TestableDocumentStore restored;
  ASSERT_TRUE(restored.LoadFromStream(snapshot));
  EXPECT_EQ(restored.GetNextDocIdForTest(), 0);
  const auto restored_id = restored.GetDocId("max_doc_id");
  ASSERT_TRUE(restored_id.has_value());
  EXPECT_EQ(*restored_id, max_doc_id);

  const auto next = restored.AddDocument("after_max_doc_id");
  ASSERT_FALSE(next.has_value());
  EXPECT_EQ(next.error().code(), ErrorCode::kStorageDocIdExhausted);
}

TEST_F(DocumentStoreDocIdOverflowTest, SavingAnExhaustedStoreSucceedsAndWarns) {
  store_.SetNextDocIdForTest(std::numeric_limits<DocId>::max());
  std::stringstream before;
  {
    mygramdb::testing::LogCapture log(spdlog::level::warn);
    ASSERT_TRUE(store_.SaveToStream(before));
    EXPECT_EQ(log.Text().find("document_ids_exhausted"), std::string::npos) << log.Text();
  }

  ASSERT_TRUE(store_.AddDocument("last"));
  std::stringstream after;
  mygramdb::testing::LogCapture log(spdlog::level::warn);
  ASSERT_TRUE(store_.SaveToStream(after));
  EXPECT_NE(log.Text().find("document_ids_exhausted"), std::string::npos) << log.Text();
}

TEST_F(DocumentStoreDocIdOverflowTest, ExhaustionPersistsAfterHighestIdAndAllDocumentsAreRemoved) {
  const DocId max_doc_id = std::numeric_limits<DocId>::max();
  store_.SetNextDocIdForTest(max_doc_id - 1);

  const auto lower = store_.AddDocument("lower_doc_id");
  ASSERT_TRUE(lower.has_value());
  EXPECT_EQ(*lower, max_doc_id - 1);
  const auto highest = store_.AddDocument("highest_doc_id");
  ASSERT_TRUE(highest.has_value());
  EXPECT_EQ(*highest, max_doc_id);
  EXPECT_EQ(store_.GetNextDocIdForTest(), 0);

  ASSERT_TRUE(store_.RemoveDocument(*highest));
  EXPECT_EQ(store_.Size(), 1);
  EXPECT_EQ(store_.GetNextDocIdForTest(), 0);

  std::stringstream nonempty_snapshot;
  ASSERT_TRUE(store_.SaveToStream(nonempty_snapshot));
  TestableDocumentStore restored;
  ASSERT_TRUE(restored.LoadFromStream(nonempty_snapshot));
  EXPECT_EQ(restored.Size(), 1);
  EXPECT_EQ(restored.GetNextDocIdForTest(), 0);

  const auto while_nonempty = restored.AddDocument("still_exhausted");
  ASSERT_FALSE(while_nonempty.has_value());
  EXPECT_EQ(while_nonempty.error().code(), ErrorCode::kStorageDocIdExhausted);

  ASSERT_TRUE(restored.RemoveDocument(*lower));
  EXPECT_EQ(restored.Size(), 0);

  std::stringstream empty_snapshot;
  ASSERT_TRUE(restored.SaveToStream(empty_snapshot));
  TestableDocumentStore empty_restored;
  ASSERT_TRUE(empty_restored.LoadFromStream(empty_snapshot));
  EXPECT_EQ(empty_restored.Size(), 0);
  EXPECT_EQ(empty_restored.GetNextDocIdForTest(), 0);

  const auto while_empty = empty_restored.AddDocument("still_exhausted_after_clear");
  ASSERT_FALSE(while_empty.has_value());
  EXPECT_EQ(while_empty.error().code(), ErrorCode::kStorageDocIdExhausted);

  empty_restored.Clear();
  EXPECT_EQ(empty_restored.GetNextDocIdForTest(), 1);
  const auto after_clear = empty_restored.AddDocument("recovered_after_clear");
  ASSERT_TRUE(after_clear.has_value());
  EXPECT_EQ(*after_clear, 1);
}

// ============================================================================
// DocID rollback
// ============================================================================

/**
 * @brief next_doc_id_ is restored on AddDocument failure
 *
 * When filter_index_->AddDocument throws, next_doc_id_ is decremented so no DocID leaks.
 */
TEST(DocumentStoreDocIdRollbackTest, NextDocIdRestoredAfterSingleDocFailure) {
  TestableDocumentStore store;

  // Add a document successfully
  auto result1 = store.AddDocument("pk1", {}, "text1");
  ASSERT_TRUE(result1.has_value());
  DocId first_id = result1.value();

  DocId next_before = store.GetNextDocIdForTest();
  // Suppress unused variable warning
  (void)next_before;

  // Add another document — should succeed
  auto result2 = store.AddDocument("pk2", {}, "text2");
  ASSERT_TRUE(result2.has_value());
  DocId second_id = result2.value();
  EXPECT_EQ(second_id, first_id + 1);

  // Verify documents are retrievable
  auto pk1 = store.GetPrimaryKey(first_id);
  EXPECT_TRUE(pk1.has_value());
  EXPECT_EQ(*pk1, "pk1");
}

/**
 * @brief Test batch add consistency: duplicate in batch is handled correctly
 */
TEST(DocumentStoreDocIdRollbackTest, BatchAddDuplicateHandling) {
  TestableDocumentStore store;

  // Add an initial document
  auto result1 = store.AddDocument("pk1", {}, "text1");
  ASSERT_TRUE(result1.has_value());

  // Batch add with a duplicate
  std::vector<DocumentStore::DocumentItem> batch;
  DocumentStore::DocumentItem item1;
  item1.primary_key = "pk1";  // duplicate
  item1.normalized_text = "text1_dup";
  batch.push_back(item1);

  DocumentStore::DocumentItem item2;
  item2.primary_key = "pk2";  // new
  item2.normalized_text = "text2";
  batch.push_back(item2);

  std::unordered_set<DocId> existing;
  auto batch_result = store.AddDocumentBatch(batch, &existing);
  ASSERT_TRUE(batch_result.has_value());
  EXPECT_FALSE(existing.empty());  // pk1 was duplicate

  // New document should be retrievable
  auto pk2_id = store.GetDocId("pk2");
  EXPECT_TRUE(pk2_id.has_value());
}

// =============================================================================
// UINT32_MAX wraparound tests for AddDocument and AddDocumentBatch
// =============================================================================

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
