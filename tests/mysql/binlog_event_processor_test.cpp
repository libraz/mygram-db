/**
 * @file binlog_event_processor_test.cpp
 * @brief Tests for BinlogEventProcessor
 */

#ifdef USE_MYSQL

#include "mysql/binlog_event_processor.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <sstream>
#include <string_view>
#include <thread>

#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "config/config.h"
#include "index/index.h"
#include "query/query_ast.h"
#include "query/query_normalizer.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "storage/document_store.h"
#include "storage/dump_format_limits.h"
#include "support/cache_insert.h"
#include "utils/string_utils.h"

namespace mygramdb::mysql {

namespace {

void AttachCanonicalCacheKey(query::Query& query, const index::Index& index) {
  const auto text_normalizer = [&index](std::string_view text) { return index.NormalizeText(text); };
  const std::string normalized = cache::QueryNormalizer::Normalize(query, text_normalizer);
  const cache::CacheKey key = cache::CacheKeyGenerator::Generate(normalized);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = normalized;
  query.cache_key_is_canonical = true;
}

std::string MakeNfkcExpansionSource() {
  constexpr size_t kCodePointCount = 508401;
  constexpr std::string_view kCompatibilityCharacter = "\xEF\xB7\xBA";  // U+FDFA
  std::string source;
  source.reserve(kCodePointCount * kCompatibilityCharacter.size());
  for (size_t i = 0; i < kCodePointCount; ++i) {
    source.append(kCompatibilityCharacter);
  }
  return source;
}

}  // namespace

/**
 * @brief Test fixture for BinlogEventProcessor
 */
class BinlogEventProcessorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    doc_store_ = std::make_unique<storage::DocumentStore>();
    index_ = std::make_unique<index::Index>();

    // Setup minimal table config
    table_config_.name = "test_table";
    table_config_.primary_key = "id";
    table_config_.text_source.column = "text";

    // Setup minimal mysql config
    mysql_config_.datetime_timezone = "UTC";
  }

  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::unique_ptr<index::Index> index_;
  config::TableConfig table_config_;
  config::MysqlConfig mysql_config_;
};

/**
 * @brief Test that INSERT adds document to both store and index atomically
 */
TEST_F(BinlogEventProcessorTest, InsertIsAtomic) {
  BinlogEvent event;
  event.type = BinlogEventType::INSERT;
  event.primary_key = "pk1";
  event.text = "test document text";
  event.table_name = "test_table";

  bool result = BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);

  EXPECT_TRUE(result);

  // Verify document is in store
  auto doc_id_opt = doc_store_->GetDocId("pk1");
  ASSERT_TRUE(doc_id_opt.has_value());
  storage::DocId doc_id = *doc_id_opt;
  EXPECT_EQ(doc_store_->GetOriginalText(doc_id), std::optional<std::string>("test document text"));

  // Verify document is in index (search for bigram "te" from "test")
  auto results = index_->SearchAnd({"te"});
  ASSERT_EQ(results.size(), 1);
  EXPECT_EQ(results[0], doc_id);
}

TEST_F(BinlogEventProcessorTest, EmptyStringPrimaryKeyIsProcessed) {
  BinlogEvent event = BinlogEvent::CreateInsert("test_table", "", "empty primary key document");
  ASSERT_TRUE(event.IsValid());

  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = doc_store_->GetDocId("");
  ASSERT_TRUE(doc_id.has_value());
  EXPECT_EQ(doc_store_->GetPrimaryKey(*doc_id), "");
  EXPECT_EQ(doc_store_->GetOriginalText(*doc_id), std::optional<std::string>("empty primary key document"));
}

/**
 * @brief A row event whose configured key is NULL or absent fails instead of mutating anything.
 *
 * The initial loader refuses such a row; indexing it under the empty key would
 * merge every later NULL-key row into one document.
 */
TEST_F(BinlogEventProcessorTest, RowEventWithoutUsablePrimaryKeyFailsClosed) {
  BinlogEvent null_insert = BinlogEvent::CreateInsert("test_table", "", "null key document");
  null_insert.primary_key_null = true;

  BinlogEvent absent_delete;
  absent_delete.type = BinlogEventType::DELETE;
  absent_delete.table_name = "test_table";

  BinlogEvent null_before_update = BinlogEvent::CreateUpdate("test_table", "pk1", "new text", "old text");
  null_before_update.old_primary_key_present = true;
  null_before_update.old_primary_key_null = true;

  for (const BinlogEvent* event : {&null_insert, &absent_delete, &null_before_update}) {
    EXPECT_FALSE(event->IsValid());
    EXPECT_FALSE(
        BinlogEventProcessor::ProcessEvent(*event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));
  }
  EXPECT_FALSE(doc_store_->GetDocId("").has_value());
  EXPECT_FALSE(doc_store_->GetDocId("pk1").has_value());
  EXPECT_EQ(doc_store_->Size(), 0U);
}

TEST_F(BinlogEventProcessorTest, PrimaryKeyChangeFromEmptyStringRemovesOldDocument) {
  BinlogEvent insert_event = BinlogEvent::CreateInsert("test_table", "", "old document");
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  BinlogEvent update_event = BinlogEvent::CreateUpdate("test_table", "new-key", "new document", "old document");
  update_event.old_primary_key = "";
  update_event.old_primary_key_present = true;
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  EXPECT_FALSE(doc_store_->GetDocId("").has_value());
  auto new_doc_id = doc_store_->GetDocId("new-key");
  ASSERT_TRUE(new_doc_id.has_value());
  EXPECT_EQ(doc_store_->GetOriginalText(*new_doc_id), std::optional<std::string>("new document"));
}

/**
 * @brief Test that DELETE removes document from both store and index atomically
 */
TEST_F(BinlogEventProcessorTest, DeleteIsAtomic) {
  // First insert a document
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "test document text";
  insert_event.table_name = "test_table";

  bool insert_result =
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  ASSERT_TRUE(insert_result);

  // Now delete the document
  BinlogEvent delete_event;
  delete_event.type = BinlogEventType::DELETE;
  delete_event.primary_key = "pk1";
  delete_event.text = "test document text";  // Needed for index removal
  delete_event.table_name = "test_table";

  bool delete_result =
      BinlogEventProcessor::ProcessEvent(delete_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(delete_result);

  // Verify document is NOT in store
  auto doc_id_opt = doc_store_->GetDocId("pk1");
  EXPECT_FALSE(doc_id_opt.has_value());

  // Verify document is NOT in index
  auto results = index_->SearchAnd({"te"});
  EXPECT_EQ(results.size(), 0);
}

/**
 * @brief Test that UPDATE modifies both store and index atomically
 */
TEST_F(BinlogEventProcessorTest, UpdateIsAtomic) {
  // First insert a document
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "old document text";
  insert_event.table_name = "test_table";

  bool insert_result =
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  ASSERT_TRUE(insert_result);

  // Now update the document
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "old document text";
  update_event.text = "new document text";
  update_event.table_name = "test_table";

  bool update_result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(update_result);

  // Verify document is still in store
  auto doc_id_opt = doc_store_->GetDocId("pk1");
  ASSERT_TRUE(doc_id_opt.has_value());
  storage::DocId doc_id = *doc_id_opt;
  EXPECT_EQ(doc_store_->GetOriginalText(doc_id), std::optional<std::string>("new document text"));

  // Verify old text is NOT in index (search for "ol" bigram)
  auto old_results = index_->SearchAnd({"ol"});
  EXPECT_EQ(old_results.size(), 0);

  // Verify new text IS in index (search for "ne" bigram)
  auto new_results = index_->SearchAnd({"ne"});
  ASSERT_EQ(new_results.size(), 1);
  EXPECT_EQ(new_results[0], doc_id);
}

TEST_F(BinlogEventProcessorTest, CaseOnlyUpdateRefreshesOriginalText) {
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk-case";
  insert_event.text = "Tokyo Tower";
  insert_event.table_name = "test_table";
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  BinlogEvent update_event = insert_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.old_text = insert_event.text;
  update_event.text = "TOKYO TOWER";
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = doc_store_->GetDocId("pk-case");
  ASSERT_TRUE(doc_id.has_value());
  EXPECT_EQ(doc_store_->GetNormalizedText(*doc_id), std::optional<std::string>("tokyo tower"));
  EXPECT_EQ(doc_store_->GetOriginalText(*doc_id), std::optional<std::string>("TOKYO TOWER"));
}

/**
 * @brief Test that document store and index stay in sync
 *
 * If doc_store.AddDocument succeeds but index.AddDocument fails,
 * the document would be in the store but not searchable.
 */
TEST_F(BinlogEventProcessorTest, StoreAndIndexStayInSync) {
  // Add multiple documents
  for (int i = 1; i <= 5; ++i) {
    BinlogEvent event;
    event.type = BinlogEventType::INSERT;
    event.primary_key = "pk" + std::to_string(i);
    event.text = "document number " + std::to_string(i);
    event.table_name = "test_table";

    bool result =
        BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
    ASSERT_TRUE(result);
  }

  // Verify all documents are in store and index
  EXPECT_EQ(doc_store_->Size(), 5);

  // Search for "do" bigram which should be in all "document" texts
  auto results = index_->SearchAnd({"do"});
  EXPECT_EQ(results.size(), 5);
}

/**
 * @brief Test that duplicate insert is handled correctly
 */
TEST_F(BinlogEventProcessorTest, DuplicateInsertHandled) {
  // First insert
  BinlogEvent event1;
  event1.type = BinlogEventType::INSERT;
  event1.primary_key = "pk1";
  event1.text = "first text";
  event1.table_name = "test_table";

  bool result1 =
      BinlogEventProcessor::ProcessEvent(event1, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  ASSERT_TRUE(result1);

  // Second insert with same primary key
  BinlogEvent event2;
  event2.type = BinlogEventType::INSERT;
  event2.primary_key = "pk1";
  event2.text = "second text";
  event2.table_name = "test_table";

  bool result2 =
      BinlogEventProcessor::ProcessEvent(event2, *index_, *doc_store_, table_config_, mysql_config_, nullptr);

  // The second insert should succeed (returns existing doc_id)
  EXPECT_TRUE(result2);

  // Only one document should be in store
  EXPECT_EQ(doc_store_->Size(), 1);
}

/**
 * @brief Test that DELETE of non-existent document is handled
 */
TEST_F(BinlogEventProcessorTest, DeleteNonExistentHandled) {
  BinlogEvent event;
  event.type = BinlogEventType::DELETE;
  event.primary_key = "non_existent";
  event.text = "some text";
  event.table_name = "test_table";

  bool result = BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);

  // Should succeed (nothing to delete)
  EXPECT_TRUE(result);
  EXPECT_EQ(doc_store_->Size(), 0);
}

/**
 * @brief Test that UPDATE uses Index::UpdateDocument for atomic text updates
 *
 * This test verifies that when both old_text and new_text are provided,
 * the update is performed atomically to prevent partial index states.
 */
TEST_F(BinlogEventProcessorTest, UpdateUsesAtomicIndexUpdate) {
  // First insert a document
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "original apple banana cherry";
  insert_event.table_name = "test_table";

  bool insert_result =
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  ASSERT_TRUE(insert_result);

  // Verify initial state
  auto doc_id_opt = doc_store_->GetDocId("pk1");
  ASSERT_TRUE(doc_id_opt.has_value());
  storage::DocId doc_id = *doc_id_opt;

  // Search for "ap" (from "apple") - should find 1 document
  auto apple_results = index_->SearchAnd({"ap"});
  ASSERT_EQ(apple_results.size(), 1);
  EXPECT_EQ(apple_results[0], doc_id);

  // Now update with both old_text and new_text
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "original apple banana cherry";
  update_event.text = "modified dragon elephant fig";
  update_event.table_name = "test_table";

  bool update_result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(update_result);

  // Verify old text ngrams are removed
  auto old_results = index_->SearchAnd({"ap"});  // "apple" bigram
  EXPECT_EQ(old_results.size(), 0);

  // Verify new text ngrams are added
  auto new_results = index_->SearchAnd({"dr"});  // "dragon" bigram
  ASSERT_EQ(new_results.size(), 1);
  EXPECT_EQ(new_results[0], doc_id);

  // Verify document store still has the document
  EXPECT_TRUE(doc_store_->GetDocId("pk1").has_value());
}

/**
 * @brief Test that UPDATE handles doc_store.UpdateDocument return value
 *
 * When doc_store.UpdateDocument returns false (document was removed),
 * the processor should handle it gracefully.
 */
TEST_F(BinlogEventProcessorTest, UpdateHandlesStoreUpdateFailure) {
  // This test verifies that if a document is removed between GetDocId and UpdateDocument,
  // the system handles it gracefully. We can't easily simulate this race condition,
  // but we can verify that normal updates still work correctly.

  // First insert a document
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "test text";
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // Update with only filter changes (no text change)
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.filters["status"] = static_cast<int32_t>(1);
  update_event.table_name = "test_table";

  bool update_result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(update_result);

  // Verify document still exists
  EXPECT_TRUE(doc_store_->GetDocId("pk1").has_value());
}

/**
 * @brief Test that DELETE handles index removal errors gracefully
 *
 * DELETE should succeed even if the document was already partially removed
 * from the index.
 */
TEST_F(BinlogEventProcessorTest, DeleteWithEmptyText) {
  // First insert a document
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "test document";
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // Delete with empty text (edge case - index removal skipped)
  BinlogEvent delete_event;
  delete_event.type = BinlogEventType::DELETE;
  delete_event.primary_key = "pk1";
  delete_event.text = "";  // Empty text means no index removal
  delete_event.table_name = "test_table";

  bool delete_result =
      BinlogEventProcessor::ProcessEvent(delete_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(delete_result);

  // Document should be removed from store
  EXPECT_FALSE(doc_store_->GetDocId("pk1").has_value());

  // Note: Index may still have stale entries, but this is acceptable
  // for edge cases where text is not available in DELETE event
}

/**
 * @brief Test UPDATE transition (exists && !matches_required)
 *
 * When a document transitions out of required conditions, both index
 * and document store should be updated consistently.
 */
TEST_F(BinlogEventProcessorTest, UpdateTransitionOutOfRequired) {
  // Setup table config with required filter (proper RequiredFilterConfig format)
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  // Insert a document that matches required filter
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "document text";
  insert_event.filters["status"] = static_cast<int32_t>(1);
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // Verify document is indexed
  auto doc_id_opt = doc_store_->GetDocId("pk1");
  ASSERT_TRUE(doc_id_opt.has_value());

  auto results = index_->SearchAnd({"do"});  // "document" bigram
  ASSERT_EQ(results.size(), 1);
  EXPECT_EQ(results[0], *doc_id_opt);

  // Update to not match required filter (status = 0)
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.text = "document text";                       // Same text for removal
  update_event.filters["status"] = static_cast<int32_t>(0);  // No longer matches required
  update_event.table_name = "test_table";

  bool update_result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(update_result);

  // Document should be removed from both store and index
  EXPECT_FALSE(doc_store_->GetDocId("pk1").has_value());

  auto removed_results = index_->SearchAnd({"do"});
  EXPECT_EQ(removed_results.size(), 0);
}

TEST_F(BinlogEventProcessorTest, EmptyStringRequiredFilterHandlesUpdateTransitions) {
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "varchar";
  required_filter.op = "=";
  required_filter.value = "";
  table_config_.required_filters.push_back(required_filter);

  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "alpha text";
  insert_event.filters["status"] = std::string{};
  insert_event.table_name = "test_table";
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));
  auto pk1 = doc_store_->GetDocId("pk1");
  ASSERT_TRUE(pk1.has_value());
  ASSERT_EQ(index_->SearchAnd({"al", "lp", "ph", "ha"}), std::vector<storage::DocId>{*pk1});

  // Store and index must agree after each transition: a document outside
  // required_filters is in neither, one inside is searchable by its own text.
  BinlogEvent transition_out = insert_event;
  transition_out.type = BinlogEventType::UPDATE;
  transition_out.old_text = insert_event.text;
  transition_out.filters["status"] = std::string{"active"};
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(transition_out, *index_, *doc_store_, table_config_, mysql_config_, nullptr));
  EXPECT_FALSE(doc_store_->GetDocId("pk1").has_value());
  EXPECT_TRUE(index_->SearchOr({"al", "lp", "ph", "ha"}).empty()) << "left required_filters but still searchable";

  BinlogEvent transition_in = insert_event;
  transition_in.type = BinlogEventType::UPDATE;
  transition_in.primary_key = "pk2";
  transition_in.old_text = "beta text";
  transition_in.text = "beta text";
  transition_in.filters["status"] = std::string{};
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(transition_in, *index_, *doc_store_, table_config_, mysql_config_, nullptr));
  auto pk2 = doc_store_->GetDocId("pk2");
  ASSERT_TRUE(pk2.has_value());
  EXPECT_EQ(index_->SearchAnd({"be", "et", "ta"}), std::vector<storage::DocId>{*pk2})
      << "entered required_filters but not searchable";
}

/**
 * @brief Bug: UPDATE transition out of required filters must use old_text (before-image) for removal
 *
 * When text changes AND the document transitions out of required filters,
 * the index removal must use old_text (what was actually indexed), not event.text (after-image).
 */
TEST_F(BinlogEventProcessorTest, UpdateTransitionOutUsesOldTextForRemoval) {
  // Setup required filter (status = 1)
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  // INSERT: "alpha beta" with status=1 (matches filter)
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "alpha beta";
  insert_event.filters["status"] = static_cast<int32_t>(1);
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // Verify "al" (from "alpha") is indexed
  auto results_before = index_->SearchAnd({"al"});
  ASSERT_EQ(results_before.size(), 1);

  // UPDATE: text changes to "gamma delta", status=0 (transitions out of filter)
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "alpha beta";  // before-image (what's in the index)
  update_event.text = "gamma delta";     // after-image (NOT in the index)
  update_event.filters["status"] = static_cast<int32_t>(0);
  update_event.table_name = "test_table";

  EXPECT_TRUE(
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // Document removed from store
  EXPECT_FALSE(doc_store_->GetDocId("pk1").has_value());

  // Old text n-grams must be removed from index (bug: was using after-image "gamma delta")
  auto alpha_results = index_->SearchAnd({"al"});
  EXPECT_EQ(alpha_results.size(), 0);

  // After-image n-grams should not be in index either
  auto gamma_results = index_->SearchAnd({"ga"});
  EXPECT_EQ(gamma_results.size(), 0);
}

/**
 * @brief Bug: UPDATE transition out falls back to event.text when old_text is empty
 */
TEST_F(BinlogEventProcessorTest, UpdateTransitionOutFallsBackToTextWhenOldTextEmpty) {
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  // INSERT: "alpha beta" with status=1
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "alpha beta";
  insert_event.filters["status"] = static_cast<int32_t>(1);
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // UPDATE: old_text empty, text = "alpha beta" (same text), status=0
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "";        // before-image unavailable
  update_event.text = "alpha beta";  // after-image happens to match
  update_event.filters["status"] = static_cast<int32_t>(0);
  update_event.table_name = "test_table";

  EXPECT_TRUE(
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  EXPECT_FALSE(doc_store_->GetDocId("pk1").has_value());
  auto results = index_->SearchAnd({"al"});
  EXPECT_EQ(results.size(), 0);
}

/**
 * @brief Bug: Duplicate INSERT must be idempotent (skip, not double-register n-grams)
 *
 * Without the fix, the second INSERT adds n-grams from "different text abc" to the index
 * under the same doc_id, causing index bloat and potential rollback accidents.
 */
TEST_F(BinlogEventProcessorTest, DuplicateInsertIsIdempotent) {
  // First INSERT
  BinlogEvent event1;
  event1.type = BinlogEventType::INSERT;
  event1.primary_key = "pk1";
  event1.text = "unique keyword xyz";
  event1.table_name = "test_table";

  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(event1, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = *doc_store_->GetDocId("pk1");

  // Second INSERT with same PK but different text (replay scenario)
  BinlogEvent event2;
  event2.type = BinlogEventType::INSERT;
  event2.primary_key = "pk1";
  event2.text = "different text abc";
  event2.table_name = "test_table";

  bool result2 =
      BinlogEventProcessor::ProcessEvent(event2, *index_, *doc_store_, table_config_, mysql_config_, nullptr);

  // Should succeed (idempotent skip)
  EXPECT_TRUE(result2);

  // Only one document in store
  EXPECT_EQ(doc_store_->Size(), 1);

  // Original n-grams still present
  auto original_results = index_->SearchAnd({"xy"});
  ASSERT_EQ(original_results.size(), 1);
  EXPECT_EQ(original_results[0], doc_id);

  // Second text's n-grams must NOT be in the index
  auto duplicate_results = index_->SearchAnd({"ab"});
  EXPECT_EQ(duplicate_results.size(), 0);
}

/**
 * @brief Bug: UPDATE on a removed document should not corrupt other documents
 *
 * When doc1 is removed from doc_store and an UPDATE arrives for doc1,
 * GetDocId returns nullopt so it falls into the !exists branch.
 * Verify doc2's index state is completely unaffected.
 */
TEST_F(BinlogEventProcessorTest, UpdateWithRemovedDocumentDoesNotCorruptIndex) {
  // INSERT doc1
  BinlogEvent insert1;
  insert1.type = BinlogEventType::INSERT;
  insert1.primary_key = "pk1";
  insert1.text = "alpha beta gamma";
  insert1.table_name = "test_table";

  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert1, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // INSERT doc2
  BinlogEvent insert2;
  insert2.type = BinlogEventType::INSERT;
  insert2.primary_key = "pk2";
  insert2.text = "delta epsilon zeta";
  insert2.table_name = "test_table";

  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert2, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc2_id = *doc_store_->GetDocId("pk2");

  // Remove doc1 directly from doc_store (simulating concurrent removal)
  auto doc1_id = *doc_store_->GetDocId("pk1");
  doc_store_->RemoveDocument(doc1_id);

  // Send UPDATE for pk1 - since doc1 is gone from doc_store, exists=false
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "alpha beta gamma";
  update_event.text = "new text here";
  update_event.table_name = "test_table";

  bool result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);

  // ProcessEvent should succeed (GTID advances)
  EXPECT_TRUE(result);

  // doc2 must still be intact in doc_store
  EXPECT_TRUE(doc_store_->GetDocId("pk2").has_value());

  // doc2's index entries must be unaffected
  auto delta_results = index_->SearchAnd({"de"});  // "delta" bigram
  ASSERT_EQ(delta_results.size(), 1);
  EXPECT_EQ(delta_results[0], doc2_id);
}

/**
 * @brief Bug: UPDATE with filter change and text change updates both correctly
 *
 * Tests the normal path through the exists && matches_required branch
 * with the new rollback/save-old-filters code to ensure it works end-to-end.
 */
TEST_F(BinlogEventProcessorTest, UpdateWithFilterChangeAndTextChange) {
  // Setup required filter so we can verify filter updates
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  // INSERT doc with status=1, text="alpha beta"
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "alpha beta";
  insert_event.filters["status"] = static_cast<int32_t>(1);
  insert_event.filters["category"] = static_cast<int32_t>(10);
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = *doc_store_->GetDocId("pk1");

  // Verify initial index state
  auto alpha_results = index_->SearchAnd({"al"});
  ASSERT_EQ(alpha_results.size(), 1);

  // UPDATE: change filters (status stays 1 so still matches) AND change text
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "alpha beta";
  update_event.text = "gamma delta";
  update_event.filters["status"] = static_cast<int32_t>(1);
  update_event.filters["category"] = static_cast<int32_t>(20);  // Changed filter
  update_event.table_name = "test_table";

  bool update_result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(update_result);

  // Verify text was updated in index
  auto old_results = index_->SearchAnd({"al"});  // "alpha" removed
  EXPECT_EQ(old_results.size(), 0);

  auto new_results = index_->SearchAnd({"ga"});  // "gamma" added
  ASSERT_EQ(new_results.size(), 1);
  EXPECT_EQ(new_results[0], doc_id);

  // Verify filters were updated in doc_store
  auto doc = doc_store_->GetDocument(doc_id);
  ASSERT_TRUE(doc.has_value());
  auto category_it = doc->filters.find("category");
  ASSERT_NE(category_it, doc->filters.end());
  EXPECT_EQ(std::get<int32_t>(category_it->second), 20);
}

/**
 * @brief Bug: UPDATE skips index when document was concurrently removed
 *
 * When GetDocId succeeds but UpdateDocument fails (race condition: doc removed
 * between the two calls), the processor should skip the index update and
 * return true so the GTID still advances.
 */
TEST_F(BinlogEventProcessorTest, UpdateSkipsIndexWhenDocumentRemoved) {
  // INSERT doc1 and doc2
  BinlogEvent insert1;
  insert1.type = BinlogEventType::INSERT;
  insert1.primary_key = "pk1";
  insert1.text = "alpha beta gamma";
  insert1.table_name = "test_table";

  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert1, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  BinlogEvent insert2;
  insert2.type = BinlogEventType::INSERT;
  insert2.primary_key = "pk2";
  insert2.text = "delta epsilon zeta";
  insert2.table_name = "test_table";

  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert2, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc1_id = *doc_store_->GetDocId("pk1");
  auto doc2_id = *doc_store_->GetDocId("pk2");

  // Manually remove doc1 from both index and doc_store
  std::string normalized = mygram::utils::NormalizeText("alpha beta gamma", index_->GetNormalizeNfkc(),
                                                        index_->GetNormalizeWidth(), index_->GetNormalizeLower());
  index_->RemoveDocument(doc1_id, normalized);
  doc_store_->RemoveDocument(doc1_id);

  // Send UPDATE for pk1 - doc is gone, so exists=false.
  // Since matches_required=true, the processor treats this as a new insert
  // (the !exists && matches_required branch), which is correct behavior.
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "alpha beta gamma";
  update_event.text = "new text here";
  update_event.table_name = "test_table";

  bool result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);

  // Should return true (GTID advances)
  EXPECT_TRUE(result);

  // doc2 must be completely unaffected
  EXPECT_TRUE(doc_store_->GetDocId("pk2").has_value());

  auto delta_results = index_->SearchAnd({"de"});
  ASSERT_EQ(delta_results.size(), 1);
  EXPECT_EQ(delta_results[0], doc2_id);

  // pk1 gets re-added via the !exists && matches_required branch
  // with the new text from the UPDATE event
  EXPECT_TRUE(doc_store_->GetDocId("pk1").has_value());

  // The new text should be searchable
  auto new_results = index_->SearchAnd({"ne"});  // "new" bigram
  EXPECT_EQ(new_results.size(), 1);
}

/**
 * @brief Test that DELETE then re-INSERT with same PK maintains consistency
 *
 * After deleting a document and re-inserting with the same primary key,
 * old n-grams must be gone and new n-grams must be searchable.
 */
TEST_F(BinlogEventProcessorTest, DeleteThenReinsertMaintainsConsistency) {
  // INSERT pk1 with text "hello world"
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "hello world";
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // DELETE pk1
  BinlogEvent delete_event;
  delete_event.type = BinlogEventType::DELETE;
  delete_event.primary_key = "pk1";
  delete_event.text = "hello world";
  delete_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(delete_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // Re-INSERT pk1 with different text
  BinlogEvent reinsert_event;
  reinsert_event.type = BinlogEventType::INSERT;
  reinsert_event.primary_key = "pk1";
  reinsert_event.text = "goodbye universe";
  reinsert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(reinsert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // pk1 should exist in doc_store (new DocId may differ from original)
  auto new_doc_id_opt = doc_store_->GetDocId("pk1");
  ASSERT_TRUE(new_doc_id_opt.has_value());
  storage::DocId new_doc_id = *new_doc_id_opt;

  // Old n-grams ("he" from "hello") must not be in index
  auto old_results = index_->SearchAnd({"he"});
  EXPECT_EQ(old_results.size(), 0);

  // New n-grams ("go" from "goodbye") must be in index
  auto new_results = index_->SearchAnd({"go"});
  ASSERT_EQ(new_results.size(), 1);
  EXPECT_EQ(new_results[0], new_doc_id);
}

/**
 * @brief Test that DELETE with correct text removes all n-grams from the index
 */
TEST_F(BinlogEventProcessorTest, DeleteWithCorrectTextRemovesAllNgrams) {
  // INSERT pk1 with text "apple banana cherry"
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "apple banana cherry";
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // DELETE pk1 with correct text
  BinlogEvent delete_event;
  delete_event.type = BinlogEventType::DELETE;
  delete_event.primary_key = "pk1";
  delete_event.text = "apple banana cherry";
  delete_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(delete_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // doc_store should be empty
  EXPECT_EQ(doc_store_->Size(), 0);

  // All n-grams should be removed from index
  EXPECT_EQ(index_->SearchAnd({"ap"}).size(), 0);
  EXPECT_EQ(index_->SearchAnd({"ba"}).size(), 0);
  EXPECT_EQ(index_->SearchAnd({"ch"}).size(), 0);
}

/**
 * @brief Test that TRUNCATE TABLE DDL clears all data from store and index
 */
TEST_F(BinlogEventProcessorTest, TruncateClearsAllData) {
  server::BM25Stats bm25_stats;

  // INSERT 3 documents
  for (const auto& [pk, text] :
       std::vector<std::pair<std::string, std::string>>{{"pk1", "alpha"}, {"pk2", "beta"}, {"pk3", "gamma"}}) {
    BinlogEvent event;
    event.type = BinlogEventType::INSERT;
    event.primary_key = pk;
    event.text = text;
    event.table_name = "test_table";

    ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_, nullptr,
                                                   nullptr, &bm25_stats));
  }

  ASSERT_EQ(doc_store_->Size(), 3);
  ASSERT_EQ(bm25_stats.doc_count.load(std::memory_order_relaxed), 3);
  ASSERT_GT(bm25_stats.total_doc_length.load(std::memory_order_relaxed), 0);

  // Process TRUNCATE DDL event
  BinlogEvent ddl_event = BinlogEvent::CreateDDL(table_config_, "TRUNCATE TABLE test_table");

  bool result = BinlogEventProcessor::ProcessEvent(ddl_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                   nullptr, nullptr, &bm25_stats);
  EXPECT_TRUE(result);

  // doc_store should be empty
  EXPECT_EQ(doc_store_->Size(), 0);

  // All n-grams should be removed from index
  EXPECT_EQ(index_->SearchAnd({"al"}).size(), 0);  // "alpha"
  EXPECT_EQ(index_->SearchAnd({"be"}).size(), 0);  // "beta"
  EXPECT_EQ(index_->SearchAnd({"ga"}).size(), 0);  // "gamma"
  EXPECT_EQ(bm25_stats.doc_count.load(std::memory_order_relaxed), 0);
  EXPECT_EQ(bm25_stats.total_doc_length.load(std::memory_order_relaxed), 0);
  EXPECT_DOUBLE_EQ(bm25_stats.avg_doc_length(), 0.0);
}

/**
 * @brief Test that DROP TABLE DDL clears all data from store and index
 */
TEST_F(BinlogEventProcessorTest, DropClearsAllData) {
  server::BM25Stats bm25_stats;

  // INSERT 3 documents
  for (const auto& [pk, text] :
       std::vector<std::pair<std::string, std::string>>{{"pk1", "alpha"}, {"pk2", "beta"}, {"pk3", "gamma"}}) {
    BinlogEvent event;
    event.type = BinlogEventType::INSERT;
    event.primary_key = pk;
    event.text = text;
    event.table_name = "test_table";

    ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_, nullptr,
                                                   nullptr, &bm25_stats));
  }

  ASSERT_EQ(doc_store_->Size(), 3);
  ASSERT_EQ(bm25_stats.doc_count.load(std::memory_order_relaxed), 3);
  ASSERT_GT(bm25_stats.total_doc_length.load(std::memory_order_relaxed), 0);

  // Process DROP DDL event
  BinlogEvent ddl_event = BinlogEvent::CreateDDL(table_config_, "DROP TABLE test_table");

  bool result = BinlogEventProcessor::ProcessEvent(ddl_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                   nullptr, nullptr, &bm25_stats);
  EXPECT_TRUE(result);

  // doc_store should be empty
  EXPECT_EQ(doc_store_->Size(), 0);

  // All n-grams should be removed from index
  EXPECT_EQ(index_->SearchAnd({"al"}).size(), 0);  // "alpha"
  EXPECT_EQ(index_->SearchAnd({"be"}).size(), 0);  // "beta"
  EXPECT_EQ(index_->SearchAnd({"ga"}).size(), 0);  // "gamma"
  EXPECT_EQ(bm25_stats.doc_count.load(std::memory_order_relaxed), 0);
  EXPECT_EQ(bm25_stats.total_doc_length.load(std::memory_order_relaxed), 0);
  EXPECT_DOUBLE_EQ(bm25_stats.avg_doc_length(), 0.0);
}

/**
 * @brief Test that UPDATE with filter and text changes maintains consistency
 *
 * After updating both text and filters, old n-grams must be gone,
 * new n-grams must be searchable, and filters must reflect the new values.
 */
TEST_F(BinlogEventProcessorTest, UpdateFilterAndTextConsistency) {
  // Setup required filter
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  // INSERT pk1 with text and filters
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "alpha beta";
  insert_event.filters["status"] = static_cast<int32_t>(1);
  insert_event.filters["category"] = static_cast<int32_t>(10);
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = *doc_store_->GetDocId("pk1");

  // UPDATE pk1: change text and category filter
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "alpha beta";
  update_event.text = "gamma delta";
  update_event.filters["status"] = static_cast<int32_t>(1);
  update_event.filters["category"] = static_cast<int32_t>(20);
  update_event.table_name = "test_table";

  bool update_result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(update_result);

  // Old n-grams ("al" from "alpha") must be gone
  auto old_results = index_->SearchAnd({"al"});
  EXPECT_EQ(old_results.size(), 0);

  // New n-grams ("ga" from "gamma") must be present
  auto new_results = index_->SearchAnd({"ga"});
  ASSERT_EQ(new_results.size(), 1);
  EXPECT_EQ(new_results[0], doc_id);

  // Verify category filter is updated to 20
  auto doc = doc_store_->GetDocument(doc_id);
  ASSERT_TRUE(doc.has_value());
  auto category_it = doc->filters.find("category");
  ASSERT_NE(category_it, doc->filters.end());
  EXPECT_EQ(std::get<int32_t>(category_it->second), 20);
}

/**
 * @brief Test that filter-only UPDATE keeps text searchable
 *
 * When both old_text and text are empty (filter-only change),
 * the existing text n-grams must remain in the index.
 */
TEST_F(BinlogEventProcessorTest, UpdateFilterOnlyKeepsTextSearchable) {
  // Setup required filter
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  // INSERT pk1 with text and filters
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "alpha beta";
  insert_event.filters["status"] = static_cast<int32_t>(1);
  insert_event.filters["category"] = static_cast<int32_t>(10);
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = *doc_store_->GetDocId("pk1");

  // UPDATE pk1: filter-only change (empty old_text and text)
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "";
  update_event.text = "";
  update_event.filters["status"] = static_cast<int32_t>(1);
  update_event.filters["category"] = static_cast<int32_t>(20);
  update_event.table_name = "test_table";

  bool update_result =
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr);
  EXPECT_TRUE(update_result);

  // Text should still be searchable ("al" from "alpha")
  auto results = index_->SearchAnd({"al"});
  ASSERT_EQ(results.size(), 1);
  EXPECT_EQ(results[0], doc_id);

  // Verify category filter is updated to 20
  auto doc = doc_store_->GetDocument(doc_id);
  ASSERT_TRUE(doc.has_value());
  auto category_it = doc->filters.find("category");
  ASSERT_NE(category_it, doc->filters.end());
  EXPECT_EQ(std::get<int32_t>(category_it->second), 20);
}

/**
 * @brief Regression: filter-only UPDATE with an empty after-image text must not
 *        drop a still-qualifying document from the full-text index.
 *
 * Reproduces the production symptom where `UPDATE ... SET status = 2` (a plain
 * optional filter column) made the row vanish from search. When the after-image
 * text comes back empty (a parsing quirk / incomplete after image) while the
 * before-image text is non-empty and the document still satisfies all required
 * filters, the processor must preserve the existing index entry rather than
 * removing the document.
 */
TEST_F(BinlogEventProcessorTest, UpdateFilterOnlyWithEmptyAfterTextKeepsDocument) {
  // Required filter: enabled = 1 (mirrors the e2e articles table config)
  config::RequiredFilterConfig required_filter;
  required_filter.name = "enabled";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  // INSERT: content "alpha beta" with enabled=1, status=1 (matches filter)
  BinlogEvent insert_event;
  insert_event.type = BinlogEventType::INSERT;
  insert_event.primary_key = "pk1";
  insert_event.text = "alpha beta";
  insert_event.filters["enabled"] = static_cast<int32_t>(1);
  insert_event.filters["status"] = static_cast<int32_t>(1);
  insert_event.table_name = "test_table";

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = *doc_store_->GetDocId("pk1");
  ASSERT_EQ(index_->SearchAnd({"al"}).size(), 1);

  // UPDATE: only the optional "status" filter changes (1 -> 2); enabled stays 1
  // so the document still matches. The before-image carries the text but the
  // after-image text comes back empty (the parsing quirk under test).
  BinlogEvent update_event;
  update_event.type = BinlogEventType::UPDATE;
  update_event.primary_key = "pk1";
  update_event.old_text = "alpha beta";  // before-image (what is indexed)
  update_event.text = "";                // after-image text absent / empty
  update_event.filters["enabled"] = static_cast<int32_t>(1);
  update_event.filters["status"] = static_cast<int32_t>(2);
  update_event.table_name = "test_table";

  EXPECT_TRUE(
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  // Document must remain in the store...
  auto doc_id_after = doc_store_->GetDocId("pk1");
  ASSERT_TRUE(doc_id_after.has_value());
  EXPECT_EQ(*doc_id_after, doc_id);

  // ...and stay searchable by its original text n-grams.
  auto results = index_->SearchAnd({"al"});
  ASSERT_EQ(results.size(), 1);
  EXPECT_EQ(results[0], doc_id);

  // The optional filter change must still have been applied.
  auto doc = doc_store_->GetDocument(doc_id);
  ASSERT_TRUE(doc.has_value());
  auto status_it = doc->filters.find("status");
  ASSERT_NE(status_it, doc->filters.end());
  EXPECT_EQ(std::get<int32_t>(status_it->second), 2);
}

TEST_F(BinlogEventProcessorTest, PresentEmptyAfterTextRemovesOldPostingsAndUpdatesStoredText) {
  BinlogEvent insert_event = BinlogEvent::CreateInsert("test_table", "pk-empty-update", "alpha beta");
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));
  auto doc_id = doc_store_->GetDocId("pk-empty-update");
  ASSERT_TRUE(doc_id.has_value());
  ASSERT_EQ(index_->SearchAnd({"al"}), (std::vector<storage::DocId>{*doc_id}));

  BinlogEvent update_event = BinlogEvent::CreateUpdate("test_table", "pk-empty-update", "", "alpha beta");
  update_event.text_state = TextValueState::kPresent;
  update_event.old_text_state = TextValueState::kPresent;
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  EXPECT_TRUE(index_->SearchAnd({"al"}).empty());
  EXPECT_EQ(doc_store_->GetDocId("pk-empty-update"), doc_id);
  // DocumentStore uses absence in its sparse text map as the canonical empty
  // representation; the document identity itself remains present.
  EXPECT_FALSE(doc_store_->GetNormalizedText(*doc_id).has_value());
}

TEST_F(BinlogEventProcessorTest, EmptyTextInsertIsRetainedInDocumentStore) {
  BinlogEvent insert_event = BinlogEvent::CreateInsert("test_table", "pk-empty-insert", "");
  insert_event.text_state = TextValueState::kPresent;

  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto doc_id = doc_store_->GetDocId("pk-empty-insert");
  ASSERT_TRUE(doc_id.has_value());
  EXPECT_EQ(doc_store_->Size(), 1);
  EXPECT_TRUE(index_->SearchAnd({"al"}).empty());
  EXPECT_FALSE(doc_store_->GetNormalizedText(*doc_id).has_value());
}

TEST_F(BinlogEventProcessorTest, OversizedRetainedAfterimagesFailBeforeChangingExistingDocument) {
  const std::string oversized_source = MakeNfkcExpansionSource();
  const std::string normalized_probe = index_->NormalizeText(oversized_source);
  ASSERT_EQ(oversized_source.size(), 1'525'203U);
  ASSERT_EQ(normalized_probe.size(), 16'777'233U);
  ASSERT_GT(normalized_probe.size(), storage::dump_format_limits::docstore::kMaxNormalizedTextLength);

  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache::NgramConfigMap ngram_configs;
  cache::NgramConfig ngram_config{};
  ngram_config.ngram_size = index_->GetNgramSize();
  ngram_config.kanji_ngram_size = index_->GetKanjiNgramSize();
  ngram_config.cross_boundary_ngrams = index_->GetCrossBoundaryNgrams();
  ngram_configs[table_config_.name] = ngram_config;
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));
  server::ServerStats stats;
  server::BM25Stats bm25_stats;

  BinlogEvent insert_event = BinlogEvent::CreateInsert(table_config_.name, "pk_large_update", "alpha beta");
  insert_event.filters["status"] = static_cast<int32_t>(1);
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 &stats, &cache_manager, &bm25_stats));
  const auto doc_id = doc_store_->GetDocId("pk_large_update");
  ASSERT_TRUE(doc_id.has_value());
  const auto old_al_postings = index_->SearchAnd({"al"});
  const auto old_be_postings = index_->SearchAnd({"be"});
  const uint64_t old_bm25_length = bm25_stats.total_doc_length.load(std::memory_order_relaxed);
  const uint64_t old_bm25_count = bm25_stats.doc_count.load(std::memory_order_relaxed);

  query::Query cached_query;
  cached_query.type = query::QueryType::SEARCH;
  cached_query.table = table_config_.name;
  cached_query.search_text = "alpha";
  cached_query.limit = 100;
  AttachCanonicalCacheKey(cached_query, *index_);
  ASSERT_TRUE(mygramdb::testing::InsertCacheEntry(cache_manager, cached_query, {*doc_id}, {"al", "lp", "ph", "ha"},
                                                  15.0, index_->GetNgramSize(), index_->GetKanjiNgramSize(),
                                                  index_->GetCrossBoundaryNgrams()));
  ASSERT_TRUE(cache_manager.Lookup(cached_query).has_value());
  const uint64_t old_insert_applied = stats.GetReplInsertsApplied();
  const uint64_t old_insert_skipped = stats.GetReplInsertsSkipped();
  const uint64_t old_updates_applied = stats.GetReplUpdatesApplied();
  const uint64_t old_updates_added = stats.GetReplUpdatesAdded();
  const uint64_t old_updates_removed = stats.GetReplUpdatesRemoved();
  const uint64_t old_updates_modified = stats.GetReplUpdatesModified();
  const uint64_t old_updates_skipped = stats.GetReplUpdatesSkipped();
  const uint64_t old_deletes_applied = stats.GetReplDeletesApplied();
  const uint64_t old_deletes_skipped = stats.GetReplDeletesSkipped();

  auto expect_unchanged_after_failure = [&]() {
    EXPECT_EQ(doc_store_->GetDocId("pk_large_update"), doc_id);
    EXPECT_FALSE(doc_store_->GetDocId("pk_large_update_new").has_value());
    const auto document = doc_store_->GetDocument(*doc_id);
    ASSERT_TRUE(document.has_value());
    const auto status = document->filters.find("status");
    ASSERT_NE(status, document->filters.end());
    EXPECT_EQ(std::get<int32_t>(status->second), 1);
    EXPECT_EQ(doc_store_->GetOriginalText(*doc_id), std::optional<std::string>{"alpha beta"});
    EXPECT_EQ(doc_store_->GetNormalizedText(*doc_id), std::optional<std::string>{"alpha beta"});
    EXPECT_EQ(index_->SearchAnd({"al"}), old_al_postings);
    EXPECT_EQ(index_->SearchAnd({"be"}), old_be_postings);
    EXPECT_EQ(bm25_stats.total_doc_length.load(std::memory_order_relaxed), old_bm25_length);
    EXPECT_EQ(bm25_stats.doc_count.load(std::memory_order_relaxed), old_bm25_count);
    EXPECT_EQ(stats.GetReplInsertsApplied(), old_insert_applied);
    EXPECT_EQ(stats.GetReplInsertsSkipped(), old_insert_skipped);
    EXPECT_EQ(stats.GetReplUpdatesApplied(), old_updates_applied);
    EXPECT_EQ(stats.GetReplUpdatesAdded(), old_updates_added);
    EXPECT_EQ(stats.GetReplUpdatesRemoved(), old_updates_removed);
    EXPECT_EQ(stats.GetReplUpdatesModified(), old_updates_modified);
    EXPECT_EQ(stats.GetReplUpdatesSkipped(), old_updates_skipped);
    EXPECT_EQ(stats.GetReplDeletesApplied(), old_deletes_applied);
    EXPECT_EQ(stats.GetReplDeletesSkipped(), old_deletes_skipped);
    EXPECT_TRUE(cache_manager.Lookup(cached_query).has_value());
  };

  BinlogEvent oversized_update =
      BinlogEvent::CreateUpdate(table_config_.name, "pk_large_update", oversized_source, "alpha beta");
  oversized_update.filters["status"] = static_cast<int32_t>(2);
  mygram::utils::Error update_error;
  EXPECT_FALSE(BinlogEventProcessor::ProcessEvent(oversized_update, *index_, *doc_store_, table_config_, mysql_config_,
                                                  &stats, &cache_manager, &bm25_stats, &update_error));
  EXPECT_EQ(update_error.code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(update_error.message().find("normalized_text length 16777233"), std::string::npos);
  expect_unchanged_after_failure();

  BinlogEvent oversized_key_change =
      BinlogEvent::CreateUpdate(table_config_.name, "pk_large_update_new", oversized_source, "alpha beta");
  oversized_key_change.old_primary_key = "pk_large_update";
  oversized_key_change.old_primary_key_present = true;
  oversized_key_change.filters["status"] = static_cast<int32_t>(3);
  mygram::utils::Error key_change_error;
  EXPECT_FALSE(BinlogEventProcessor::ProcessEvent(oversized_key_change, *index_, *doc_store_, table_config_,
                                                  mysql_config_, &stats, &cache_manager, &bm25_stats,
                                                  &key_change_error));
  EXPECT_EQ(key_change_error.code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(key_change_error.message().find("normalized_text length 16777233"), std::string::npos);
  expect_unchanged_after_failure();
}

TEST_F(BinlogEventProcessorTest, DiscardedRowsDoNotValidateUnusedTextOrDeleteKeys) {
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  const std::string oversized_source = MakeNfkcExpansionSource();
  BinlogEvent filtered_insert = BinlogEvent::CreateInsert(table_config_.name, "pk_filtered", oversized_source);
  filtered_insert.filters["status"] = static_cast<int32_t>(0);
  EXPECT_TRUE(BinlogEventProcessor::ProcessEvent(filtered_insert, *index_, *doc_store_, table_config_, mysql_config_));
  EXPECT_FALSE(doc_store_->GetDocId("pk_filtered").has_value());

  BinlogEvent long_missing_delete = BinlogEvent::CreateDelete(table_config_.name, std::string(1024 * 1024 + 1, 'k'));
  EXPECT_TRUE(
      BinlogEventProcessor::ProcessEvent(long_missing_delete, *index_, *doc_store_, table_config_, mysql_config_));

  BinlogEvent insert_event = BinlogEvent::CreateInsert(table_config_.name, "pk_transition_out", "old text");
  insert_event.filters["status"] = static_cast<int32_t>(1);
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_));
  auto out_of_required =
      BinlogEvent::CreateUpdate(table_config_.name, "pk_transition_out", oversized_source, "old text");
  out_of_required.filters["status"] = static_cast<int32_t>(0);
  EXPECT_TRUE(BinlogEventProcessor::ProcessEvent(out_of_required, *index_, *doc_store_, table_config_, mysql_config_));
  EXPECT_FALSE(doc_store_->GetDocId("pk_transition_out").has_value());
  EXPECT_TRUE(index_->SearchAnd({"ol"}).empty());
}

/**
 * @brief Test that cache_manager parameter defaults to nullptr (backwards compatibility)
 */
TEST_F(BinlogEventProcessorTest, ProcessEventWithNullCacheManager) {
  BinlogEvent event = BinlogEvent::CreateInsert("test_table", "pk_cache1", "hello world");
  EXPECT_TRUE(BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_));
}

TEST_F(BinlogEventProcessorTest, CacheInvalidationUsesNormalizedBinlogText) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;

  cache::NgramConfigMap ngram_configs;
  cache::NgramConfig ngram_config{};
  ngram_config.ngram_size = index_->GetNgramSize();
  ngram_config.kanji_ngram_size = index_->GetKanjiNgramSize();
  ngram_config.cross_boundary_ngrams = index_->GetCrossBoundaryNgrams();
  ngram_configs[table_config_.name] = ngram_config;
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = table_config_.name;
  query.search_text = "abc";
  query.limit = 100;
  query.limit_explicit = false;
  AttachCanonicalCacheKey(query, *index_);

  ASSERT_TRUE(mygramdb::testing::InsertCacheEntry(cache_manager, query, {1}, {"ab", "bc"}, 15.0, index_->GetNgramSize(),
                                                  index_->GetKanjiNgramSize(), index_->GetCrossBoundaryNgrams()));
  ASSERT_TRUE(cache_manager.Lookup(query).has_value());

  BinlogEvent insert_event = BinlogEvent::CreateInsert(table_config_.name, "pk_fullwidth", "ＡＢＣ");
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));

  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_FALSE(cache_manager.Lookup(query).has_value())
      << "full-width binlog text must be normalized before cache invalidation n-gram extraction";
}

TEST_F(BinlogEventProcessorTest, SignedZeroFilterChangeInvalidatesCachedResults) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;

  cache::NgramConfigMap ngram_configs;
  cache::NgramConfig ngram_config{};
  ngram_config.ngram_size = index_->GetNgramSize();
  ngram_config.kanji_ngram_size = index_->GetKanjiNgramSize();
  ngram_config.cross_boundary_ngrams = index_->GetCrossBoundaryNgrams();
  ngram_configs[table_config_.name] = ngram_config;
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  BinlogEvent insert_event = BinlogEvent::CreateInsert(table_config_.name, "pk1", "alpha");
  insert_event.filters["score"] = 0.0;
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = table_config_.name;
  query.search_text = "alpha";
  query.filters.push_back({"score", query::FilterOp::EQ, "0"});
  query.limit = 100;
  AttachCanonicalCacheKey(query, *index_);
  ASSERT_TRUE(mygramdb::testing::InsertCacheEntry(cache_manager, query, {1}, {"al", "lp", "ph", "ha"}, 15.0,
                                                  index_->GetNgramSize(), index_->GetKanjiNgramSize(),
                                                  index_->GetCrossBoundaryNgrams()));
  ASSERT_TRUE(cache_manager.Lookup(query).has_value());

  BinlogEvent update_event = BinlogEvent::CreateUpdate(table_config_.name, "pk1", "alpha", "alpha");
  update_event.filters["score"] = -0.0;
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));

  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_FALSE(cache_manager.Lookup(query).has_value())
      << "the filter index files 0.0 and -0.0 separately, so the cached result is stale";
}

TEST_F(BinlogEventProcessorTest, AlterTableClearsTableCacheWithoutClearingData) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;

  cache::NgramConfigMap ngram_configs;
  cache::NgramConfig ngram_config{};
  ngram_config.ngram_size = index_->GetNgramSize();
  ngram_config.kanji_ngram_size = index_->GetKanjiNgramSize();
  ngram_config.cross_boundary_ngrams = index_->GetCrossBoundaryNgrams();
  ngram_configs[table_config_.name] = ngram_config;
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  BinlogEvent insert_event = BinlogEvent::CreateInsert(table_config_.name, "pk1", "alpha beta");
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = table_config_.name;
  query.search_text = "alpha";
  query.limit = 100;
  AttachCanonicalCacheKey(query, *index_);
  ASSERT_TRUE(mygramdb::testing::InsertCacheEntry(cache_manager, query, {1}, {"al", "lp", "ph", "ha"}, 15.0,
                                                  index_->GetNgramSize(), index_->GetKanjiNgramSize(),
                                                  index_->GetCrossBoundaryNgrams()));
  ASSERT_TRUE(cache_manager.Lookup(query).has_value());

  BinlogEvent alter_event = BinlogEvent::CreateDDL(table_config_, "ALTER TABLE test_table ADD COLUMN status INT");
  EXPECT_TRUE(BinlogEventProcessor::ProcessEvent(alter_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));

  EXPECT_EQ(doc_store_->Size(), 1);
  EXPECT_EQ(index_->SearchAnd({"al"}).size(), 1);
  EXPECT_FALSE(cache_manager.Lookup(query).has_value());
}

/**
 * Rows with empty text hold no postings, so deleting or updating one needs
 * neither a scan of every term nor a table-wide cache clear.
 */
TEST_F(BinlogEventProcessorTest, EmptyTextRowChangesSkipPurgeScanAndTableCacheClear) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;

  cache::NgramConfigMap ngram_configs;
  cache::NgramConfig ngram_config{};
  ngram_config.ngram_size = index_->GetNgramSize();
  ngram_config.kanji_ngram_size = index_->GetKanjiNgramSize();
  ngram_config.cross_boundary_ngrams = index_->GetCrossBoundaryNgrams();
  ngram_configs[table_config_.name] = ngram_config;
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  BinlogEvent insert_text = BinlogEvent::CreateInsert(table_config_.name, "pk-text", "alpha beta");
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_text, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));
  for (const char* pk : {"pk-empty-delete", "pk-empty-update"}) {
    BinlogEvent insert_empty = BinlogEvent::CreateInsert(table_config_.name, pk, "");
    insert_empty.text_state = TextValueState::kPresent;
    ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_empty, *index_, *doc_store_, table_config_, mysql_config_,
                                                   nullptr, &cache_manager));
  }
  auto text_doc_id = doc_store_->GetDocId("pk-text");
  ASSERT_TRUE(text_doc_id.has_value());

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = table_config_.name;
  query.search_text = "alpha";
  query.limit = 100;
  AttachCanonicalCacheKey(query, *index_);
  ASSERT_TRUE(mygramdb::testing::InsertCacheEntry(cache_manager, query, {*text_doc_id}, {"al", "lp", "ph", "ha"}, 15.0,
                                                  index_->GetNgramSize(), index_->GetKanjiNgramSize(),
                                                  index_->GetCrossBoundaryNgrams()));
  ASSERT_TRUE(cache_manager.Lookup(query).has_value());

#ifdef MYGRAMDB_INDEX_TEST_HOOKS
  const uint64_t scans_before = index_->PurgeScanCountForTesting();
#endif

  BinlogEvent delete_event = BinlogEvent::CreateDelete(table_config_.name, "pk-empty-delete", "");
  delete_event.text_state = TextValueState::kPresent;
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(delete_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));
  EXPECT_FALSE(doc_store_->GetDocId("pk-empty-delete").has_value());

  BinlogEvent update_event = BinlogEvent::CreateUpdate(table_config_.name, "pk-empty-update", "zulu", "");
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(update_event, *index_, *doc_store_, table_config_, mysql_config_,
                                                 nullptr, &cache_manager));
  auto updated_doc_id = doc_store_->GetDocId("pk-empty-update");
  ASSERT_TRUE(updated_doc_id.has_value());
  EXPECT_EQ(index_->SearchAnd({"zu", "ul", "lu"}), std::vector<storage::DocId>{*updated_doc_id});

#ifdef MYGRAMDB_INDEX_TEST_HOOKS
  EXPECT_EQ(index_->PurgeScanCountForTesting(), scans_before) << "an empty-text row must not scan every term";
#endif
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_TRUE(cache_manager.Lookup(query).has_value()) << "an empty-text row must not clear the table cache";
  EXPECT_EQ(index_->SearchAnd({"al", "lp"}), std::vector<storage::DocId>{*text_doc_id});
}

/**
 * @brief Test DDLType classification via CreateDDL factory
 */
TEST_F(BinlogEventProcessorTest, DDLTypeClassification) {
  config::TableConfig t;
  t.name = "t";

  // TRUNCATE
  auto truncate_event = BinlogEvent::CreateDDL(t, "TRUNCATE TABLE t");
  EXPECT_EQ(truncate_event.ddl_type, DDLType::kTruncate);

  // ALTER
  auto alter_event = BinlogEvent::CreateDDL(t, "ALTER TABLE t ADD COLUMN x INT");
  EXPECT_EQ(alter_event.ddl_type, DDLType::kAlter);

  auto create_event = BinlogEvent::CreateDDL(t, "CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY)");
  EXPECT_EQ(create_event.ddl_type, DDLType::kCreate);

  // DROP
  auto drop_event = BinlogEvent::CreateDDL(t, "DROP TABLE t");
  EXPECT_EQ(drop_event.ddl_type, DDLType::kDrop);

  // RENAME
  auto rename_event = BinlogEvent::CreateDDL(t, "RENAME TABLE t TO t2");
  EXPECT_EQ(rename_event.ddl_type, DDLType::kRename);

  // Index DDL on the table is re-validated like ALTER TABLE
  auto index_event = BinlogEvent::CreateDDL(t, "CREATE INDEX idx ON t(x)");
  EXPECT_EQ(index_event.ddl_type, DDLType::kAlter);

  // Unknown DDL
  auto unknown_event = BinlogEvent::CreateDDL(t, "CREATE VIEW v AS SELECT x FROM t");
  EXPECT_EQ(unknown_event.ddl_type, DDLType::kUnknown);

  // Case insensitive
  auto lower_truncate = BinlogEvent::CreateDDL(t, "truncate table t");
  EXPECT_EQ(lower_truncate.ddl_type, DDLType::kTruncate);
}

/**
 * @brief Test that ALTER TABLE ... DROP COLUMN is classified as ALTER, not DROP
 *
 * The statement is classified by its leading verb, so a DROP inside ALTER TABLE stays ALTER.
 */
TEST_F(BinlogEventProcessorTest, AlterDropColumnClassifiedAsAlter) {
  config::TableConfig t;
  t.name = "t";
  auto event = BinlogEvent::CreateDDL(t, "ALTER TABLE t DROP COLUMN old_col");
  EXPECT_EQ(event.ddl_type, DDLType::kAlter);
}

/**
 * @brief Test that DDL events with pre-classified type are processed correctly
 */
TEST_F(BinlogEventProcessorTest, DDLTypeUsedInProcessing) {
  // INSERT a document first
  BinlogEvent insert_event = BinlogEvent::CreateInsert("test_table", "pk1", "alpha beta");
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(insert_event, *index_, *doc_store_, table_config_, mysql_config_));

  ASSERT_EQ(doc_store_->Size(), 1);

  // Process ALTER DDL - should NOT clear data (only logs warning)
  BinlogEvent alter_event = BinlogEvent::CreateDDL(table_config_, "ALTER TABLE test_table ADD COLUMN x INT");
  EXPECT_TRUE(BinlogEventProcessor::ProcessEvent(alter_event, *index_, *doc_store_, table_config_, mysql_config_));

  // Data should still be present after ALTER
  EXPECT_EQ(doc_store_->Size(), 1);
  EXPECT_EQ(index_->SearchAnd({"al"}).size(), 1);
}

TEST_F(BinlogEventProcessorTest, ConcurrentApplyAndSearchIsTsanClean) {
  std::atomic<bool> stop{false};
  std::atomic<bool> writer_ok{true};

  std::thread reader([&]() {
    while (!stop.load(std::memory_order_acquire)) {
      auto results = index_->SearchAnd({"do"});
      for (storage::DocId doc_id : results) {
        (void)doc_store_->GetNormalizedText(doc_id);
      }
    }
  });

  std::thread writer([&]() {
    for (int i = 0; i < 200; ++i) {
      BinlogEvent event;
      event.type = BinlogEventType::INSERT;
      event.table_name = "test_table";
      event.primary_key = "pk" + std::to_string(i);
      event.text = "document " + std::to_string(i);
      if (!BinlogEventProcessor::ProcessEvent(event, *index_, *doc_store_, table_config_, mysql_config_, nullptr)) {
        writer_ok.store(false, std::memory_order_release);
        break;
      }
    }
    stop.store(true, std::memory_order_release);
  });

  writer.join();
  reader.join();
  EXPECT_TRUE(writer_ok.load(std::memory_order_acquire));
}

/**
 * @brief UPDATE and DELETE drop every posting of a document restored without text
 *
 * A dump written while text storage was off restores postings with no text to
 * diff against. Applying a row change must still leave no posting list naming
 * the old document.
 */
TEST_F(BinlogEventProcessorTest, ChangesToDocumentsRestoredWithoutTextLeaveNoStalePostings) {
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "int";
  required_filter.op = "=";
  required_filter.value = "1";
  table_config_.required_filters.push_back(required_filter);

  std::stringstream store_dump;
  std::stringstream index_dump;
  {
    storage::DocumentStore source_store;
    source_store.SetStoreTexts(false);
    index::Index source_index;
    for (const auto& [pk, text] :
         std::vector<std::pair<std::string, std::string>>{{"pk1", "alpha"}, {"pk2", "bravo"}, {"pk3", "quiz"}}) {
      const std::string normalized = source_index.NormalizeText(text);
      auto doc_id = source_store.AddDocument(pk, {{"status", static_cast<int32_t>(1)}}, normalized, text);
      ASSERT_TRUE(doc_id.has_value());
      source_index.AddDocument(*doc_id, normalized);
    }
    ASSERT_TRUE(source_store.SaveToStream(store_dump).has_value());
    ASSERT_TRUE(source_index.SaveToStream(index_dump).has_value());
  }
  ASSERT_TRUE(doc_store_->LoadFromStream(store_dump).has_value());
  ASSERT_TRUE(index_->LoadFromStream(index_dump).has_value());
  for (const char* pk : {"pk1", "pk2", "pk3"}) {
    auto doc_id = doc_store_->GetDocId(pk);
    ASSERT_TRUE(doc_id.has_value());
    ASSERT_FALSE(doc_store_->GetNormalizedText(*doc_id).has_value()) << pk << " should restore without text";
  }

  auto delete_event = BinlogEvent::CreateDelete("test_table", "pk1", "alpha");
  delete_event.filters["status"] = static_cast<int32_t>(1);
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(delete_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto modify_event = BinlogEvent::CreateUpdate("test_table", "pk2", "xenon", "bravo");
  modify_event.filters["status"] = static_cast<int32_t>(1);
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(modify_event, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  auto transition_out = BinlogEvent::CreateUpdate("test_table", "pk3", "quiz", "quiz");
  transition_out.filters["status"] = static_cast<int32_t>(0);
  ASSERT_TRUE(
      BinlogEventProcessor::ProcessEvent(transition_out, *index_, *doc_store_, table_config_, mysql_config_, nullptr));

  EXPECT_TRUE(index_->SearchOr({"al", "lp", "ph", "ha"}).empty()) << "deleted document still indexed";
  EXPECT_TRUE(index_->SearchOr({"br", "ra", "av", "vo"}).empty()) << "old text of updated document still indexed";
  EXPECT_TRUE(index_->SearchOr({"qu", "ui", "iz"}).empty()) << "document that left required_filters still indexed";

  auto pk2 = doc_store_->GetDocId("pk2");
  ASSERT_TRUE(pk2.has_value());
  EXPECT_EQ(index_->SearchAnd({"xe", "en", "no", "on"}), std::vector<storage::DocId>{*pk2});
  EXPECT_EQ(doc_store_->GetNormalizedText(*pk2), std::optional<std::string>("xenon"));
  EXPECT_EQ(index_->TermCount(), 4U) << "only the new text's n-grams may remain";
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
