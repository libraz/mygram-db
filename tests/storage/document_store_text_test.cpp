/**
 * @file document_store_text_test.cpp
 * @brief Stored texts of DocumentStore: setting, reading and walking them in chunks
 */

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <numeric>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "document_store_test_access.h"
#include "storage/document_store.h"
#include "storage/dump_format_limits.h"
#include "utils/string_utils.h"

using namespace mygramdb::storage;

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
