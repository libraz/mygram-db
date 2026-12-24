/**
 * @file document_store_pk_order_test.cpp
 * @brief Live set and primary-key order exception set of DocumentStore
 */

#include <gtest/gtest.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <atomic>
#include <new>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "storage/document_store.h"
#include "support/log_capture.h"
#include "support/roaring_alloc_hook.h"
#include "utils/roaring_bitmap_ptr.h"

using mygramdb::storage::DocId;
using mygramdb::storage::DocumentStore;

namespace {

using mygramdb::testing::FailingRoaringAllocations;
using mygramdb::testing::LogCapture;
using mygramdb::testing::RoaringAllocationHook;

class RoaringHookEnvironment final : public ::testing::Environment {
 public:
  void SetUp() override { RoaringAllocationHook::Install(); }
};

[[maybe_unused]] ::testing::Environment* const kRoaringHookEnvironment =
    ::testing::AddGlobalTestEnvironment(new RoaringHookEnvironment);

using mygram::utils::RoaringToVector;

std::vector<DocId> Live(const DocumentStore& store) {
  auto snapshot = store.SnapshotLiveDocs();
  EXPECT_TRUE(snapshot.has_value());
  return snapshot ? RoaringToVector(**snapshot) : std::vector<DocId>{};
}

std::vector<DocId> Exceptions(const DocumentStore& store) {
  auto snapshot = store.SnapshotPrimaryKeyOrderExceptions();
  EXPECT_TRUE(snapshot.has_value());
  return snapshot ? RoaringToVector(**snapshot) : std::vector<DocId>{};
}

DocId Add(DocumentStore& store, const std::string& primary_key) {
  auto doc_id = store.AddDocument(primary_key);
  EXPECT_TRUE(doc_id.has_value()) << primary_key;
  return doc_id ? *doc_id : 0;
}

size_t CountOccurrences(const std::string& text, const std::string& needle) {
  size_t count = 0;
  for (size_t pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size())) {
    ++count;
  }
  return count;
}

}  // namespace

TEST(DocumentStorePkOrderTest, LoadInPrimaryKeyOrderHasNoExceptions) {
  DocumentStore store;
  std::vector<DocumentStore::DocumentItem> items;
  for (int key = 1; key <= 1000; ++key) {
    items.push_back({std::to_string(key * 3), {}, "", ""});
  }
  auto doc_ids = store.AddDocumentBatch(items);
  ASSERT_TRUE(doc_ids.has_value());

  EXPECT_EQ(store.PrimaryKeyOrderExceptionCount(), 0U);
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());
  EXPECT_EQ(Live(store), *doc_ids);
}

TEST(DocumentStorePkOrderTest, ExceptionDefinitionFollowsLargestInOrderKey) {
  DocumentStore store;
  const DocId five = Add(store, "5");
  const DocId three = Add(store, "3");
  const DocId empty = Add(store, "");
  const DocId padded_seven = Add(store, "007");
  const DocId seven = Add(store, "7");
  const DocId negative = Add(store, "-1");
  const DocId plus = Add(store, "+8");
  const DocId uint64_max = Add(store, "18446744073709551615");
  const DocId after_max = Add(store, "9");
  // Past the integer range a key is text, and this text sorts after every integer.
  const DocId overflow = Add(store, "18446744073709551616");
  const DocId text = Add(store, "x");
  const DocId integer_after_text = Add(store, "18446744073709551614");
  const DocId other_script = Add(store, "\xE6\x97\xA5\xE6\x9C\xAC");
  const DocId latin_after_other_script = Add(store, "z");

  EXPECT_EQ(Exceptions(store), (std::vector<DocId>{three, empty, seven, negative, plus, after_max, integer_after_text,
                                                   latin_after_other_script}));
  EXPECT_EQ(Live(store),
            (std::vector<DocId>{five, three, empty, padded_seven, seven, negative, plus, uint64_max, after_max,
                                overflow, text, integer_after_text, other_script, latin_after_other_script}));
  EXPECT_EQ(store.PrimaryKeyOrderExceptionCount(), 8U);
  EXPECT_FALSE(store.IsPrimaryKeyDocIdOrderValid());
}

TEST(DocumentStorePkOrderTest, KeysReadInTheirOwnOrderHaveNoExceptions) {
  const std::vector<std::vector<std::string>> tables = {
      {"-9223372036854775808", "-20", "-3", "0", "7", "10", "18446744073709551615"},
      {"0b9c2f6e-1f0a-4c55-9d53-0a6f7f1f7a01", "3d0e7a10-52b1-4a8e-8c1c-6b1f0e4d2c3b",
       "9a4f1f52-0e3c-47d4-b8f6-1d2c3b4a5968", "f81d4fae-7dec-41d0-a765-00a0c91e6bf6"},
      {"", "A1", "B2", "a1", "b2", "\xC3\xA9"},
  };
  for (const auto& keys : tables) {
    DocumentStore store;
    for (const auto& key : keys) {
      Add(store, key);
    }
    EXPECT_TRUE(Exceptions(store).empty()) << keys.front() << " .. " << keys.back();
  }
}

TEST(DocumentStorePkOrderTest, UnsignedKeysAreComparedByValue) {
  std::mt19937_64 random(1);
  DocumentStore store;
  std::vector<DocId> expected;
  std::optional<uint64_t> largest;
  for (int i = 0; i < 5000; ++i) {
    // Every length from one digit to twenty, with an occasional zero-padded key
    const uint64_t value = random() >> (63 - (static_cast<unsigned>(i) / 80));
    const std::string padding(random() % 8 == 0 ? 2 : 0, '0');
    const size_t size_before = store.Size();
    auto doc_id = store.AddDocument(padding + std::to_string(value));
    ASSERT_TRUE(doc_id.has_value());
    if (store.Size() == size_before) {
      continue;  // duplicate key
    }
    if (largest.has_value() && value <= *largest) {
      expected.push_back(*doc_id);
    } else {
      largest = value;
    }
  }
  EXPECT_EQ(Exceptions(store), expected);
}

TEST(DocumentStorePkOrderTest, KeysInACaseInsensitiveOrderKeepExceptions) {
  DocumentStore store;
  Add(store, "apple");
  const DocId banana = Add(store, "Banana");
  Add(store, "cherry");
  EXPECT_EQ(Exceptions(store), (std::vector<DocId>{banana}));
}

TEST(DocumentStorePkOrderTest, DuplicatePrimaryKeyChangesNothing) {
  DocumentStore store;
  const DocId first = Add(store, "10");
  EXPECT_EQ(Add(store, "10"), first);
  auto batch = store.AddDocumentBatch({{"10", {}, "", ""}, {"20", {}, "", ""}, {"20", {}, "", ""}});
  ASSERT_TRUE(batch.has_value());

  EXPECT_EQ(Live(store), (std::vector<DocId>{first, (*batch)[1]}));
  EXPECT_TRUE(Exceptions(store).empty());
}

TEST(DocumentStorePkOrderTest, DeleteDoesNotInvalidateOrder) {
  DocumentStore store;
  const DocId one = Add(store, "1");
  const DocId two = Add(store, "2");
  const DocId three = Add(store, "3");

  ASSERT_TRUE(store.RemoveDocument(two));
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());
  EXPECT_EQ(Live(store), (std::vector<DocId>{one, three}));

  const DocId reinserted = Add(store, "2");
  EXPECT_EQ(Exceptions(store), (std::vector<DocId>{reinserted}));
  ASSERT_TRUE(store.RemoveDocument(reinserted));
  EXPECT_TRUE(Exceptions(store).empty());
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());
  EXPECT_EQ(Live(store), (std::vector<DocId>{one, three}));
  EXPECT_FALSE(store.RemoveDocument(reinserted));
}

TEST(DocumentStorePkOrderTest, RemovedOutlierStillRaisesTheBar) {
  DocumentStore store;
  Add(store, "1");
  const DocId outlier = Add(store, "1000");
  ASSERT_TRUE(store.RemoveDocument(outlier));

  const DocId later = Add(store, "5");
  EXPECT_EQ(Exceptions(store), (std::vector<DocId>{later}));
}

TEST(DocumentStorePkOrderTest, GetAllDocIdsMatchesLiveSet) {
  DocumentStore store;
  for (int key = 0; key < 200; ++key) {
    Add(store, std::to_string(key % 7 == 0 ? 1000 - key : key));
  }
  for (DocId doc_id = 1; doc_id <= 200; doc_id += 3) {
    ASSERT_TRUE(store.RemoveDocument(doc_id));
  }
  const auto all = store.GetAllDocIds();
  EXPECT_EQ(all, Live(store));
  EXPECT_EQ(all.size(), store.Size());
  EXPECT_TRUE(std::is_sorted(all.begin(), all.end()));
}

TEST(DocumentStorePkOrderTest, ClearEmptiesBothSetsAndResetsLargestKey) {
  DocumentStore store;
  Add(store, "100");
  Add(store, "50");
  ASSERT_FALSE(store.IsPrimaryKeyDocIdOrderValid());

  store.Clear();
  EXPECT_TRUE(Live(store).empty());
  EXPECT_TRUE(Exceptions(store).empty());
  EXPECT_TRUE(store.IsPrimaryKeyDocIdOrderValid());

  const DocId one = Add(store, "1");
  EXPECT_TRUE(Exceptions(store).empty());
  EXPECT_EQ(Live(store), (std::vector<DocId>{one}));
}

TEST(DocumentStorePkOrderTest, LoadRecomputesInDocIdOrder) {
  DocumentStore source;
  Add(source, "10");
  const DocId twenty = Add(source, "20");
  Add(source, "15");
  const DocId text = Add(source, "+1");
  Add(source, "30");
  ASSERT_TRUE(source.RemoveDocument(twenty));

  std::stringstream stream;
  ASSERT_TRUE(source.SaveToStream(stream).has_value());
  DocumentStore loaded;
  Add(loaded, "999");
  Add(loaded, "1");
  ASSERT_TRUE(loaded.LoadFromStream(stream).has_value());

  // With 20 gone, 15 follows 10 in DocID order and is in order again.
  EXPECT_EQ(Exceptions(loaded), (std::vector<DocId>{text}));
  EXPECT_EQ(Live(loaded), Live(source));
  EXPECT_NE(Exceptions(source), Exceptions(loaded));

  Add(loaded, "31");
  const DocId twenty_five = Add(loaded, "25");
  EXPECT_EQ(Exceptions(loaded), (std::vector<DocId>{text, twenty_five}));
  EXPECT_EQ(Live(loaded).back(), twenty_five);
}

TEST(DocumentStorePkOrderTest, ReplaceWithLoadedSwapsBothSets) {
  DocumentStore target;
  const DocId target_doc = Add(target, "5");
  const DocId target_exception = Add(target, "4");

  DocumentStore staged;
  const DocId staged_doc = Add(staged, "100");

  target.ReplaceWithLoaded(staged);
  EXPECT_EQ(Live(target), (std::vector<DocId>{staged_doc}));
  EXPECT_TRUE(Exceptions(target).empty());
  EXPECT_EQ(Live(staged), (std::vector<DocId>{target_doc, target_exception}));
  EXPECT_EQ(Exceptions(staged), (std::vector<DocId>{target_exception}));

  const DocId next = Add(target, "50");
  EXPECT_EQ(Exceptions(target), (std::vector<DocId>{next}));
}

TEST(DocumentStorePkOrderTest, SnapshotForListingIsConsistentUnderConcurrentWrites) {
  DocumentStore store;
  std::atomic<bool> stop{false};
  std::thread writer([&] {
    for (int round = 0; round < 2000 && !stop.load(); ++round) {
      auto added = store.AddDocument(std::to_string(round % 2 == 0 ? round : 1));
      if (added && round % 3 == 0) {
        store.RemoveDocument(*added);
      }
    }
  });

  for (int i = 0; i < 500; ++i) {
    auto snapshot = store.SnapshotForListing();
    ASSERT_TRUE(snapshot.has_value());
    ASSERT_NE(snapshot->live, nullptr);
    ASSERT_NE(snapshot->pk_order_exceptions, nullptr);
    EXPECT_TRUE(roaring_bitmap_is_subset(snapshot->pk_order_exceptions.get(), snapshot->live.get()));
  }
  stop.store(true);
  writer.join();

  auto final_snapshot = store.SnapshotForListing();
  ASSERT_TRUE(final_snapshot.has_value());
  EXPECT_EQ(RoaringToVector(*final_snapshot->live), store.GetAllDocIds());
  EXPECT_EQ(RoaringToVector(*final_snapshot->pk_order_exceptions), Exceptions(store));
}

TEST(DocumentStorePkOrderTest, SnapshotCopyFailureIsInternalError) {
  DocumentStore store;
  Add(store, "1");
  Add(store, "0");

  FailingRoaringAllocations fail_all(0);
  auto live = store.SnapshotLiveDocs();
  auto exceptions = store.SnapshotPrimaryKeyOrderExceptions();
  auto listing = store.SnapshotForListing();
  ASSERT_FALSE(live.has_value());
  ASSERT_FALSE(exceptions.has_value());
  ASSERT_FALSE(listing.has_value());
  EXPECT_EQ(live.error().code(), mygram::utils::ErrorCode::kInternalError);
  EXPECT_EQ(exceptions.error().code(), mygram::utils::ErrorCode::kInternalError);
  EXPECT_EQ(listing.error().code(), mygram::utils::ErrorCode::kInternalError);
}

TEST(DocumentStorePkOrderTest, AddAllocationFailureLeavesStoreUnchanged) {
  int failures = 0;
  for (int64_t allowed = 0; allowed < 16; ++allowed) {
    DocumentStore store;
    const DocId kept = Add(store, "10");
    bool failed = false;
    {
      FailingRoaringAllocations fail_after(allowed);
      auto added = store.AddDocument("5", {{"category", int32_t{3}}});
      failed = !added.has_value();
    }
    if (!failed) {
      continue;
    }
    ++failures;
    SCOPED_TRACE(allowed);
    EXPECT_EQ(store.Size(), 1U);
    EXPECT_FALSE(store.GetDocId("5").has_value());
    EXPECT_EQ(Live(store), (std::vector<DocId>{kept}));
    EXPECT_TRUE(Exceptions(store).empty());
    EXPECT_TRUE(store.FilterByValue("category", int32_t{3}).empty());
    EXPECT_EQ(Exceptions(store).size(), store.PrimaryKeyOrderExceptionCount());

    const DocId retried = Add(store, "5");
    EXPECT_EQ(Exceptions(store), (std::vector<DocId>{retried}));
  }
  EXPECT_GT(failures, 0);
}

TEST(DocumentStorePkOrderTest, BatchAllocationFailureKeepsSetsInStepWithMaps) {
  int failures = 0;
  for (int64_t allowed = 0; allowed < 16; ++allowed) {
    DocumentStore store;
    bool failed = false;
    {
      FailingRoaringAllocations fail_after(allowed);
      auto added = store.AddDocumentBatch({{"3", {}, "", ""}, {"1", {}, "", ""}, {"70000", {}, "", ""}});
      failed = !added.has_value();
    }
    if (!failed) {
      continue;
    }
    ++failures;
    SCOPED_TRACE(allowed);
    // Documents committed before the failing one stay; the sets describe exactly them.
    const auto live = Live(store);
    EXPECT_EQ(live.size(), store.Size());
    for (DocId doc_id : live) {
      EXPECT_TRUE(store.GetPrimaryKey(doc_id).has_value());
    }
    for (DocId doc_id : Exceptions(store)) {
      EXPECT_EQ(store.GetPrimaryKey(doc_id), std::optional<std::string>("1"));
    }
  }
  EXPECT_GT(failures, 0);
}

TEST(DocumentStorePkOrderTest, LoadAllocationFailureLeavesStoreUnchanged) {
  DocumentStore source;
  for (int key = 0; key < 50; ++key) {
    Add(source, std::to_string(key % 5 == 0 ? 100 - key : key));
  }
  std::stringstream saved;
  ASSERT_TRUE(source.SaveToStream(saved).has_value());
  const std::string bytes = saved.str();

  int failures = 0;
  for (int64_t allowed = 0; allowed < 32; ++allowed) {
    DocumentStore target;
    const DocId kept = Add(target, "7");
    const DocId kept_exception = Add(target, "6");
    std::stringstream stream(bytes);
    bool failed = false;
    {
      FailingRoaringAllocations fail_after(allowed);
      try {
        failed = !target.LoadFromStream(stream).has_value();
      } catch (const std::bad_alloc&) {
        failed = true;
      }
    }
    if (!failed) {
      continue;
    }
    ++failures;
    SCOPED_TRACE(allowed);
    EXPECT_EQ(target.Size(), 2U);
    EXPECT_EQ(Live(target), (std::vector<DocId>{kept, kept_exception}));
    EXPECT_EQ(Exceptions(target), (std::vector<DocId>{kept_exception}));
  }
  EXPECT_GT(failures, 0);
}

TEST(DocumentStorePkOrderTest, ExceptionCountWarningIsLoggedOnce) {
  DocumentStore store;
  Add(store, "1000000000");
  std::vector<DocumentStore::DocumentItem> items;
  const size_t threshold = DocumentStore::kPrimaryKeyOrderExceptionWarningThreshold;
  for (size_t key = 1; key <= threshold; ++key) {
    items.push_back({std::to_string(key), {}, "", ""});
  }
  ASSERT_TRUE(store.AddDocumentBatch(items).has_value());
  ASSERT_EQ(store.PrimaryKeyOrderExceptionCount(), threshold);

  LogCapture capture(spdlog::level::warn);
  Add(store, std::to_string(threshold + 1));
  Add(store, std::to_string(threshold + 2));
  const std::string text = capture.Text();
  EXPECT_EQ(CountOccurrences(text, "primary_key_order_exceptions_high"), 1U) << text;
  EXPECT_NE(text.find("SYNC"), std::string::npos) << text;
}
