/**
 * @file posting_list_encoding_test.cpp
 * @brief Encodings of a posting list: delta and Roaring, conversion and decoding
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <vector>

#include "index/posting_list.h"
#include "posting_list_test_fixture.h"

using namespace mygramdb::index;

TEST_F(PostingListTest, LargeFixedWidthDeltaSelfConvertsToRoaring) {
  PostingList posting;
  std::vector<DocId> ids;
  ids.reserve(4097);
  for (DocId id = 1; id <= 4097; ++id) {
    ids.push_back(id * 100);
  }

  posting.AddBatch(ids);

  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);
  EXPECT_EQ(posting.GetAll(), ids);
}

TEST_F(PostingListTest, RoaringCreateFailureKeepsDeltaData) {
  PostingList posting(0.01);
  std::vector<DocId> ids;
  for (DocId id = 1; id <= 50; ++id) {
    ids.push_back(id);
  }
  posting.AddBatch(ids);

  PostingList::FailNextRoaringOperationForTest(PostingList::TestRoaringFault::kCreate);
  posting.Optimize(50);

  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kFixedWidthDelta);
  EXPECT_EQ(posting.Size(), 50);
  EXPECT_EQ(posting.GetAll(), ids);

  posting.Optimize(50);
  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);
  EXPECT_EQ(posting.GetAll(), ids);
}

/**
 * @brief Test Optimize() correctly converts from Roaring to Delta without deadlock
 *
 * ConvertToDelta() runs under Optimize()'s unique_lock, so it reads the roaring
 * bitmap directly rather than through GetAll(): re-acquiring a std::shared_mutex
 * on the same thread is undefined behavior and typically deadlocks.
 */
TEST_F(PostingListTest, OptimizeRoaringToDeltaNoDeadlock) {
  // Use a very low threshold so that even a few docs trigger Roaring conversion
  PostingList posting(0.01);

  // Add enough documents to exceed the roaring threshold
  // With threshold 0.01 and total_docs=100, density=50/100=0.5 >> 0.01
  std::vector<DocId> doc_ids;
  for (DocId id = 1; id <= 50; ++id) {
    doc_ids.push_back(id);
  }
  posting.AddBatch(doc_ids);

  // First, convert to Roaring by calling Optimize with small total_docs
  // density = 50/100 = 0.5, threshold = 0.01, so 0.5 >= 0.01 triggers Roaring
  posting.Optimize(100);
  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  // Now convert back to Delta by calling Optimize with very large total_docs
  // density = 50/100000 = 0.0005, hysteresis threshold = 0.01 * 0.5 = 0.005
  // 0.0005 < 0.005, so this should trigger ConvertToDelta()
  posting.Optimize(100000);
  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kFixedWidthDelta);

  // Verify all data is preserved after the conversion
  EXPECT_EQ(posting.Size(), 50);
  for (DocId id = 1; id <= 50; ++id) {
    EXPECT_TRUE(posting.Contains(id)) << "DocID " << id << " should be preserved after Roaring->Delta conversion";
  }

  // Verify non-existent elements are still not found
  EXPECT_FALSE(posting.Contains(0));
  EXPECT_FALSE(posting.Contains(51));
  EXPECT_FALSE(posting.Contains(100));
}

TEST_F(PostingListTest, OptimizeKeepsLargeSparseListInRoaring) {
  PostingList posting(0.01);
  std::vector<DocId> doc_ids;
  doc_ids.reserve(5000);
  for (DocId id = 1; id <= 5000; ++id) {
    doc_ids.push_back(id * 1000);
  }
  posting.AddBatch(doc_ids);
  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  // Density is far below the hysteresis threshold, but converting more than
  // the automatic Roaring threshold back to delta would make Contains O(n).
  posting.Optimize(1000000000);

  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);
  EXPECT_EQ(posting.GetAll(), doc_ids);
}

/**
 * @brief Test Optimize() preserves data integrity through full round-trip conversion
 *
 * Verifies that data survives Delta -> Roaring -> Delta conversion cycle with
 * various doc ID patterns (sparse, dense, edge values).
 */
TEST_F(PostingListTest, OptimizeRoundTripPreservesData) {
  PostingList posting(0.01);

  // Add sparse doc IDs with gaps to test delta encoding correctness
  std::vector<DocId> original_ids = {1, 5, 10, 100, 500, 1000, 5000, 10000, 50000, 100000};
  posting.AddBatch(original_ids);

  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kFixedWidthDelta);

  // Convert to Roaring (density = 10/20 = 0.5 >> 0.01)
  posting.Optimize(20);
  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  // Verify data after Delta -> Roaring
  EXPECT_EQ(posting.Size(), original_ids.size());
  for (DocId id : original_ids) {
    EXPECT_TRUE(posting.Contains(id)) << "DocID " << id << " lost after Delta->Roaring";
  }

  // Convert back to Delta (density = 10/10000000 ≈ 0)
  posting.Optimize(10000000);
  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kFixedWidthDelta);

  // Verify data after Roaring -> Delta
  EXPECT_EQ(posting.Size(), original_ids.size());
  auto all_docs = posting.GetAll();
  ASSERT_EQ(all_docs.size(), original_ids.size());
  for (size_t i = 0; i < original_ids.size(); ++i) {
    EXPECT_EQ(all_docs[i], original_ids[i]) << "DocID mismatch at index " << i << " after round-trip conversion";
  }
}

// =============================================================================
// Delta encoding roundtrip tests
// =============================================================================

/**
 * @brief Test EncodeDelta/DecodeDelta roundtrip with sorted input
 */
TEST_F(PostingListTest, DeltaEncodingRoundtrip) {
  PostingList posting(0.5);

  // Add documents in order
  std::vector<DocId> doc_ids = {5, 10, 20, 50, 100, 500, 1000};
  for (auto id : doc_ids) {
    posting.Add(id);
  }

  // Verify all elements are retrievable
  auto all = posting.GetAll();
  ASSERT_EQ(all.size(), doc_ids.size());
  for (size_t i = 0; i < doc_ids.size(); ++i) {
    EXPECT_EQ(all[i], doc_ids[i]);
  }
}

/**
 * @brief Test delta encoding with empty input
 */
TEST_F(PostingListTest, DeltaEncodingEmpty) {
  PostingList posting(0.5);
  EXPECT_EQ(posting.Size(), 0);
  auto all = posting.GetAll();
  EXPECT_TRUE(all.empty());
}

/**
 * @brief Test delta encoding with single element
 */
TEST_F(PostingListTest, DeltaEncodingSingleElement) {
  PostingList posting(0.5);
  posting.Add(42);
  EXPECT_EQ(posting.Size(), 1);
  auto all = posting.GetAll();
  ASSERT_EQ(all.size(), 1);
  EXPECT_EQ(all[0], 42);
}

/**
 * @brief Test delta encoding with large DocId values
 */
TEST_F(PostingListTest, DeltaEncodingLargeDocIds) {
  PostingList posting(0.5);

  // Use large DocId values near uint32_t max
  std::vector<DocId> large_ids = {4000000000U, 4100000000U, 4200000000U, 4294967290U};
  for (auto id : large_ids) {
    posting.Add(id);
  }

  auto all = posting.GetAll();
  ASSERT_EQ(all.size(), large_ids.size());
  for (size_t i = 0; i < large_ids.size(); ++i) {
    EXPECT_EQ(all[i], large_ids[i]);
  }
}

/**
 * @brief Test delta encoding with consecutive DocIds
 */
TEST_F(PostingListTest, DeltaEncodingConsecutive) {
  PostingList posting(0.5);

  for (DocId id = 1; id <= 20; ++id) {
    posting.Add(id);
  }

  auto all = posting.GetAll();
  ASSERT_EQ(all.size(), 20);
  for (DocId id = 1; id <= 20; ++id) {
    EXPECT_EQ(all[id - 1], id);
  }
}

// =============================================================================
// ConvertToRoaring data preservation test
// =============================================================================

/**
 * @brief Test that ConvertToRoaring preserves all data
 */
TEST_F(PostingListTest, ConvertToRoaringPreservesData) {
  // Use very low threshold so Optimize triggers conversion
  PostingList posting(0.01);  // 1% threshold

  // Add enough documents to trigger roaring conversion
  std::vector<DocId> doc_ids;
  for (DocId id = 1; id <= 100; ++id) {
    doc_ids.push_back(id);
  }
  posting.AddBatch(doc_ids);

  // Force optimization with total_docs close to doc count (high density)
  posting.Optimize(100);  // density = 100/100 = 1.0 > threshold

  // Verify all data preserved after conversion
  EXPECT_EQ(posting.Size(), 100);
  for (DocId id = 1; id <= 100; ++id) {
    EXPECT_TRUE(posting.Contains(id)) << "DocId " << id << " missing after ConvertToRoaring";
  }

  auto all = posting.GetAll();
  ASSERT_EQ(all.size(), 100);
  for (DocId id = 1; id <= 100; ++id) {
    EXPECT_EQ(all[id - 1], id);
  }
}

// =============================================================================
// Deserialize truncated buffer test
// =============================================================================

/**
 * @brief Test that Deserialize fails gracefully on a truncated buffer
 */
TEST_F(PostingListTest, DeserializeTruncatedBuffer) {
  // Create a valid serialized posting list first
  PostingList original;
  original.Add(10);
  original.Add(20);
  original.Add(30);

  std::vector<uint8_t> buffer;
  ASSERT_TRUE(original.Serialize(buffer));
  ASSERT_GT(buffer.size(), 4u);

  // Truncate at various points and verify Deserialize returns false
  for (size_t truncate_at = 0; truncate_at < buffer.size() - 1; ++truncate_at) {
    std::vector<uint8_t> truncated(buffer.begin(), buffer.begin() + static_cast<long>(truncate_at));
    PostingList deserialized;
    size_t offset = 0;
    EXPECT_FALSE(deserialized.Deserialize(truncated, offset))
        << "Deserialize should fail with buffer truncated at " << truncate_at;
  }

  // Full buffer should succeed
  PostingList deserialized;
  size_t offset = 0;
  EXPECT_TRUE(deserialized.Deserialize(buffer, offset));
  EXPECT_EQ(deserialized.Size(), 3u);
}

/**
 * @brief Test that Deserialize with empty buffer returns false
 */
TEST_F(PostingListTest, DeserializeEmptyBuffer) {
  std::vector<uint8_t> empty;
  PostingList posting;
  size_t offset = 0;
  EXPECT_FALSE(posting.Deserialize(empty, offset));
}

// =============================================================================
// Deserialize increments version test
// =============================================================================

/**
 * @brief Test that version is incremented after successful Deserialize
 */
TEST_F(PostingListTest, DeserializeIncrementsVersion) {
  // Create and serialize a posting list
  PostingList original;
  original.Add(100);
  original.Add(200);

  std::vector<uint8_t> buffer;
  ASSERT_TRUE(original.Serialize(buffer));

  // Deserialize into a fresh posting list
  PostingList deserialized;
  EXPECT_EQ(deserialized.Version(), 0u) << "Fresh posting list should have version 0";

  size_t offset = 0;
  ASSERT_TRUE(deserialized.Deserialize(buffer, offset));
  EXPECT_EQ(deserialized.Version(), 1u) << "Version should be 1 after first Deserialize";

  // Deserialize again - version should increment further
  offset = 0;
  ASSERT_TRUE(deserialized.Deserialize(buffer, offset));
  EXPECT_EQ(deserialized.Version(), 2u) << "Version should be 2 after second Deserialize";
}

/**
 * @brief Test that version is NOT incremented on failed Deserialize
 */
TEST_F(PostingListTest, DeserializeFailDoesNotIncrementVersion) {
  PostingList posting;
  posting.Add(42);
  uint64_t version_before = posting.Version();

  std::vector<uint8_t> empty;
  size_t offset = 0;
  EXPECT_FALSE(posting.Deserialize(empty, offset));
  EXPECT_EQ(posting.Version(), version_before) << "Version should not change on failed Deserialize";
}

/**
 * @brief Clone() applies the density hysteresis to the source's representation
 */
TEST_F(PostingListTest, CloneKeepsRoaringInsideTheHysteresisBand) {
  constexpr double kThreshold = 0.18;
  constexpr uint64_t kTotalDocs = 10000;
  std::vector<DocId> ids;
  for (DocId id = 1; id <= 1850; ++id) {
    ids.push_back(id * 5);
  }
  PostingList delta(kThreshold);
  delta.AddBatch(ids);
  ASSERT_EQ(delta.GetStrategy(), PostingStrategy::kFixedWidthDelta);
  const auto roaring = delta.Clone(kTotalDocs);
  ASSERT_EQ(roaring->GetStrategy(), PostingStrategy::kRoaringBitmap);

  // Density 0.175: below the threshold that creates a bitmap, above the one that drops it.
  for (size_t i = 0; i < 100; ++i) {
    roaring->Remove(ids[i]);
  }
  const auto kept = roaring->Clone(kTotalDocs);
  EXPECT_EQ(kept->GetStrategy(), PostingStrategy::kRoaringBitmap);
  EXPECT_EQ(kept->GetAll(), roaring->GetAll());

  // The same density does not turn a delta list into a bitmap.
  PostingList sparse(kThreshold);
  sparse.AddBatch(roaring->GetAll());
  EXPECT_EQ(sparse.Clone(kTotalDocs)->GetStrategy(), PostingStrategy::kFixedWidthDelta);

  // Below half the threshold the clone is a delta list again.
  EXPECT_EQ(roaring->Clone(kTotalDocs * 10)->GetStrategy(), PostingStrategy::kFixedWidthDelta);
}
