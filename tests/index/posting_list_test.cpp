/**
 * @file posting_list_test.cpp
 * @brief Unit tests for PostingList class optimizations
 */

#include "index/posting_list.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <iostream>

using namespace mygramdb::index;

class PostingListTest : public ::testing::Test {
 protected:
  void SetUp() override {}
  void TearDown() override {}
};

/**
 * @brief Test Size() returns correct value for fixed-width delta encoded strategy
 */
TEST_F(PostingListTest, SizeDeltaCompressed) {
  // Start with fixed-width delta encoded (small dataset)
  PostingList posting(0.5);

  EXPECT_EQ(posting.Size(), 0);

  posting.Add(10);
  EXPECT_EQ(posting.Size(), 1);

  posting.Add(20);
  EXPECT_EQ(posting.Size(), 2);

  posting.Add(30);
  EXPECT_EQ(posting.Size(), 3);

  posting.Remove(20);
  EXPECT_EQ(posting.Size(), 2);
}

/**
 * @brief Test Size() returns correct value for larger dataset
 */
TEST_F(PostingListTest, SizeLargeDataset) {
  PostingList posting(0.5);

  EXPECT_EQ(posting.Size(), 0);

  // Add many documents
  for (DocId id = 1; id <= 100; id++) {
    posting.Add(id);
  }
  EXPECT_EQ(posting.Size(), 100);

  // Remove some
  for (DocId id = 1; id <= 50; id++) {
    posting.Remove(id);
  }
  EXPECT_EQ(posting.Size(), 50);
}

TEST_F(PostingListTest, AddBatchSortsAndDeduplicatesInput) {
  PostingList posting(0.5);

  posting.AddBatch({30, 10, 20, 10, 30});

  EXPECT_EQ(posting.Size(), 3);
  EXPECT_EQ(posting.GetAll(), (std::vector<DocId>{10, 20, 30}));

  posting.AddBatch({25, 20, 40, 25});
  EXPECT_EQ(posting.Size(), 5);
  EXPECT_EQ(posting.GetAll(), (std::vector<DocId>{10, 20, 25, 30, 40}));
}

TEST_F(PostingListTest, RemovePatchesFixedWidthDeltasWithoutReplacingStorage) {
  PostingList posting;
  std::vector<DocId> ids;
  ids.reserve(1000);
  for (DocId id = 10; id <= 10000; id += 10) {
    ids.push_back(id);
  }
  posting.AddBatch(ids);
  const void* storage_before = posting.DeltaStorageAddressForTesting();

  posting.Remove(10);
  posting.Remove(5000);
  posting.Remove(10000);

  EXPECT_EQ(posting.DeltaStorageAddressForTesting(), storage_before);
  EXPECT_EQ(posting.Size(), 997);
  EXPECT_FALSE(posting.Contains(10));
  EXPECT_FALSE(posting.Contains(5000));
  EXPECT_FALSE(posting.Contains(10000));
  EXPECT_EQ(posting.GetAll().front(), 20);
  EXPECT_EQ(posting.GetAll().back(), 9990);
}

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

/**
 * @brief Test SizeApprox returns the same value as Size after Add operations
 *
 * SizeApprox() reads doc_count_ atomically without acquiring the per-PostingList
 * mutex, so it should always agree with Size() when no concurrent writers exist.
 */
TEST_F(PostingListTest, SizeApproxMatchesSize) {
  PostingList posting(0.5);

  EXPECT_EQ(posting.SizeApprox(), 0);
  EXPECT_EQ(posting.SizeApprox(), posting.Size());

  posting.Add(10);
  EXPECT_EQ(posting.SizeApprox(), 1);
  EXPECT_EQ(posting.SizeApprox(), posting.Size());

  posting.Add(20);
  posting.Add(30);
  EXPECT_EQ(posting.SizeApprox(), 3);
  EXPECT_EQ(posting.SizeApprox(), posting.Size());

  posting.Remove(20);
  EXPECT_EQ(posting.SizeApprox(), 2);
  EXPECT_EQ(posting.SizeApprox(), posting.Size());

  // Test with batch add
  std::vector<DocId> batch = {100, 200, 300, 400, 500};
  posting.AddBatch(batch);
  EXPECT_EQ(posting.SizeApprox(), 7);
  EXPECT_EQ(posting.SizeApprox(), posting.Size());
}

/**
 * @brief Test SizeApprox after strategy conversion (Roaring)
 */
TEST_F(PostingListTest, SizeApproxAfterRoaringConversion) {
  PostingList posting(0.01);

  std::vector<DocId> ids;
  for (DocId id = 1; id <= 50; ++id) {
    ids.push_back(id);
  }
  posting.AddBatch(ids);
  posting.Optimize(50);  // Force Roaring

  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);
  EXPECT_EQ(posting.SizeApprox(), 50);
  EXPECT_EQ(posting.SizeApprox(), posting.Size());

  posting.Remove(25);
  EXPECT_EQ(posting.SizeApprox(), 49);
  EXPECT_EQ(posting.SizeApprox(), posting.Size());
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

TEST_F(PostingListTest, RoaringIntersectFailureFallsBackToExactDeltaResult) {
  PostingList left(0.01);
  PostingList right(0.01);
  left.AddBatch({1, 2, 3, 4, 5, 6});
  right.AddBatch({4, 5, 6, 7, 8});
  left.Optimize(8);
  right.Optimize(8);
  ASSERT_EQ(left.GetStrategy(), PostingStrategy::kRoaringBitmap);
  ASSERT_EQ(right.GetStrategy(), PostingStrategy::kRoaringBitmap);

  PostingList::FailNextRoaringOperationForTest(PostingList::TestRoaringFault::kAnd);
  auto result = left.Intersect(right);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->GetStrategy(), PostingStrategy::kFixedWidthDelta);
  EXPECT_EQ(result->GetAll(), (std::vector<DocId>{4, 5, 6}));
  EXPECT_EQ(result->Size(), 3);
}

TEST_F(PostingListTest, RoaringUnionFailureFallsBackToExactDeltaResult) {
  PostingList left(0.01);
  PostingList right(0.01);
  left.AddBatch({1, 2, 3, 4, 5, 6});
  right.AddBatch({4, 5, 6, 7, 8});
  left.Optimize(8);
  right.Optimize(8);
  ASSERT_EQ(left.GetStrategy(), PostingStrategy::kRoaringBitmap);
  ASSERT_EQ(right.GetStrategy(), PostingStrategy::kRoaringBitmap);

  PostingList::FailNextRoaringOperationForTest(PostingList::TestRoaringFault::kOr);
  auto result = left.Union(right);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->GetStrategy(), PostingStrategy::kFixedWidthDelta);
  EXPECT_EQ(result->GetAll(), (std::vector<DocId>{1, 2, 3, 4, 5, 6, 7, 8}));
  EXPECT_EQ(result->Size(), 8);
}

/**
 * @brief Test Contains() for small fixed-width delta encoded arrays (linear search path)
 */
TEST_F(PostingListTest, ContainsSmallDeltaArray) {
  PostingList posting(0.5);

  // Add elements (≤16 elements to trigger linear search)
  for (DocId id = 10; id <= 100; id += 10) {
    posting.Add(id);
  }

  EXPECT_EQ(posting.Size(), 10);

  // Test existing elements
  EXPECT_TRUE(posting.Contains(10));
  EXPECT_TRUE(posting.Contains(50));
  EXPECT_TRUE(posting.Contains(100));

  // Test non-existing elements
  EXPECT_FALSE(posting.Contains(5));
  EXPECT_FALSE(posting.Contains(15));
  EXPECT_FALSE(posting.Contains(105));
  EXPECT_FALSE(posting.Contains(0));
}

/**
 * @brief Test Contains() for large fixed-width delta encoded arrays (binary search path)
 */
TEST_F(PostingListTest, ContainsLargeDeltaArray) {
  PostingList posting(0.5);

  // Add >16 elements to trigger binary search
  for (DocId id = 1; id <= 50; id++) {
    posting.Add(id);
  }

  EXPECT_EQ(posting.Size(), 50);

  // Test existing elements
  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(25));
  EXPECT_TRUE(posting.Contains(50));
  EXPECT_TRUE(posting.Contains(17));  // Test mid-range

  // Test non-existing elements
  EXPECT_FALSE(posting.Contains(0));
  EXPECT_FALSE(posting.Contains(51));
  EXPECT_FALSE(posting.Contains(100));
}

/**
 * @brief Test Contains() for larger dataset (may use Roaring Bitmap)
 */
TEST_F(PostingListTest, ContainsLargeDataset) {
  PostingList posting(0.5);

  for (DocId id = 1; id <= 100; id += 2) {
    posting.Add(id);  // Add odd numbers
  }

  // Test existing elements (odd numbers)
  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(51));
  EXPECT_TRUE(posting.Contains(99));

  // Test non-existing elements (even numbers)
  EXPECT_FALSE(posting.Contains(2));
  EXPECT_FALSE(posting.Contains(50));
  EXPECT_FALSE(posting.Contains(100));
}

/**
 * @brief Test GetTopN with reverse=true for small dataset
 */
TEST_F(PostingListTest, GetTopNReverseSmall) {
  PostingList posting(0.5);

  // Add documents in non-sequential order
  posting.Add(10);
  posting.Add(30);
  posting.Add(20);
  posting.Add(50);
  posting.Add(40);

  // Get top 3 in reverse order (should be 50, 40, 30)
  auto result = posting.GetTopN(3, true);

  ASSERT_EQ(result.size(), 3);
  EXPECT_EQ(result[0], 50);
  EXPECT_EQ(result[1], 40);
  EXPECT_EQ(result[2], 30);
}

/**
 * @brief Test GetTopN with reverse=true for large dataset
 */
TEST_F(PostingListTest, GetTopNReverseLarge) {
  PostingList posting(0.5);

  // Add many documents
  for (DocId id = 1; id <= 1000; id++) {
    posting.Add(id);
  }

  // Get top 10 in reverse order
  auto result = posting.GetTopN(10, true);

  ASSERT_EQ(result.size(), 10);
  // Should get 1000, 999, 998, ..., 991
  for (size_t i = 0; i < 10; i++) {
    EXPECT_EQ(result[i], 1000 - i);
  }
}

/**
 * @brief Test GetTopN with reverse=true when limit > size
 */
TEST_F(PostingListTest, GetTopNReverseLimitExceedsSize) {
  PostingList posting(0.5);

  posting.Add(10);
  posting.Add(20);
  posting.Add(30);

  // Request more than available
  auto result = posting.GetTopN(10, true);

  ASSERT_EQ(result.size(), 3);
  EXPECT_EQ(result[0], 30);
  EXPECT_EQ(result[1], 20);
  EXPECT_EQ(result[2], 10);
}

/**
 * @brief Test GetTopN with reverse=false (forward order)
 */
TEST_F(PostingListTest, GetTopNForward) {
  PostingList posting(0.5);

  posting.Add(10);
  posting.Add(30);
  posting.Add(20);
  posting.Add(50);
  posting.Add(40);

  // Get top 3 in forward order (should be 10, 20, 30)
  auto result = posting.GetTopN(3, false);

  ASSERT_EQ(result.size(), 3);
  EXPECT_EQ(result[0], 10);
  EXPECT_EQ(result[1], 20);
  EXPECT_EQ(result[2], 30);
}

/**
 * @brief Test Add() maintains sorted order for fixed-width delta encoded
 */
TEST_F(PostingListTest, AddMaintainsSortedOrder) {
  PostingList posting(0.5);

  // Add in random order
  posting.Add(50);
  posting.Add(10);
  posting.Add(30);
  posting.Add(20);
  posting.Add(40);

  // Get all elements
  auto result = posting.GetTopN(10, false);

  ASSERT_EQ(result.size(), 5);
  EXPECT_EQ(result[0], 10);
  EXPECT_EQ(result[1], 20);
  EXPECT_EQ(result[2], 30);
  EXPECT_EQ(result[3], 40);
  EXPECT_EQ(result[4], 50);
}

/**
 * @brief Test Add() with duplicates (should not increase size)
 */
TEST_F(PostingListTest, AddDuplicates) {
  PostingList posting(0.5);

  posting.Add(10);
  posting.Add(20);
  EXPECT_EQ(posting.Size(), 2);

  // Add duplicate
  posting.Add(10);
  EXPECT_EQ(posting.Size(), 2);  // Size should not change

  posting.Add(20);
  EXPECT_EQ(posting.Size(), 2);  // Size should not change

  // Verify elements
  EXPECT_TRUE(posting.Contains(10));
  EXPECT_TRUE(posting.Contains(20));
}

/**
 * @brief Test Remove() from posting list
 */
TEST_F(PostingListTest, Remove) {
  PostingList posting(0.5);

  posting.Add(10);
  posting.Add(20);
  posting.Add(30);
  posting.Add(40);

  EXPECT_EQ(posting.Size(), 4);
  EXPECT_TRUE(posting.Contains(20));

  // Remove middle element
  posting.Remove(20);
  EXPECT_EQ(posting.Size(), 3);
  EXPECT_FALSE(posting.Contains(20));

  // Remove first element
  posting.Remove(10);
  EXPECT_EQ(posting.Size(), 2);
  EXPECT_FALSE(posting.Contains(10));

  // Remove last element
  posting.Remove(40);
  EXPECT_EQ(posting.Size(), 1);
  EXPECT_FALSE(posting.Contains(40));

  // Only 30 should remain
  EXPECT_TRUE(posting.Contains(30));
}

/**
 * @brief Test AddBatch()
 */
TEST_F(PostingListTest, AddBatch) {
  PostingList posting(0.5);

  std::vector<DocId> batch = {10, 20, 30, 40, 50};
  posting.AddBatch(batch);

  EXPECT_EQ(posting.Size(), 5);

  for (auto id : batch) {
    EXPECT_TRUE(posting.Contains(id));
  }
}

TEST_F(PostingListTest, AddBatchDeduplicatesInputDelta) {
  PostingList posting(0.5);

  posting.Add(1);
  posting.AddBatch({1, 2, 2, 3, 3, 3, 5});

  EXPECT_EQ(posting.Size(), 4u);
  EXPECT_EQ(posting.GetAll(), (std::vector<DocId>{1, 2, 3, 5}));
}

TEST_F(PostingListTest, AddBatchDeduplicatesInputRoaring) {
  PostingList posting(0.01);
  posting.AddBatch({1, 2, 2, 3, 3, 3, 5});
  posting.Optimize(10);

  EXPECT_EQ(posting.Size(), 4u);
  EXPECT_EQ(posting.GetAll(), (std::vector<DocId>{1, 2, 3, 5}));
}

/**
 * @brief Test that Contains() works correctly after multiple Add/Remove operations
 */
TEST_F(PostingListTest, ContainsAfterMixedOperations) {
  PostingList posting(0.5);

  // Add initial elements
  for (DocId id = 1; id <= 20; id++) {
    posting.Add(id);
  }

  // Remove some elements
  posting.Remove(5);
  posting.Remove(10);
  posting.Remove(15);

  // Verify Contains() returns correct results
  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(4));
  EXPECT_FALSE(posting.Contains(5));
  EXPECT_TRUE(posting.Contains(6));
  EXPECT_FALSE(posting.Contains(10));
  EXPECT_TRUE(posting.Contains(11));
  EXPECT_FALSE(posting.Contains(15));
  EXPECT_TRUE(posting.Contains(16));
  EXPECT_TRUE(posting.Contains(20));

  EXPECT_EQ(posting.Size(), 17);
}

/**
 * @brief Test Contains() with small fixed-width delta encoded list (streaming decode)
 *
 * This test verifies that Contains() uses streaming decode with early exit
 * for small lists.
 */
TEST_F(PostingListTest, ContainsSmallListOptimization) {
  PostingList posting;

  // Add 50 elements (below threshold of 64)
  std::vector<DocId> doc_ids;
  for (DocId id = 1; id <= 50; ++id) {
    posting.Add(id);
    doc_ids.push_back(id);
  }

  EXPECT_EQ(posting.Size(), 50);

  // Verify all elements are found
  for (DocId id : doc_ids) {
    EXPECT_TRUE(posting.Contains(id)) << "DocID " << id << " should be found";
  }

  // Verify non-existent elements return false
  EXPECT_FALSE(posting.Contains(0));
  EXPECT_FALSE(posting.Contains(51));
  EXPECT_FALSE(posting.Contains(100));
}

/**
 * @brief Test Contains() with large fixed-width delta encoded list (streaming decode)
 *
 * This test verifies that Contains() uses streaming decode with early exit
 * for large lists, avoiding O(n) memory allocation from full decode.
 */
TEST_F(PostingListTest, ContainsLargeListOptimization) {
  PostingList posting;

  // Add 1000 elements (well above threshold of 64)
  std::vector<DocId> doc_ids;
  for (DocId id = 1; id <= 1000; ++id) {
    posting.Add(id);
    doc_ids.push_back(id);
  }

  EXPECT_EQ(posting.Size(), 1000);

  // Verify all elements are found (using optimized binary search)
  for (DocId id : doc_ids) {
    EXPECT_TRUE(posting.Contains(id)) << "DocID " << id << " should be found";
  }

  // Verify non-existent elements return false
  EXPECT_FALSE(posting.Contains(0));
  EXPECT_FALSE(posting.Contains(1001));
  EXPECT_FALSE(posting.Contains(5000));

  // Test sparse lookups
  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(500));
  EXPECT_TRUE(posting.Contains(1000));
  EXPECT_FALSE(posting.Contains(999999));
}

/**
 * @brief Benchmark test for Contains() performance improvement
 *
 * This test measures performance of the streaming decode with early exit
 * approach, which avoids O(n) memory allocation per call.
 */
TEST_F(PostingListTest, ContainsPerformanceBenchmark) {
  PostingList posting;

  // Create a large posting list (1000 elements)
  const size_t list_size = 1000;
  for (DocId id = 1; id <= list_size; ++id) {
    posting.Add(id * 10);  // Sparse IDs: 10, 20, 30, ..., 10000
  }

  EXPECT_EQ(posting.Size(), list_size);

  // Benchmark: 1000 lookups
  const int num_lookups = 1000;
  auto start = std::chrono::high_resolution_clock::now();

  for (int i = 0; i < num_lookups; ++i) {
    DocId search_id = (i % list_size + 1) * 10;
    bool found = posting.Contains(search_id);
    EXPECT_TRUE(found);
  }

  auto end = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);

  // With optimization, should complete in reasonable time
  // Old implementation: ~50-100ms for 1000 lookups on 1000-element list
  // New implementation: ~5-10ms for 1000 lookups
  EXPECT_LT(duration.count(), 50000);  // Less than 50ms

  std::cout << "Contains() performance: " << num_lookups << " lookups in " << duration.count() << " microseconds ("
            << (duration.count() / static_cast<double>(num_lookups)) << " μs/lookup)" << std::endl;
}

/**
 * @brief Test Contains() correctness at various list sizes
 *
 * This test verifies correct behavior at various sizes to ensure
 * the unified streaming decode path works for all list sizes.
 */
TEST_F(PostingListTest, ContainsThresholdBoundary) {
  PostingList posting;

  // Test at threshold - 1 (63 elements - linear scan)
  for (DocId id = 1; id <= 63; ++id) {
    posting.Add(id);
  }

  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(32));
  EXPECT_TRUE(posting.Contains(63));
  EXPECT_FALSE(posting.Contains(64));

  // Add one more to cross threshold (64 elements - decode + binary search)
  posting.Add(64);

  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(32));
  EXPECT_TRUE(posting.Contains(63));
  EXPECT_TRUE(posting.Contains(64));
  EXPECT_FALSE(posting.Contains(65));

  // Add many more (1000 elements - decode + binary search)
  for (DocId id = 65; id <= 1000; ++id) {
    posting.Add(id);
  }

  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(500));
  EXPECT_TRUE(posting.Contains(1000));
  EXPECT_FALSE(posting.Contains(1001));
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
// Iterator consistency tests (forward and reverse)
// =============================================================================

/**
 * @brief Helper to create a PostingList in Roaring bitmap strategy
 *
 * Forces conversion to Roaring by using a very low threshold and calling
 * Optimize() with a small total_docs value to achieve high density.
 */
static PostingList CreateRoaringPostingList(const std::vector<DocId>& doc_ids) {
  PostingList posting(0.01);  // Very low threshold to force Roaring
  posting.AddBatch(doc_ids);
  posting.Optimize(static_cast<uint64_t>(doc_ids.size()));  // density = 1.0 >> 0.01
  return posting;
}

/**
 * @brief Test forward iteration produces correct sorted results (Roaring)
 */
TEST_F(PostingListTest, ForwardIterationRoaringCorrectness) {
  std::vector<DocId> doc_ids = {50, 10, 30, 20, 40};
  std::sort(doc_ids.begin(), doc_ids.end());
  auto posting = CreateRoaringPostingList(doc_ids);

  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  auto result = posting.GetTopN(doc_ids.size(), false);
  ASSERT_EQ(result.size(), doc_ids.size());
  for (size_t i = 0; i < doc_ids.size(); ++i) {
    EXPECT_EQ(result[i], doc_ids[i]) << "Forward iteration mismatch at index " << i;
  }
}

/**
 * @brief Test reverse iteration produces correct reverse-sorted results (Roaring)
 */
TEST_F(PostingListTest, ReverseIterationRoaringCorrectness) {
  std::vector<DocId> doc_ids = {50, 10, 30, 20, 40};
  std::sort(doc_ids.begin(), doc_ids.end());
  auto posting = CreateRoaringPostingList(doc_ids);

  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  auto result = posting.GetTopN(doc_ids.size(), true);
  ASSERT_EQ(result.size(), doc_ids.size());
  for (size_t i = 0; i < doc_ids.size(); ++i) {
    EXPECT_EQ(result[i], doc_ids[doc_ids.size() - 1 - i]) << "Reverse iteration mismatch at index " << i;
  }
}

/**
 * @brief Test forward and reverse iterations produce consistent data (Roaring)
 *
 * Verifies that sorting the reverse result gives the same sequence as the
 * forward result, ensuring both iterators traverse the same set of elements.
 */
TEST_F(PostingListTest, ForwardReverseConsistencyRoaring) {
  std::vector<DocId> doc_ids;
  for (DocId id = 1; id <= 200; ++id) {
    doc_ids.push_back(id * 3);  // 3, 6, 9, ..., 600
  }
  auto posting = CreateRoaringPostingList(doc_ids);

  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  auto forward_result = posting.GetTopN(0, false);  // all, ascending
  auto reverse_result = posting.GetTopN(0, true);   // all, descending

  ASSERT_EQ(forward_result.size(), reverse_result.size());
  ASSERT_EQ(forward_result.size(), doc_ids.size());

  // Reverse the reverse_result and compare with forward_result
  std::vector<DocId> reversed_back(reverse_result.rbegin(), reverse_result.rend());
  EXPECT_EQ(forward_result, reversed_back);

  // Verify forward is sorted ascending
  EXPECT_TRUE(std::is_sorted(forward_result.begin(), forward_result.end()));

  // Verify reverse is sorted descending
  EXPECT_TRUE(std::is_sorted(reverse_result.begin(), reverse_result.end(), std::greater<DocId>()));
}

/**
 * @brief Test iteration on an empty Roaring bitmap
 */
TEST_F(PostingListTest, IterationEmptyRoaringBitmap) {
  // Create empty posting list and force Roaring strategy
  PostingList posting(0.01);
  // Add and remove to trigger Roaring conversion, then empty it
  std::vector<DocId> temp = {1, 2, 3};
  posting.AddBatch(temp);
  posting.Optimize(3);
  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  posting.Remove(1);
  posting.Remove(2);
  posting.Remove(3);
  ASSERT_EQ(posting.Size(), 0);

  auto forward_result = posting.GetTopN(10, false);
  auto reverse_result = posting.GetTopN(10, true);

  EXPECT_TRUE(forward_result.empty());
  EXPECT_TRUE(reverse_result.empty());
}

/**
 * @brief Test iteration on a single-element Roaring bitmap
 */
TEST_F(PostingListTest, IterationSingleElementRoaring) {
  std::vector<DocId> doc_ids = {42};
  auto posting = CreateRoaringPostingList(doc_ids);

  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  auto forward_result = posting.GetTopN(10, false);
  auto reverse_result = posting.GetTopN(10, true);

  ASSERT_EQ(forward_result.size(), 1);
  ASSERT_EQ(reverse_result.size(), 1);
  EXPECT_EQ(forward_result[0], 42);
  EXPECT_EQ(reverse_result[0], 42);
}

/**
 * @brief Test iteration on a large Roaring bitmap with partial retrieval
 *
 * Verifies that GetTopN with a limit smaller than the total count works
 * correctly for both forward and reverse iterators.
 */
TEST_F(PostingListTest, IterationLargeRoaringPartialRetrieval) {
  std::vector<DocId> doc_ids;
  for (DocId id = 1; id <= 10000; ++id) {
    doc_ids.push_back(id);
  }
  auto posting = CreateRoaringPostingList(doc_ids);

  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  // Forward: first 5 elements
  auto forward_result = posting.GetTopN(5, false);
  ASSERT_EQ(forward_result.size(), 5);
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(forward_result[i], i + 1);
  }

  // Reverse: last 5 elements (highest DocIds)
  auto reverse_result = posting.GetTopN(5, true);
  ASSERT_EQ(reverse_result.size(), 5);
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(reverse_result[i], 10000 - i);
  }
}

// =============================================================================
// Contains() optimization tests for large fixed-width delta encoded lists
// =============================================================================

/**
 * @brief Test Contains() correctness on large sparse fixed-width delta encoded list
 *
 * Verifies that the streaming decode with early exit correctly handles
 * a large list with sparse (non-contiguous) doc IDs.
 */
TEST_F(PostingListTest, ContainsLargeSparseList) {
  PostingList posting;

  // Add 10000 sparse elements (every 3rd ID)
  std::vector<DocId> ids;
  for (DocId i = 1; i <= 10000; i += 3) {
    ids.push_back(i);
  }
  posting.AddBatch(ids);

  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kFixedWidthDelta);

  // Test Contains for existing elements
  EXPECT_TRUE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(4));
  EXPECT_TRUE(posting.Contains(10000));

  // Test Contains for non-existing elements (gaps between sparse IDs)
  EXPECT_FALSE(posting.Contains(0));
  EXPECT_FALSE(posting.Contains(2));
  EXPECT_FALSE(posting.Contains(3));
  EXPECT_FALSE(posting.Contains(10001));
}

/**
 * @brief Benchmark Contains() on the largest bounded fixed-width delta list
 *
 * Measures that 1000 Contains() calls on a 4K-element delta list complete
 * within a reasonable time, validating the streaming decode optimization
 * avoids unnecessary memory allocation.
 */
TEST_F(PostingListTest, ContainsLargeListPerformanceNoAllocation) {
  PostingList posting;

  // Stay immediately below the absolute auto-Roaring threshold.
  std::vector<DocId> ids;
  ids.reserve(4000);
  for (DocId i = 1; i <= 4000; ++i) {
    ids.push_back(i * 2);
  }
  posting.AddBatch(ids);

  // Ensure still fixed-width delta encoded (not Roaring)
  EXPECT_EQ(posting.GetStrategy(), PostingStrategy::kFixedWidthDelta);

  // Run 1000 Contains() calls and measure time
  auto start = std::chrono::steady_clock::now();
  size_t found = 0;
  for (int i = 0; i < 1000; ++i) {
    if (posting.Contains(static_cast<DocId>(i * 20 + 2))) {
      found++;
    }
  }
  auto end = std::chrono::steady_clock::now();
  auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();

  std::cout << "1000 Contains() on 4K fixed-width delta list: " << duration_us << "us, found=" << found << std::endl;

  // Should complete in reasonable time (< 100ms)
  EXPECT_LT(duration_us, 100000);
}

// =============================================================================
// MemoryUsageApprox nullptr guard tests
// =============================================================================

/**
 * @brief Test MemoryUsageApprox returns 0 when bitmap is null (default state)
 *
 * A freshly constructed PostingList has roaring_bitmap_ == nullptr and uses
 * fixed-width delta encoded strategy. MemoryUsage should return the delta vector size.
 */
TEST_F(PostingListTest, MemoryUsageApproxDeltaReturnsValue) {
  PostingList posting(0.5);
  // Empty delta list: cached memory usage is 0 (no mutations yet)
  EXPECT_EQ(posting.MemoryUsage(), 0);

  posting.Add(10);
  posting.Add(20);
  posting.Add(30);
  // Delta compressed: capacity * sizeof(uint32_t) + sizeof(vector)
  // Capacity >= 3 (implementation-dependent growth factor)
  size_t mem = posting.MemoryUsage();
  EXPECT_GE(mem, 3 * sizeof(uint32_t) + sizeof(std::vector<uint32_t>));
  // Upper bound: capacity shouldn't exceed 2x size for small vectors
  EXPECT_LE(mem, 8 * sizeof(uint32_t) + sizeof(std::vector<uint32_t>));
}

/**
 * @brief Test MemoryUsageApprox handles nullptr roaring_bitmap_ safely
 *
 * When a PostingList has been moved from, roaring_bitmap_ is nullptr.
 * MemoryUsageApprox must not crash in this state.
 */
TEST_F(PostingListTest, MemoryUsageApproxNullBitmapReturnsZero) {
  // Create a Roaring posting list
  PostingList posting(0.01);
  std::vector<DocId> ids;
  for (DocId id = 1; id <= 50; ++id) {
    ids.push_back(id);
  }
  posting.AddBatch(ids);
  posting.Optimize(50);  // Force Roaring
  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);

  // Move it away, leaving the source with nullptr bitmap
  PostingList moved_to = std::move(posting);

  // The moved-from object should report 0 memory usage without crashing
  EXPECT_EQ(posting.MemoryUsage(), 0);  // NOLINT(bugprone-use-after-move)
}

// =============================================================================
// Self-intersection and self-union tests
// =============================================================================

/**
 * @brief Test self-intersection returns a copy of the list
 */
TEST_F(PostingListTest, SelfIntersectReturnsCopy) {
  PostingList posting(0.5);
  posting.Add(10);
  posting.Add(20);
  posting.Add(30);

  // A & A == A
  auto result = posting.Intersect(posting);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->Size(), 3);

  auto all = result->GetAll();
  ASSERT_EQ(all.size(), 3);
  EXPECT_EQ(all[0], 10);
  EXPECT_EQ(all[1], 20);
  EXPECT_EQ(all[2], 30);
}

/**
 * @brief Test self-union returns a copy of the list
 */
TEST_F(PostingListTest, SelfUnionReturnsCopy) {
  PostingList posting(0.5);
  posting.Add(10);
  posting.Add(20);
  posting.Add(30);

  // A | A == A
  auto result = posting.Union(posting);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->Size(), 3);

  auto all = result->GetAll();
  ASSERT_EQ(all.size(), 3);
  EXPECT_EQ(all[0], 10);
  EXPECT_EQ(all[1], 20);
  EXPECT_EQ(all[2], 30);
}

/**
 * @brief Test self-intersection on empty list
 */
TEST_F(PostingListTest, SelfIntersectEmpty) {
  PostingList posting(0.5);

  auto result = posting.Intersect(posting);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->Size(), 0);
}

/**
 * @brief Test self-union on empty list
 */
TEST_F(PostingListTest, SelfUnionEmpty) {
  PostingList posting(0.5);

  auto result = posting.Union(posting);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->Size(), 0);
}

/**
 * @brief Test self-intersection on Roaring bitmap strategy
 *
 * Uses a large dataset to trigger Roaring conversion, then verifies that
 * self-intersection returns a correct copy without crashing.
 */
TEST_F(PostingListTest, SelfIntersectRoaring) {
  // Use a very low threshold so even a small batch triggers Roaring
  PostingList posting(0.01);
  std::vector<DocId> docs;
  for (DocId id = 1; id <= 200; ++id) {
    docs.push_back(id);
  }
  posting.AddBatch(docs);
  // Force conversion to Roaring
  posting.Optimize(200);

  auto result = posting.Intersect(posting);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->Size(), 200);

  auto all = result->GetAll();
  ASSERT_EQ(all.size(), 200);
  for (DocId id = 1; id <= 200; ++id) {
    EXPECT_EQ(all[id - 1], id);
  }
}

/**
 * @brief Test self-union on Roaring bitmap strategy
 */
TEST_F(PostingListTest, SelfUnionRoaring) {
  PostingList posting(0.01);
  std::vector<DocId> docs;
  for (DocId id = 1; id <= 200; ++id) {
    docs.push_back(id);
  }
  posting.AddBatch(docs);
  posting.Optimize(200);

  auto result = posting.Union(posting);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->Size(), 200);

  auto all = result->GetAll();
  ASSERT_EQ(all.size(), 200);
  for (DocId id = 1; id <= 200; ++id) {
    EXPECT_EQ(all[id - 1], id);
  }
}

// =============================================================================
// Intersect/Union doc_count_ and last_doc_id_ tests
// =============================================================================

/**
 * @brief Test that Intersect sets Size() correctly on the result
 */
TEST_F(PostingListTest, IntersectSetsSizeCorrectly) {
  PostingList pl1(0.5);
  PostingList pl2(0.5);

  // pl1: {1, 2, 3, 4, 5}
  for (DocId id = 1; id <= 5; ++id) {
    pl1.Add(id);
  }

  // pl2: {3, 4, 5, 6, 7}
  for (DocId id = 3; id <= 7; ++id) {
    pl2.Add(id);
  }

  auto result = pl1.Intersect(pl2);
  // Intersection should be {3, 4, 5}
  EXPECT_EQ(result->Size(), 3);
  EXPECT_GT(result->Size(), 0);
}

/**
 * @brief Test that Union sets Size() correctly on the result
 */
TEST_F(PostingListTest, UnionSetsSizeCorrectly) {
  PostingList pl1(0.5);
  PostingList pl2(0.5);

  // pl1: {1, 2, 3}
  for (DocId id = 1; id <= 3; ++id) {
    pl1.Add(id);
  }

  // pl2: {3, 4, 5}
  for (DocId id = 3; id <= 5; ++id) {
    pl2.Add(id);
  }

  auto result = pl1.Union(pl2);
  // Union should be {1, 2, 3, 4, 5}
  EXPECT_EQ(result->Size(), 5);
  EXPECT_GT(result->Size(), 0);
}

TEST_F(PostingListTest, SetOperationsInitializeCachedMemoryAndVersion) {
  PostingList left(0.5);
  PostingList right(0.5);
  left.AddBatch({1, 2, 3});
  right.AddBatch({3, 4, 5});

  auto intersection = left.Intersect(right);
  ASSERT_NE(intersection, nullptr);
  EXPECT_EQ(intersection->Version(), 1u);
  EXPECT_GT(intersection->MemoryUsageApprox(), 0u);
  EXPECT_EQ(intersection->MemoryUsage(), intersection->MemoryUsageApprox());

  auto united = left.Union(right);
  ASSERT_NE(united, nullptr);
  EXPECT_EQ(united->Version(), 1u);
  EXPECT_GT(united->MemoryUsageApprox(), 0u);
  EXPECT_EQ(united->MemoryUsage(), united->MemoryUsageApprox());
}

TEST_F(PostingListTest, MovedFromRoaringListIsEmptyDeltaAndReusable) {
  PostingList original(0.01);
  original.AddBatch({1, 2, 3, 4, 5, 6});
  original.Optimize(6);
  ASSERT_EQ(original.GetStrategy(), PostingStrategy::kRoaringBitmap);

  PostingList moved(std::move(original));
  EXPECT_EQ(moved.GetAll(), (std::vector<DocId>{1, 2, 3, 4, 5, 6}));
  EXPECT_EQ(original.GetStrategy(), PostingStrategy::kFixedWidthDelta);
  EXPECT_EQ(original.Size(), 0u);
  EXPECT_TRUE(original.GetAll().empty());

  original.Add(99);
  EXPECT_EQ(original.GetAll(), (std::vector<DocId>{99}));
}

/**
 * @brief Test that Intersect sets last doc ID correctly
 */
TEST_F(PostingListTest, IntersectSetsLastDocId) {
  PostingList pl1(0.5);
  PostingList pl2(0.5);

  // pl1: {10, 20, 30, 40, 50}
  for (DocId id = 10; id <= 50; id += 10) {
    pl1.Add(id);
  }

  // pl2: {20, 30, 40, 60, 70}
  pl2.Add(20);
  pl2.Add(30);
  pl2.Add(40);
  pl2.Add(60);
  pl2.Add(70);

  auto result = pl1.Intersect(pl2);
  // Intersection should be {20, 30, 40}
  EXPECT_EQ(result->Size(), 3);

  // Verify the actual doc IDs to confirm last doc ID
  auto all = result->GetAll();
  ASSERT_EQ(all.size(), 3);
  EXPECT_EQ(all[0], 20);
  EXPECT_EQ(all[1], 30);
  EXPECT_EQ(all[2], 40);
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

// =============================================================================
// Roaring bitmap Intersect/Union NULL safety tests
// =============================================================================

/**
 * @brief Test Intersect of two Roaring-strategy PostingLists returns valid result
 *
 * NULL safety in roaring_bitmap_and: when both PostingLists
 * use Roaring strategy, Intersect must produce a valid (non-null) result with
 * the correct cardinality.
 */
TEST_F(PostingListTest, IntersectRoaringBitmapReturnsValidResult) {
  PostingList pl1(0.01);
  PostingList pl2(0.01);

  // Add enough docs to trigger Roaring conversion
  for (DocId i = 1; i <= 10000; ++i) {
    pl1.Add(i);
  }
  for (DocId i = 5000; i <= 15000; ++i) {
    pl2.Add(i);
  }
  pl1.Optimize(10000);
  pl2.Optimize(10000);

  ASSERT_EQ(pl1.GetStrategy(), PostingStrategy::kRoaringBitmap);
  ASSERT_EQ(pl2.GetStrategy(), PostingStrategy::kRoaringBitmap);

  auto result = pl1.Intersect(pl2);
  ASSERT_NE(result, nullptr);
  // Intersection: {5000..10000} = 5001 elements
  EXPECT_EQ(result->SizeApprox(), 5001);
}

/**
 * @brief Test Union of two Roaring-strategy PostingLists returns valid result
 *
 * NULL safety in roaring_bitmap_or: when both PostingLists
 * use Roaring strategy, Union must produce a valid (non-null) result with the
 * correct cardinality.
 */
TEST_F(PostingListTest, UnionRoaringBitmapReturnsValidResult) {
  PostingList pl1(0.01);
  PostingList pl2(0.01);

  for (DocId i = 1; i <= 10000; ++i) {
    pl1.Add(i);
  }
  for (DocId i = 5000; i <= 15000; ++i) {
    pl2.Add(i);
  }
  pl1.Optimize(10000);
  pl2.Optimize(10000);

  ASSERT_EQ(pl1.GetStrategy(), PostingStrategy::kRoaringBitmap);
  ASSERT_EQ(pl2.GetStrategy(), PostingStrategy::kRoaringBitmap);

  auto result = pl1.Union(pl2);
  ASSERT_NE(result, nullptr);
  // Union: {1..15000} = 15000 elements
  EXPECT_EQ(result->SizeApprox(), 15000);
}

/**
 * @brief Test Intersect of one delta + one Roaring PostingList
 *
 * Tests cross-strategy intersection where one list uses fixed-width delta encoded
 * storage and the other uses Roaring bitmap.
 */
TEST_F(PostingListTest, IntersectDeltaAndRoaringReturnsValidResult) {
  PostingList pl_delta(0.5);     // High threshold to stay delta
  PostingList pl_roaring(0.01);  // Low threshold to trigger Roaring

  // pl_delta: small list, stays fixed-width delta encoded
  for (DocId i = 1; i <= 100; ++i) {
    pl_delta.Add(i);
  }

  // pl_roaring: large list, converted to Roaring
  for (DocId i = 50; i <= 10000; ++i) {
    pl_roaring.Add(i);
  }
  pl_roaring.Optimize(10000);

  EXPECT_EQ(pl_delta.GetStrategy(), PostingStrategy::kFixedWidthDelta);
  EXPECT_EQ(pl_roaring.GetStrategy(), PostingStrategy::kRoaringBitmap);

  auto result = pl_delta.Intersect(pl_roaring);
  ASSERT_NE(result, nullptr);
  // Intersection: {50..100} = 51 elements
  EXPECT_EQ(result->SizeApprox(), 51);

  // Verify the actual doc IDs
  auto all = result->GetAll();
  ASSERT_EQ(all.size(), 51);
  EXPECT_EQ(all.front(), 50);
  EXPECT_EQ(all.back(), 100);
}

// =============================================================================
// MemoryUsageApprox cached value tests
// =============================================================================

/**
 * @brief Test MemoryUsageApprox returns reasonable values for delta strategy
 *
 * After adding documents, MemoryUsageApprox should return a positive value
 * reflecting the fixed-width delta encoded storage overhead.
 */
TEST_F(PostingListTest, MemoryUsageApproxCachedDelta) {
  PostingList pl;
  EXPECT_EQ(pl.MemoryUsageApprox(), 0);

  pl.Add(1);
  pl.Add(2);
  pl.Add(3);
  EXPECT_GT(pl.MemoryUsageApprox(), 0);
  // Should include at least the storage for 3 uint32_t values
  EXPECT_GE(pl.MemoryUsageApprox(), 3 * sizeof(uint32_t));
}

/**
 * @brief Test MemoryUsageApprox returns reasonable values for Roaring strategy
 *
 * After conversion to Roaring bitmap, MemoryUsageApprox should return a
 * positive value and match MemoryUsage (which acquires the lock).
 */
TEST_F(PostingListTest, MemoryUsageApproxCachedRoaring) {
  PostingList pl(0.01);
  for (DocId i = 1; i <= 10000; ++i) {
    pl.Add(i);
  }
  pl.Optimize(10000);

  ASSERT_EQ(pl.GetStrategy(), PostingStrategy::kRoaringBitmap);

  size_t mem = pl.MemoryUsageApprox();
  EXPECT_GT(mem, 0);
  // MemoryUsage (with lock) should return the same value
  EXPECT_EQ(pl.MemoryUsage(), mem);
}

/**
 * @brief Point mutations on a Roaring list keep an exact count and never
 *        under-report memory
 *
 * Cardinality and serialized size are both O(container count) to derive, so
 * single-document mutations track the count themselves and refresh the size
 * estimate on a bounded schedule. The count must stay exact through duplicate
 * adds and absent removes, and the throttled size estimate must remain an
 * upper bound.
 */
TEST_F(PostingListTest, RoaringPointMutationsKeepCountExactAndMemoryRefreshed) {
  PostingList posting(0.01);
  for (DocId id = 1; id <= 5000; ++id) {
    posting.Add(id);
  }
  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kRoaringBitmap);
  ASSERT_EQ(posting.Size(), 5000);

  // Mutations that change nothing must not move the count.
  posting.Add(1);
  posting.Add(5000);
  posting.Remove(900000);
  EXPECT_EQ(posting.Size(), 5000);
  EXPECT_EQ(posting.SizeApprox(), 5000);

  // Enough interleaved point mutations to cross the refresh window repeatedly.
  for (DocId id = 1; id <= 200; ++id) {
    posting.Remove(id);
  }
  for (DocId id = 100001; id <= 100200; ++id) {
    posting.Add(id);
  }
  EXPECT_EQ(posting.Size(), 5000);
  EXPECT_EQ(posting.SizeApprox(), 5000);
  ASSERT_EQ(posting.GetAll().size(), 5000U);
  EXPECT_FALSE(posting.Contains(1));
  EXPECT_TRUE(posting.Contains(201));
  EXPECT_TRUE(posting.Contains(100200));

  // A list holding the identical documents but built in one bulk operation
  // reports the exact size; past a refresh the point-mutated list does not report less.
  PostingList rebuilt(0.01);
  rebuilt.AddBatch(posting.GetAll());
  ASSERT_EQ(rebuilt.GetStrategy(), PostingStrategy::kRoaringBitmap);
  EXPECT_GE(posting.MemoryUsageApprox(), rebuilt.MemoryUsageApprox());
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

/**
 * @brief Removals release the fixed-width delta allocation they vacate
 *
 * std::vector::erase keeps the peak capacity, which both wastes memory on
 * churning tables and makes STATUS report the peak as still in use.
 */
TEST_F(PostingListTest, RemovedFixedWidthDeltaCapacityIsReclaimed) {
  PostingList posting;
  std::vector<DocId> ids;
  ids.reserve(2000);
  for (DocId id = 1; id <= 2000; ++id) {
    ids.push_back(id * 3);
  }
  posting.AddBatch(ids);
  ASSERT_EQ(posting.GetStrategy(), PostingStrategy::kFixedWidthDelta);
  const size_t peak_memory = posting.MemoryUsage();
  ASSERT_GT(peak_memory, 2000 * sizeof(uint32_t));

  constexpr size_t kRetained = 50;
  for (size_t i = 0; i + kRetained < ids.size(); ++i) {
    posting.Remove(ids[i]);
  }

  ASSERT_EQ(posting.Size(), kRetained);
  EXPECT_LT(posting.MemoryUsage(), peak_memory / 4);
  EXPECT_EQ(posting.MemoryUsageApprox(), posting.MemoryUsage());

  const auto remaining = posting.GetAll();
  ASSERT_EQ(remaining.size(), kRetained);
  EXPECT_EQ(remaining.front(), ids[ids.size() - kRetained]);
  EXPECT_EQ(remaining.back(), ids.back());
}

/**
 * @brief RetainPresent reproduces Contains() for every candidate
 *
 * The single-pass merge replaces per-candidate probing, so it must agree with
 * Contains() on both storage strategies, including candidates below the first
 * posting, past the last posting, and repeated in the input.
 */
TEST_F(PostingListTest, RetainPresentAgreesWithContainsOnBothStrategies) {
  for (const bool use_roaring : {false, true}) {
    PostingList posting(0.01);
    std::vector<DocId> stored;
    const DocId count = use_roaring ? 6000 : 300;
    for (DocId i = 1; i <= count; ++i) {
      stored.push_back(i * 5);
    }
    posting.AddBatch(stored);
    ASSERT_EQ(posting.GetStrategy(), use_roaring ? PostingStrategy::kRoaringBitmap : PostingStrategy::kFixedWidthDelta)
        << "use_roaring=" << use_roaring;

    std::vector<DocId> candidates;
    for (DocId id = 1; id <= count * 5 + 10; ++id) {
      candidates.push_back(id);
    }

    std::vector<DocId> expected;
    for (const DocId candidate : candidates) {
      if (posting.Contains(candidate)) {
        expected.push_back(candidate);
      }
    }
    EXPECT_EQ(posting.RetainPresent(candidates), expected) << "use_roaring=" << use_roaring;

    // Repeated candidates are reported once per occurrence, and candidates
    // outside the stored range are dropped.
    const std::vector<DocId> edges{1, 5, 5, count * 5, count * 5 + 1};
    EXPECT_EQ(posting.RetainPresent(edges), (std::vector<DocId>{5, 5, count * 5})) << "use_roaring=" << use_roaring;
    EXPECT_TRUE(posting.RetainPresent({}).empty()) << "use_roaring=" << use_roaring;
  }
}

/**
 * @brief An empty posting list retains nothing
 */
TEST_F(PostingListTest, RetainPresentOnEmptyListReturnsNoCandidates) {
  PostingList posting;
  EXPECT_TRUE(posting.RetainPresent({1, 2, 3}).empty());
}
