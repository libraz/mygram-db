/**
 * @file posting_list_test.cpp
 * @brief Unit tests for PostingList class optimizations
 */

#include "index/posting_list.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <iostream>

#include "posting_list_test_fixture.h"
#include "support/sanitizer_build.h"

using namespace mygramdb::index;

namespace {

/// Whether a bound on elapsed time means anything: a sanitizer slows every memory access down.
constexpr bool kTimeBoundsApply =
    !mygramdb::testing::IsAddressSanitizerBuild() && !mygramdb::testing::IsThreadSanitizerBuild();

}  // namespace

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
  if (kTimeBoundsApply) {
    EXPECT_LT(duration.count(), 50000);  // Less than 50ms
  }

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

// =============================================================================
// Iterator consistency tests (forward and reverse)
// =============================================================================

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

  EXPECT_EQ(found, 400U);  // the list holds every even number up to 8000
  // Should complete in reasonable time (< 100ms)
  if (kTimeBoundsApply) {
    EXPECT_LT(duration_us, 100000);
  }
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
