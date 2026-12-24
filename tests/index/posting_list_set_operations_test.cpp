/**
 * @file posting_list_set_operations_test.cpp
 * @brief Intersection, union and candidate filtering of posting lists
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <vector>

#include "index/posting_list.h"
#include "posting_list_test_fixture.h"

using namespace mygramdb::index;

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
