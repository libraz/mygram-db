/**
 * @file result_sorter_pk_page_test.cpp
 * @brief Primary-key order page extraction must match the generic sorter exactly
 */

#include <gtest/gtest.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <cstdint>
#include <iomanip>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "query/result_sorter.h"
#include "storage/document_store.h"
#include "utils/roaring_bitmap_ptr.h"

using mygramdb::query::OrderByClause;
using mygramdb::query::Query;
using mygramdb::query::ResultSorter;
using mygramdb::query::SortOrder;
using mygramdb::storage::DocId;
using mygramdb::storage::DocumentStore;
using mygramdb::utils::MakeRoaringFromVector;
using mygramdb::utils::RoaringBitmapPtr;

namespace {

constexpr uint32_t kMaxLimit = 1000;

/// Builds a store whose keys leave roughly @p exception_rate of documents out
/// of primary-key order, then deletes about a tenth of them.
struct Corpus {
  DocumentStore store;
  std::vector<DocId> matches;  ///< Ascending subset of the live documents
  RoaringBitmapPtr exceptions;

  /// Text sorts after every integer, so with @p text_keys the integers that follow one are exceptions as well.
  Corpus(uint32_t seed, size_t documents, double exception_rate, double match_rate, bool text_keys = true) {
    std::mt19937 rng(seed);
    std::uniform_real_distribution<double> unit(0.0, 1.0);
    uint64_t next_ordered = 10;
    std::vector<std::string> ordered_keys;
    for (size_t i = 0; i < documents; ++i) {
      std::string key;
      if (unit(rng) < exception_rate) {
        key = MakeExceptionKey(rng, ordered_keys, i, text_keys);
      } else {
        next_ordered += 1 + rng() % 3;
        key = std::to_string(next_ordered);
        ordered_keys.push_back(key);
      }
      auto added = store.AddDocument(key);
      EXPECT_TRUE(added.has_value());
    }
    for (DocId doc_id = 1; doc_id <= documents; ++doc_id) {
      if (unit(rng) < 0.1) {
        store.RemoveDocument(doc_id);
      }
    }
    for (DocId doc_id : store.GetAllDocIds()) {
      if (unit(rng) < match_rate) {
        matches.push_back(doc_id);
      }
    }
    auto snapshot = store.SnapshotPrimaryKeyOrderExceptions();
    EXPECT_TRUE(snapshot.has_value());
    exceptions = std::move(*snapshot);
  }

  /// Stores @p keys in the given order and matches two documents out of three.
  explicit Corpus(const std::vector<std::string>& keys) {
    for (const auto& key : keys) {
      auto added = store.AddDocument(key);
      EXPECT_TRUE(added.has_value());
      if (added.has_value() && *added % 3 != 0) {
        matches.push_back(*added);
      }
    }
    auto snapshot = store.SnapshotPrimaryKeyOrderExceptions();
    EXPECT_TRUE(snapshot.has_value());
    exceptions = std::move(*snapshot);
  }

  static std::string MakeExceptionKey(std::mt19937& rng, const std::vector<std::string>& ordered_keys, size_t index,
                                      bool text_keys) {
    switch (rng() % (text_keys ? 5 : 3)) {
      case 0:  // zero-padded twin of an existing numeric key: equal sort key, different string
        if (!ordered_keys.empty()) {
          return "00" + ordered_keys[rng() % ordered_keys.size()];
        }
        return "0";
      case 1:  // numeric key below the running maximum
        return std::to_string(rng() % 10);
      case 2:  // negative integer: numeric order, below every unsigned key
        return "-" + std::to_string(1 + rng() % 100000);
      case 3:  // non-numeric key
        return "k" + std::to_string(rng() % 100000) + "-" + std::to_string(index);
      default:  // above uint64: sorts as a string
        return "18446744073709551616" + std::to_string(index);
    }
  }
};

std::vector<DocId> Generic(const DocumentStore& store, std::vector<DocId> matches, bool descending, uint32_t offset,
                           uint32_t limit, const std::string& column) {
  Query query;
  query.order_by = OrderByClause{column, descending ? SortOrder::DESC : SortOrder::ASC};
  query.offset = offset;
  query.limit = limit;
  auto sorted = ResultSorter::SortAndPaginate(matches, store, query);
  EXPECT_TRUE(sorted.has_value());
  return sorted ? *sorted : std::vector<DocId>{};
}

void ExpectBothOverloadsMatchGeneric(const Corpus& corpus, bool descending, uint32_t offset, uint32_t limit) {
  SCOPED_TRACE(::testing::Message() << "descending=" << descending << " offset=" << offset << " limit=" << limit);
  const auto expected = Generic(corpus.store, corpus.matches, descending, offset, limit, "");
  EXPECT_EQ(Generic(corpus.store, corpus.matches, descending, offset, limit, "id"), expected);

  auto bitmap = MakeRoaringFromVector(corpus.matches);
  auto from_bitmap =
      ResultSorter::PrimaryKeyOrderPage(*bitmap, *corpus.exceptions, corpus.store, descending, offset, limit);
  ASSERT_TRUE(from_bitmap.has_value());
  ASSERT_TRUE(from_bitmap->has_value());
  EXPECT_EQ(**from_bitmap, expected);

  auto from_vector =
      ResultSorter::PrimaryKeyOrderPage(corpus.matches, *corpus.exceptions, corpus.store, descending, offset, limit);
  ASSERT_TRUE(from_vector.has_value());
  ASSERT_TRUE(from_vector->has_value());
  EXPECT_EQ(**from_vector, expected);
}

void SweepPages(const Corpus& corpus) {
  const auto total = static_cast<uint32_t>(corpus.matches.size());
  ASSERT_GT(total, 2U);
  const std::vector<uint32_t> offsets = {0, 1, total / 2, total - 1, total, total + 5};
  const std::vector<uint32_t> limits = {1, 7, 60, kMaxLimit};
  for (bool descending : {true, false}) {
    for (uint32_t offset : offsets) {
      for (uint32_t limit : limits) {
        ExpectBothOverloadsMatchGeneric(corpus, descending, offset, limit);
      }
    }
  }
}

uint64_t Cardinality(const RoaringBitmapPtr& bitmap) {
  return roaring_bitmap_get_cardinality(bitmap.get());
}

/// Both the documents in order and the exceptions make up at least @p percent of the store.
void ExpectMixOfAtLeast(uint64_t percent, const Corpus& corpus) {
  const uint64_t exceptions = Cardinality(corpus.exceptions);
  const uint64_t in_order = corpus.store.Size() - exceptions;
  EXPECT_GE(exceptions * 100, corpus.store.Size() * percent);
  EXPECT_GE(in_order * 100, corpus.store.Size() * percent);
}

}  // namespace

TEST(ResultSorterPrimaryKeyPageTest, NoExceptionsMatchesGenericSorter) {
  const Corpus corpus(1, 5000, 0.0, 0.7);
  EXPECT_EQ(Cardinality(corpus.exceptions), 0U);
  SweepPages(corpus);
}

TEST(ResultSorterPrimaryKeyPageTest, RareExceptionsMatchGenericSorter) {
  const Corpus corpus(2, 5000, 0.001, 0.7, false);
  EXPECT_GT(Cardinality(corpus.exceptions), 0U);
  EXPECT_LT(Cardinality(corpus.exceptions), 50U);
  SweepPages(corpus);
}

TEST(ResultSorterPrimaryKeyPageTest, HalfExceptionsMatchGenericSorter) {
  const Corpus corpus(3, 3000, 0.5, 0.7, false);
  ExpectMixOfAtLeast(25, corpus);
  SweepPages(corpus);
}

TEST(ResultSorterPrimaryKeyPageTest, AllExceptionsMatchGenericSorter) {
  const Corpus corpus(4, 2000, 1.0, 0.7);
  // Only the few keys that exceed every key before them land in order.
  EXPECT_GE(Cardinality(corpus.exceptions) * 100, corpus.store.Size() * 99);
  SweepPages(corpus);
}

TEST(ResultSorterPrimaryKeyPageTest, OtherKeyShapesMatchGenericSorter) {
  constexpr int kKeyCount = 600;
  constexpr uint64_t kMultiplier = 0x9E3779B97F4A7C15ULL;
  std::vector<std::string> hex_keys;
  std::vector<std::string> signed_keys;
  std::vector<std::string> mixed_case_keys;
  std::vector<std::string> text_then_integers = {"k"};
  for (int i = 0; i < kKeyCount; ++i) {
    std::ostringstream hex;
    hex << std::hex << std::setfill('0') << std::setw(16) << static_cast<uint64_t>(i + 1) * kMultiplier;
    hex_keys.push_back(hex.str().substr(0, 8) + "-" + hex.str().substr(8));
    signed_keys.push_back(std::to_string(i - kKeyCount / 2));
    mixed_case_keys.push_back(std::string(1, static_cast<char>((i % 2 == 0 ? 'a' : 'A') + i / 24)) + std::to_string(i));
    text_then_integers.push_back(std::to_string(i));
  }
  auto sorted_hex_keys = hex_keys;
  std::sort(sorted_hex_keys.begin(), sorted_hex_keys.end());

  // Equal page keys: a page of one ends between "1" and "01", and between "2" and "02".
  std::vector<std::string> equal_value_keys = {"1", "01", "002", "2", "02"};

  for (const auto* keys :
       {&hex_keys, &sorted_hex_keys, &signed_keys, &mixed_case_keys, &text_then_integers, &equal_value_keys}) {
    SCOPED_TRACE(keys->front());
    SweepPages(Corpus(*keys));
  }
}

TEST(ResultSorterPrimaryKeyPageTest, FullMatchSetAcrossSeedsMatchesGenericSorter) {
  for (uint32_t seed = 10; seed < 20; ++seed) {
    SCOPED_TRACE(seed);
    const bool text_keys = seed % 2 == 0;
    const Corpus corpus(seed, 400, 0.2, 1.0, text_keys);
    if (!text_keys) {
      ExpectMixOfAtLeast(5, corpus);
    }
    SweepPages(corpus);
  }
}

TEST(ResultSorterPrimaryKeyPageTest, EqualNumericKeysBreakTiesByDocId) {
  DocumentStore store;
  const DocId seven = *store.AddDocument("7");
  const DocId eight = *store.AddDocument("8");
  const DocId padded_seven = *store.AddDocument("007");
  const DocId padded_eight = *store.AddDocument("0008");
  auto exceptions = store.SnapshotPrimaryKeyOrderExceptions();
  ASSERT_TRUE(exceptions.has_value());
  const std::vector<DocId> matches = {seven, eight, padded_seven, padded_eight};
  auto bitmap = MakeRoaringFromVector(matches);

  auto descending = ResultSorter::PrimaryKeyOrderPage(*bitmap, **exceptions, store, true, 0, 10);
  ASSERT_TRUE(descending.has_value() && descending->has_value());
  EXPECT_EQ(**descending, (std::vector<DocId>{padded_eight, eight, padded_seven, seven}));

  auto ascending = ResultSorter::PrimaryKeyOrderPage(matches, **exceptions, store, false, 0, 10);
  ASSERT_TRUE(ascending.has_value() && ascending->has_value());
  EXPECT_EQ(**ascending, (std::vector<DocId>{seven, padded_seven, eight, padded_eight}));
}

TEST(ResultSorterPrimaryKeyPageTest, EmptyMatchesAndZeroLimitReturnEmptyPage) {
  DocumentStore store;
  ASSERT_TRUE(store.AddDocument("1").has_value());
  auto exceptions = store.SnapshotPrimaryKeyOrderExceptions();
  ASSERT_TRUE(exceptions.has_value());
  auto empty = mygramdb::utils::MakeEmptyRoaring();

  auto from_bitmap = ResultSorter::PrimaryKeyOrderPage(*empty, **exceptions, store, true, 0, 10);
  ASSERT_TRUE(from_bitmap.has_value() && from_bitmap->has_value());
  EXPECT_TRUE((*from_bitmap)->empty());

  auto zero_limit = ResultSorter::PrimaryKeyOrderPage(std::vector<DocId>{1}, **exceptions, store, true, 0, 0);
  ASSERT_TRUE(zero_limit.has_value() && zero_limit->has_value());
  EXPECT_TRUE((*zero_limit)->empty());
}

TEST(ResultSorterPrimaryKeyPageTest, MissingExceptionKeyReturnsNullopt) {
  DocumentStore store;
  const DocId kept = *store.AddDocument("5");
  const DocId removed = *store.AddDocument("3");
  ASSERT_TRUE(store.RemoveDocument(removed));
  // A match set taken before the delete still names the removed document as an exception.
  auto exceptions = MakeRoaringFromVector({removed});
  const std::vector<DocId> matches = {kept, removed};

  auto from_vector = ResultSorter::PrimaryKeyOrderPage(matches, *exceptions, store, true, 0, 10);
  ASSERT_TRUE(from_vector.has_value());
  EXPECT_FALSE(from_vector->has_value());

  auto bitmap = MakeRoaringFromVector(matches);
  auto from_bitmap = ResultSorter::PrimaryKeyOrderPage(*bitmap, *exceptions, store, false, 0, 10);
  ASSERT_TRUE(from_bitmap.has_value());
  EXPECT_FALSE(from_bitmap->has_value());
}

TEST(ResultSorterPrimaryKeyPageTest, MissingKeyAmongOtherExceptionsReturnsNullopt) {
  DocumentStore store;
  const DocId ordered = *store.AddDocument("5");
  const DocId kept = *store.AddDocument("4");
  const DocId removed = *store.AddDocument("3");
  auto exceptions = store.SnapshotPrimaryKeyOrderExceptions();
  ASSERT_TRUE(exceptions.has_value());
  ASSERT_EQ(Cardinality(*exceptions), 2U);
  ASSERT_TRUE(store.RemoveDocument(removed));
  const std::vector<DocId> matches = {ordered, kept, removed};

  for (bool descending : {true, false}) {
    for (uint32_t limit : {1U, 10U}) {
      SCOPED_TRACE(::testing::Message() << "descending=" << descending << " limit=" << limit);
      auto page = ResultSorter::PrimaryKeyOrderPage(matches, **exceptions, store, descending, 0, limit);
      ASSERT_TRUE(page.has_value());
      EXPECT_FALSE(page->has_value());
    }
  }
}

TEST(ResultSorterPrimaryKeyPageTest, MissingOrderedKeyReturnsNullopt) {
  DocumentStore store;
  const DocId removed = *store.AddDocument("1");
  const DocId kept = *store.AddDocument("2");
  const DocId exception = *store.AddDocument("0");
  ASSERT_TRUE(store.RemoveDocument(removed));
  auto exceptions = store.SnapshotPrimaryKeyOrderExceptions();
  ASSERT_TRUE(exceptions.has_value());
  const std::vector<DocId> matches = {removed, kept, exception};

  auto page = ResultSorter::PrimaryKeyOrderPage(matches, **exceptions, store, false, 0, 3);
  ASSERT_TRUE(page.has_value());
  EXPECT_FALSE(page->has_value());
}

TEST(ResultSorterPrimaryKeyPageTest, GenericSorterStillOrdersMissingKeyByDocId) {
  DocumentStore store;
  std::vector<DocId> matches;
  for (int i = 0; i < 200; ++i) {
    matches.push_back(*store.AddDocument(std::to_string(1000 + i)));
  }
  const DocId removed = matches[4];
  ASSERT_TRUE(store.RemoveDocument(removed));

  // The fallback key is the zero-padded DocID, which sorts below every key >= 1000.
  for (uint32_t limit : {3U, kMaxLimit}) {
    SCOPED_TRACE(limit);
    const auto ascending = Generic(store, matches, false, 0, limit, "");
    ASSERT_GE(ascending.size(), 3U);
    EXPECT_EQ(ascending[0], removed);
    EXPECT_EQ(ascending[1], matches[0]);
  }
  const auto descending = Generic(store, matches, true, 0, kMaxLimit, "");
  ASSERT_EQ(descending.size(), matches.size());
  EXPECT_EQ(descending.back(), removed);
}

TEST(ResultSorterPrimaryKeyPageTest, ExceptionsOutsideMatchRangeMatchGenericSorter) {
  Corpus corpus(5, 3000, 0.0, 1.0);
  // Appended after every match, so the only exception lies beyond the match range.
  ASSERT_TRUE(corpus.store.AddDocument("1").has_value());
  auto exceptions = corpus.store.SnapshotPrimaryKeyOrderExceptions();
  ASSERT_TRUE(exceptions.has_value());
  ASSERT_EQ(Cardinality(*exceptions), 1U);
  for (bool descending : {true, false}) {
    for (uint32_t offset : {0U, 100U, static_cast<uint32_t>(corpus.matches.size() - 1)}) {
      auto page = ResultSorter::PrimaryKeyOrderPage(corpus.matches, **exceptions, corpus.store, descending, offset, 20);
      ASSERT_TRUE(page.has_value() && page->has_value());
      EXPECT_EQ(**page, Generic(corpus.store, corpus.matches, descending, offset, 20, ""));
    }
  }
}
