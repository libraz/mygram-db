/**
 * @file filter_index_ordered_test.cpp
 * @brief FilterIndex ordered value map, presence bitmaps and range queries
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <iterator>
#include <limits>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "storage/document_store_internal.h"
#include "storage/filter_index.h"
#include "support/filter_index_test_access.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::storage {

namespace {

using mygram::utils::MakeEmptyRoaring;

double DoubleFromBits(uint64_t bits) {
  double value = 0.0;
  std::memcpy(&value, &bits, sizeof(value));
  return value;
}

/// Quiet NaN bit patterns: canonical, with a payload, and with the sign bit set.
constexpr uint64_t kQuietNaNBits = 0x7ff8000000000000ULL;
constexpr uint64_t kQuietNaNWithPayloadBits = 0x7ff8000000000001ULL;
constexpr uint64_t kNegativeQuietNaNBits = 0xfff8000000000000ULL;
/// One past INT64_MAX.
constexpr uint64_t kTwoTo63 = uint64_t{1} << 63U;
/// Fixed so a failing random case reproduces.
constexpr std::mt19937::result_type kSeed = 20261130;

constexpr RangeOp kAllRangeOps[] = {RangeOp::kGreater, RangeOp::kGreaterOrEqual, RangeOp::kLess, RangeOp::kLessOrEqual};

bool Less(const std::string& lhs, const std::string& rhs) {
  return FilterIndexTestAccess::Less(lhs, rhs);
}

using mygram::utils::RoaringToVector;

class FilterIndexOrderedTest : public ::testing::Test {
 protected:
  void Add(DocId doc_id, const FilterMap& filters) { ASSERT_TRUE(index_.AddDocument(doc_id, filters)); }

  void Update(DocId doc_id, const FilterMap& old_filters, const FilterMap& new_filters) {
    ASSERT_TRUE(index_.UpdateDocument(doc_id, old_filters, new_filters));
  }

  /// Add one document per value, doc ids from 1, all under column "c".
  void AddColumn(const std::vector<FilterValue>& values) {
    DocId doc_id = 1;
    for (const auto& value : values) {
      Add(doc_id++, {{"c", value}});
    }
  }

  std::vector<DocId> Range(const std::string& column, RangeOp op, std::string_view operand) {
    auto bitmap = MakeEmptyRoaring();
    const auto result = index_.OrRangeBitmapInto(column, op, operand, bitmap.get());
    EXPECT_TRUE(result.has_value());
    return RoaringToVector(*bitmap);
  }

  std::vector<DocId> Equal(const std::string& column, std::string_view operand) {
    auto bitmap = MakeEmptyRoaring();
    const auto result = index_.OrEqualBitmapInto(column, operand, bitmap.get());
    EXPECT_TRUE(result.has_value());
    return RoaringToVector(*bitmap);
  }

  std::vector<DocId> Present(const std::string& column) {
    auto bitmap = MakeEmptyRoaring();
    const auto result = index_.OrPresentBitmapInto(column, bitmap.get());
    EXPECT_TRUE(result.has_value());
    return RoaringToVector(*bitmap);
  }

  FilterIndex index_;
};

/// One serialized key per interesting value of every stored type, plus keys no
/// value serializes to, which a caller can still probe with.
std::vector<std::string> ComparatorSample() {
  std::vector<FilterValue> values = {
      false,
      true,
      int8_t{-128},
      int8_t{-1},
      int8_t{0},
      int8_t{1},
      int8_t{127},
      uint8_t{0},
      uint8_t{1},
      uint8_t{255},
      int16_t{-32768},
      int16_t{-1},
      int16_t{1},
      int16_t{256},
      uint16_t{1},
      uint16_t{256},
      uint16_t{65535},
      int32_t{-70000},
      int32_t{-1},
      int32_t{2},
      int32_t{300},
      uint32_t{1},
      uint32_t{4000000000U},
      std::numeric_limits<int64_t>::min(),
      int64_t{-1},
      int64_t{0},
      int64_t{1},
      std::numeric_limits<int64_t>::max(),
      uint64_t{0},
      uint64_t{1},
      std::numeric_limits<uint64_t>::max(),
      TimeValue{-5},
      TimeValue{0},
      TimeValue{86399},
      std::string(""),
      std::string("A"),
      std::string("a"),
      std::string("ab"),
      std::string("\x7f"),
      std::string("\x80"),
      std::string("\xff"),
      -std::numeric_limits<double>::infinity(),
      -1.5,
      -0.0,
      0.0,
      std::numeric_limits<double>::denorm_min(),
      2.5,
      std::numeric_limits<double>::infinity(),
      std::numeric_limits<double>::quiet_NaN(),
      DoubleFromBits(kQuietNaNWithPayloadBits),
      DoubleFromBits(kNegativeQuietNaNBits),
  };
  std::vector<std::string> keys;
  keys.reserve(values.size() + 4);
  for (const auto& value : values) {
    keys.push_back(FilterIndex::SerializeFilterValue(value));
  }
  keys.emplace_back("");
  keys.emplace_back(1, static_cast<char>(internal::kTypeIndexInt64));
  keys.push_back(std::string(1, static_cast<char>(internal::kTypeIndexInt16)) + "abc");
  keys.push_back(std::string(1, static_cast<char>(internal::kTypeIndexDouble)) + "x");
  return keys;
}

TEST_F(FilterIndexOrderedTest, ComparatorIsAStrictWeakOrder) {
  const auto keys = ComparatorSample();
  const auto equivalent = [&](const std::string& lhs, const std::string& rhs) {
    return !Less(lhs, rhs) && !Less(rhs, lhs);
  };
  for (const auto& a : keys) {
    EXPECT_FALSE(Less(a, a));
    for (const auto& b : keys) {
      if (Less(a, b)) {
        EXPECT_FALSE(Less(b, a));
      }
      // Distinct keys are never equivalent: the map must keep every serialized value apart.
      if (a != b) {
        EXPECT_FALSE(equivalent(a, b));
      }
      for (const auto& c : keys) {
        if (Less(a, b) && Less(b, c)) {
          EXPECT_TRUE(Less(a, c));
        }
      }
    }
  }
}

TEST_F(FilterIndexOrderedTest, ComparatorOrdersByTagThenTypedValue) {
  const auto key = [](const FilterValue& value) { return FilterIndex::SerializeFilterValue(value); };

  // Tag first, whatever the payload says.
  EXPECT_TRUE(Less(key(int8_t{127}), key(int16_t{-32768})));
  EXPECT_TRUE(Less(key(true), key(int8_t{-128})));

  // Little-endian payload bytes would invert each of these.
  EXPECT_TRUE(Less(key(int16_t{-1}), key(int16_t{1})));
  EXPECT_TRUE(Less(key(int16_t{1}), key(int16_t{256})));
  EXPECT_TRUE(Less(key(uint32_t{1}), key(uint32_t{256})));
  EXPECT_TRUE(Less(key(int32_t{-70000}), key(int32_t{2})));
  EXPECT_TRUE(Less(key(std::numeric_limits<int64_t>::min()), key(int64_t{-1})));
  EXPECT_TRUE(Less(key(uint64_t{1}), key(std::numeric_limits<uint64_t>::max())));
  EXPECT_TRUE(Less(key(TimeValue{-5}), key(TimeValue{0})));

  // Doubles: numeric order; +0.0 and -0.0 by raw bits; NaN after every number, by raw bits.
  EXPECT_TRUE(Less(key(-std::numeric_limits<double>::infinity()), key(-1.5)));
  EXPECT_TRUE(Less(key(-1.5), key(-0.0)));
  EXPECT_TRUE(Less(key(0.0), key(-0.0)));
  EXPECT_TRUE(Less(key(-0.0), key(std::numeric_limits<double>::denorm_min())));
  EXPECT_TRUE(Less(key(2.5), key(std::numeric_limits<double>::infinity())));
  EXPECT_TRUE(Less(key(std::numeric_limits<double>::infinity()), key(std::numeric_limits<double>::quiet_NaN())));
  EXPECT_TRUE(Less(key(DoubleFromBits(kQuietNaNBits)), key(DoubleFromBits(kQuietNaNWithPayloadBits))));
  EXPECT_TRUE(Less(key(DoubleFromBits(kQuietNaNWithPayloadBits)), key(DoubleFromBits(kNegativeQuietNaNBits))));

  // Strings: unsigned byte order. Booleans: false before true.
  EXPECT_TRUE(Less(key(std::string("")), key(std::string("A"))));
  EXPECT_TRUE(Less(key(std::string("A")), key(std::string("a"))));
  EXPECT_TRUE(Less(key(std::string("a")), key(std::string("ab"))));
  EXPECT_TRUE(Less(key(std::string("\x7f")), key(std::string("\x80"))));
  EXPECT_TRUE(Less(key(false), key(true)));
}

TEST_F(FilterIndexOrderedTest, ValueMapIteratesInTypedOrder) {
  AddColumn({int32_t{300}, int32_t{-5}, int32_t{2}, int32_t{-70000}});
  std::vector<std::string> expected;
  for (const int32_t value : {-70000, -5, 2, 300}) {
    expected.push_back(FilterIndex::SerializeFilterValue(FilterValue{value}));
  }
  EXPECT_EQ(FilterIndexTestAccess::Keys(index_, "c"), expected);
}

TEST_F(FilterIndexOrderedTest, SignedRangeOnBothSidesOfTheBoundary) {
  std::vector<FilterValue> values;
  for (int64_t value = 1; value <= 10; ++value) {
    values.emplace_back(value);
  }
  AddColumn(values);

  // Few values inside the range.
  EXPECT_EQ(Range("c", RangeOp::kGreater, "8"), (std::vector<DocId>{9, 10}));
  EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, "2"), (std::vector<DocId>{1, 2}));
  // Few values outside the range.
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "2"), (std::vector<DocId>{2, 3, 4, 5, 6, 7, 8, 9, 10}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "10"), (std::vector<DocId>{1, 2, 3, 4, 5, 6, 7, 8, 9}));
  // Operand between, below and above the stored values.
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "11"), (std::vector<DocId>{}));
  EXPECT_EQ(Range("c", RangeOp::kGreater, "0"), (std::vector<DocId>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "-1"), (std::vector<DocId>{}));
  EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, "5"), (std::vector<DocId>{1, 2, 3, 4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "5"), (std::vector<DocId>{5, 6, 7, 8, 9, 10}));
}

TEST_F(FilterIndexOrderedTest, UninterpretableOperandMatchesNothing) {
  AddColumn({int64_t{1}, int64_t{2}, int64_t{3}});
  for (const RangeOp op : kAllRangeOps) {
    EXPECT_EQ(Range("c", op, "abc"), (std::vector<DocId>{}));
    EXPECT_EQ(Range("c", op, "1.5"), (std::vector<DocId>{}));
    EXPECT_EQ(Range("c", op, ""), (std::vector<DocId>{}));
  }
}

TEST_F(FilterIndexOrderedTest, NarrowIntegerColumnsCompareIn64Bits) {
  Add(1, {{"tiny", int8_t{-3}}, {"int", int32_t{-2147483647 - 1}}, {"uint", uint32_t{0}}});
  Add(2, {{"tiny", int8_t{0}}, {"int", int32_t{0}}, {"uint", uint32_t{7}}});
  Add(3, {{"tiny", int8_t{100}}, {"int", int32_t{2147483647}}, {"uint", uint32_t{4294967295U}}});

  EXPECT_EQ(Range("tiny", RangeOp::kLess, "1000"), (std::vector<DocId>{1, 2, 3}));
  EXPECT_EQ(Range("tiny", RangeOp::kGreater, "-1000"), (std::vector<DocId>{1, 2, 3}));
  EXPECT_EQ(Range("int", RangeOp::kGreater, "2147483648"), (std::vector<DocId>{}));
  EXPECT_EQ(Range("int", RangeOp::kLess, "-2147483649"), (std::vector<DocId>{}));
  EXPECT_EQ(Range("uint", RangeOp::kLess, "4294967296"), (std::vector<DocId>{1, 2, 3}));
  // Every unsigned value is above a negative literal.
  EXPECT_EQ(Range("uint", RangeOp::kGreater, "-1"), (std::vector<DocId>{1, 2, 3}));
  EXPECT_EQ(Range("uint", RangeOp::kLess, "-1"), (std::vector<DocId>{}));
}

TEST_F(FilterIndexOrderedTest, SixtyFourBitEdges) {
  Add(1, {{"s", std::numeric_limits<int64_t>::min()}, {"u", uint64_t{0}}});
  Add(2, {{"s", int64_t{0}}, {"u", uint64_t{1}}});
  Add(3, {{"s", std::numeric_limits<int64_t>::max()}, {"u", std::numeric_limits<uint64_t>::max()}});

  EXPECT_EQ(Range("s", RangeOp::kLessOrEqual, "-9223372036854775808"), (std::vector<DocId>{1}));
  EXPECT_EQ(Range("s", RangeOp::kGreater, "-9223372036854775808"), (std::vector<DocId>{2, 3}));
  EXPECT_EQ(Range("s", RangeOp::kGreaterOrEqual, "9223372036854775807"), (std::vector<DocId>{3}));
  EXPECT_EQ(Range("s", RangeOp::kLess, "9223372036854775807"), (std::vector<DocId>{1, 2}));
  // One past INT64_MAX is still an integer above every signed value; one below INT64_MIN is none.
  EXPECT_EQ(Range("s", RangeOp::kLess, "9223372036854775808"), (std::vector<DocId>{1, 2, 3}));
  EXPECT_EQ(Range("s", RangeOp::kGreater, "-9223372036854775809"), (std::vector<DocId>{}));

  EXPECT_EQ(Range("u", RangeOp::kGreaterOrEqual, "18446744073709551615"), (std::vector<DocId>{3}));
  EXPECT_EQ(Range("u", RangeOp::kLess, "18446744073709551615"), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(Range("u", RangeOp::kLess, "18446744073709551616"), (std::vector<DocId>{}));
}

TEST_F(FilterIndexOrderedTest, DoubleRangesTreatSignedZeroNumericallyAndNeverMatchNaN) {
  AddColumn({-0.0, 0.0, 1.5, std::numeric_limits<double>::quiet_NaN(), -std::numeric_limits<double>::infinity(),
             std::numeric_limits<double>::infinity()});

  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "0"), (std::vector<DocId>{1, 2, 3, 6}));
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "-0"), (std::vector<DocId>{1, 2, 3, 6}));
  EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, "0"), (std::vector<DocId>{1, 2, 5}));
  EXPECT_EQ(Range("c", RangeOp::kGreater, "0"), (std::vector<DocId>{3, 6}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "0"), (std::vector<DocId>{5}));
  EXPECT_EQ(Range("c", RangeOp::kGreater, "-inf"), (std::vector<DocId>{1, 2, 3, 6}));
  EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, "inf"), (std::vector<DocId>{1, 2, 3, 5, 6}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "inf"), (std::vector<DocId>{1, 2, 3, 5}));
  for (const RangeOp op : kAllRangeOps) {
    EXPECT_EQ(Range("c", op, "nan"), (std::vector<DocId>{}));
  }
}

TEST_F(FilterIndexOrderedTest, StringBoolAndTimeRanges) {
  Add(1, {{"s", std::string("Apple")}, {"b", false}, {"t", TimeValue{-60}}});
  Add(2, {{"s", std::string("apple")}, {"b", true}, {"t", TimeValue{0}}});
  Add(3, {{"s", std::string("\xe3\x81\x82")}, {"t", TimeValue{3600}}});

  EXPECT_EQ(Range("s", RangeOp::kGreater, "B"), (std::vector<DocId>{2, 3}));
  EXPECT_EQ(Range("s", RangeOp::kLess, "apple"), (std::vector<DocId>{1}));
  EXPECT_EQ(Range("s", RangeOp::kGreaterOrEqual, ""), (std::vector<DocId>{1, 2, 3}));

  EXPECT_EQ(Range("b", RangeOp::kGreater, "false"), (std::vector<DocId>{2}));
  EXPECT_EQ(Range("b", RangeOp::kLessOrEqual, "0"), (std::vector<DocId>{1}));
  EXPECT_EQ(Range("b", RangeOp::kGreaterOrEqual, "yes"), (std::vector<DocId>{}));

  EXPECT_EQ(Range("t", RangeOp::kGreaterOrEqual, "0"), (std::vector<DocId>{2, 3}));
  EXPECT_EQ(Range("t", RangeOp::kLess, "0"), (std::vector<DocId>{1}));
  EXPECT_EQ(Range("t", RangeOp::kLess, "01:00:00"), (std::vector<DocId>{}));
}

TEST_F(FilterIndexOrderedTest, EachTypeTagOfAColumnIsSolvedOnItsOwn) {
  AddColumn({int64_t{5}, std::string("5x"), 7.0, uint64_t{3}, int8_t{-2}});

  // "4": int64 5 > 4, string "5x" > "4", double 7 > 4, uint64 3 < 4, int8 -2 < 4.
  EXPECT_EQ(Range("c", RangeOp::kGreater, "4"), (std::vector<DocId>{1, 2, 3}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "4"), (std::vector<DocId>{4, 5}));
  // "-1": every tag but int8 -2 holds something above it.
  EXPECT_EQ(Range("c", RangeOp::kGreater, "-1"), (std::vector<DocId>{1, 2, 3, 4}));
  // "4.5": only the double and string tags can read it.
  EXPECT_EQ(Range("c", RangeOp::kGreater, "4.5"), (std::vector<DocId>{2, 3}));
}

TEST_F(FilterIndexOrderedTest, RangeMatchesABruteForceScan) {
  std::mt19937 rng(kSeed);
  std::uniform_int_distribution<int64_t> value_dist(-50, 50);
  constexpr DocId kDocs = 400;
  std::vector<int64_t> stored(kDocs + 1);
  for (DocId doc_id = 1; doc_id <= kDocs; ++doc_id) {
    stored[doc_id] = value_dist(rng);
    Add(doc_id, {{"c", stored[doc_id]}});
  }

  for (int64_t operand = -52; operand <= 52; ++operand) {
    const std::string text = std::to_string(operand);
    std::vector<DocId> gt;
    std::vector<DocId> ge;
    std::vector<DocId> lt;
    std::vector<DocId> le;
    for (DocId doc_id = 1; doc_id <= kDocs; ++doc_id) {
      if (stored[doc_id] > operand) {
        gt.push_back(doc_id);
      }
      if (stored[doc_id] >= operand) {
        ge.push_back(doc_id);
      }
      if (stored[doc_id] < operand) {
        lt.push_back(doc_id);
      }
      if (stored[doc_id] <= operand) {
        le.push_back(doc_id);
      }
    }
    EXPECT_EQ(Range("c", RangeOp::kGreater, text), gt) << "> " << operand;
    EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, text), ge) << ">= " << operand;
    EXPECT_EQ(Range("c", RangeOp::kLess, text), lt) << "< " << operand;
    EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, text), le) << "<= " << operand;
  }
}

/// Stored type RandomIntegerOrTime draws; the order is the draw index of the "mixed" column.
enum class IntegerKind : uint8_t { kInt8, kUInt8, kInt16, kUInt16, kInt32, kUInt32, kInt64, kUInt64, kTime };

FilterValue RandomIntegerOrTime(std::mt19937& rng, IntegerKind kind) {
  std::uniform_int_distribution<int64_t> near(-300, 300);
  std::uniform_int_distribution<int> pick_edge(0, 3);
  const bool edge = pick_edge(rng) == 0;
  const int64_t small = near(rng);
  const auto clamp = [small](auto lo, auto hi) {
    using T = decltype(lo);
    if (small < static_cast<int64_t>(lo)) {
      return lo;
    }
    if (small > 0 && static_cast<uint64_t>(small) > static_cast<uint64_t>(hi)) {
      return hi;
    }
    return static_cast<T>(small);
  };
  const auto edge_of = [&rng](auto lo, auto hi) {
    using T = decltype(lo);
    std::uniform_int_distribution<int> which(0, 3);
    switch (which(rng)) {
      case 0:
        return lo;
      case 1:
        return hi;
      case 2:
        return static_cast<T>(lo + 1);
      default:
        return static_cast<T>(hi - 1);
    }
  };
  const auto pick = [&](auto lo, auto hi) { return edge ? edge_of(lo, hi) : clamp(lo, hi); };
  switch (kind) {
    case IntegerKind::kInt8:
      return pick(std::numeric_limits<int8_t>::min(), std::numeric_limits<int8_t>::max());
    case IntegerKind::kUInt8:
      return pick(uint8_t{0}, std::numeric_limits<uint8_t>::max());
    case IntegerKind::kInt16:
      return pick(std::numeric_limits<int16_t>::min(), std::numeric_limits<int16_t>::max());
    case IntegerKind::kUInt16:
      return pick(uint16_t{0}, std::numeric_limits<uint16_t>::max());
    case IntegerKind::kInt32:
      return pick(std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max());
    case IntegerKind::kUInt32:
      return pick(uint32_t{0}, std::numeric_limits<uint32_t>::max());
    case IntegerKind::kInt64:
      return pick(std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max());
    case IntegerKind::kUInt64:
      if (edge) {
        const uint64_t edges[] = {0, 1, kTwoTo63 - 1, kTwoTo63, kTwoTo63 + 1, std::numeric_limits<uint64_t>::max()};
        std::uniform_int_distribution<size_t> which(0, std::size(edges) - 1);
        return edges[which(rng)];
      }
      return clamp(uint64_t{0}, std::numeric_limits<uint64_t>::max());
    case IntegerKind::kTime:
      break;
  }
  return TimeValue{edge ? edge_of(int64_t{-3020399}, int64_t{3020399}) : small * 37};
}

FilterValue RandomDouble(std::mt19937& rng, bool allow_nan) {
  const double specials[] = {-0.0,
                             0.0,
                             -1.5,
                             0.5,
                             1.0,
                             2.0,
                             3.25,
                             std::numeric_limits<double>::denorm_min(),
                             -std::numeric_limits<double>::infinity(),
                             std::numeric_limits<double>::infinity(),
                             static_cast<double>(kTwoTo63),
                             std::numeric_limits<double>::quiet_NaN(),
                             DoubleFromBits(kNegativeQuietNaNBits)};
  const size_t usable = allow_nan ? std::size(specials) : std::size(specials) - 2;
  std::uniform_int_distribution<size_t> which(0, usable + 3);
  const size_t index = which(rng);
  if (index < usable) {
    return specials[index];
  }
  std::uniform_real_distribution<double> real(-300.0, 300.0);
  return real(rng);
}

FilterValue RandomString(std::mt19937& rng) {
  const char* const strings[] = {"", "a", "ab", "abc", "abd", "ab\xff", "b", "A", "5", "50", "\x80", "\xff", "true"};
  std::uniform_int_distribution<size_t> which(0, std::size(strings) - 1);
  return std::string(strings[which(rng)]);
}

/// A value of the column's generator, or nullopt for SQL NULL.
using ValueGenerator = std::optional<FilterValue> (*)(std::mt19937&);

std::optional<FilterValue> MaybeNull(std::mt19937& rng, FilterValue value) {
  std::uniform_int_distribution<int> null_dist(0, 9);
  if (null_dist(rng) == 0) {
    return std::nullopt;
  }
  return value;
}

TEST_F(FilterIndexOrderedTest, BitmapsAgreeWithThePerDocumentRulesOnEveryStoredType) {
  struct Column {
    std::string name;
    ValueGenerator generate;
  };
  const std::vector<Column> columns = {
      {"mixed",
       [](std::mt19937& rng) {
         std::uniform_int_distribution<int> kind(0, 11);
         const int chosen = kind(rng);
         if (chosen <= 8) {
           return MaybeNull(rng, RandomIntegerOrTime(rng, static_cast<IntegerKind>(chosen)));
         }
         if (chosen == 9) {
           return MaybeNull(rng, RandomDouble(rng, true));
         }
         if (chosen == 10) {
           return MaybeNull(rng, RandomString(rng));
         }
         return MaybeNull(rng, FilterValue{std::bernoulli_distribution(0.5)(rng)});
       }},
      {"mixed_without_nan",
       [](std::mt19937& rng) {
         std::uniform_int_distribution<int> kind(0, 2);
         const int chosen = kind(rng);
         if (chosen == 0) {
           return MaybeNull(rng, RandomIntegerOrTime(rng, IntegerKind::kInt64));
         }
         if (chosen == 1) {
           return MaybeNull(rng, RandomDouble(rng, false));
         }
         return MaybeNull(rng, RandomIntegerOrTime(rng, IntegerKind::kUInt64));
       }},
      {"int8", [](std::mt19937& rng) { return MaybeNull(rng, RandomIntegerOrTime(rng, IntegerKind::kInt8)); }},
      {"uint16", [](std::mt19937& rng) { return MaybeNull(rng, RandomIntegerOrTime(rng, IntegerKind::kUInt16)); }},
      {"int64", [](std::mt19937& rng) { return MaybeNull(rng, RandomIntegerOrTime(rng, IntegerKind::kInt64)); }},
      {"uint64", [](std::mt19937& rng) { return MaybeNull(rng, RandomIntegerOrTime(rng, IntegerKind::kUInt64)); }},
      {"time", [](std::mt19937& rng) { return MaybeNull(rng, RandomIntegerOrTime(rng, IntegerKind::kTime)); }},
      {"double_without_nan", [](std::mt19937& rng) { return MaybeNull(rng, RandomDouble(rng, false)); }},
      {"double", [](std::mt19937& rng) { return MaybeNull(rng, RandomDouble(rng, true)); }},
      {"string", [](std::mt19937& rng) { return MaybeNull(rng, RandomString(rng)); }},
      {"bool", [](std::mt19937& rng) { return MaybeNull(rng, FilterValue{std::bernoulli_distribution(0.5)(rng)}); }},
  };

  std::mt19937 rng(kSeed);
  constexpr DocId kDocs = 300;
  std::vector<std::vector<std::optional<FilterValue>>> stored(columns.size(),
                                                              std::vector<std::optional<FilterValue>>(kDocs + 1));
  for (DocId doc_id = 1; doc_id <= kDocs; ++doc_id) {
    FilterMap filters;
    for (size_t column = 0; column < columns.size(); ++column) {
      stored[column][doc_id] = columns[column].generate(rng);
      filters.emplace(columns[column].name, stored[column][doc_id].value_or(FilterValue{std::monostate{}}));
    }
    Add(doc_id, filters);
  }

  const std::vector<std::string> operands = {"-9223372036854775809",
                                             "-9223372036854775808",
                                             "-129",
                                             "-128",
                                             "-1.5",
                                             "-1",
                                             "-0",
                                             "0",
                                             "0.0",
                                             "0.5",
                                             "1",
                                             "2",
                                             "37",
                                             "127",
                                             "128",
                                             "255",
                                             "256",
                                             "65535",
                                             "65536",
                                             "4294967295",
                                             "9223372036854775807",
                                             "9223372036854775808",
                                             "18446744073709551615",
                                             "18446744073709551616",
                                             "1e3",
                                             "inf",
                                             "-inf",
                                             "nan",
                                             "",
                                             "a",
                                             "ab",
                                             "abc",
                                             "b",
                                             "\xff",
                                             "true",
                                             "false",
                                             "yes",
                                             "01:00:00",
                                             "-838:59:59"};
  for (size_t column = 0; column < columns.size(); ++column) {
    for (const auto& operand : operands) {
      const FilterOperands converted = BuildFilterOperands(operand);
      std::vector<DocId> equal;
      for (DocId doc_id = 1; doc_id <= kDocs; ++doc_id) {
        const auto& value = stored[column][doc_id];
        if (value.has_value() && FilterValueEquals(*value, converted)) {
          equal.push_back(doc_id);
        }
      }
      EXPECT_EQ(Equal(columns[column].name, operand), equal)
          << columns[column].name << " operand \"" << operand << "\"";
      for (const RangeOp op : kAllRangeOps) {
        std::vector<DocId> expected;
        for (DocId doc_id = 1; doc_id <= kDocs; ++doc_id) {
          const auto& value = stored[column][doc_id];
          if (value.has_value() && FilterValueMatchesRange(*value, op, converted)) {
            expected.push_back(doc_id);
          }
        }
        EXPECT_EQ(Range(columns[column].name, op, operand), expected)
            << columns[column].name << " op " << static_cast<int>(op) << " operand \"" << operand << "\"";
      }
    }
  }
}

TEST_F(FilterIndexOrderedTest, SignedZeroBoundariesOnANaNFreeDoubleColumn) {
  AddColumn({-0.0, 0.0, 1.0, 2.0, 3.0});
  EXPECT_EQ(Range("c", RangeOp::kGreater, "0"), (std::vector<DocId>{3, 4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "0"), (std::vector<DocId>{1, 2, 3, 4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "0"), (std::vector<DocId>{}));
  EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, "-0"), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(Range("c", RangeOp::kGreater, "-0"), (std::vector<DocId>{3, 4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kGreater, "0.5"), (std::vector<DocId>{3, 4, 5}));
}

TEST_F(FilterIndexOrderedTest, EmptyAndPrefixStringsOnEachSideOfTheOperand) {
  AddColumn({std::string(""), std::string("ab")});
  struct Case {
    std::string operand;
    std::vector<DocId> greater, greater_or_equal, less, less_or_equal;
  };
  const Case cases[] = {
      {"", {2}, {1, 2}, {}, {1}},
      {"a", {2}, {2}, {1}, {1}},
      {"ab", {}, {2}, {1}, {1, 2}},
      {"abc", {}, {}, {1, 2}, {1, 2}},
  };
  for (const auto& test_case : cases) {
    EXPECT_EQ(Range("c", RangeOp::kGreater, test_case.operand), test_case.greater) << test_case.operand;
    EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, test_case.operand), test_case.greater_or_equal) << test_case.operand;
    EXPECT_EQ(Range("c", RangeOp::kLess, test_case.operand), test_case.less) << test_case.operand;
    EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, test_case.operand), test_case.less_or_equal) << test_case.operand;
  }
}

TEST_F(FilterIndexOrderedTest, UnsignedOperandAboveTheSignedRange) {
  AddColumn({uint64_t{0}, kTwoTo63 - 1, kTwoTo63, kTwoTo63 + 1, std::numeric_limits<uint64_t>::max(),
             std::numeric_limits<int64_t>::max()});
  // The int64 key (doc 6) compares by numeric value like the others.
  EXPECT_EQ(Range("c", RangeOp::kGreater, "9223372036854775808"), (std::vector<DocId>{4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "9223372036854775808"), (std::vector<DocId>{3, 4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "9223372036854775808"), (std::vector<DocId>{1, 2, 6}));
  EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, "9223372036854775808"), (std::vector<DocId>{1, 2, 3, 6}));
}

TEST_F(FilterIndexOrderedTest, BoolOrdersFalseBeforeTrue) {
  AddColumn({false, true});
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "true"), (std::vector<DocId>{2}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "true"), (std::vector<DocId>{1}));
}

TEST_F(FilterIndexOrderedTest, MixedTagsWithNaNKeys) {
  AddColumn({int64_t{3}, 1.0, std::numeric_limits<double>::quiet_NaN(), 5.0, std::string("m"),
             DoubleFromBits(kNegativeQuietNaNBits)});
  EXPECT_EQ(Range("c", RangeOp::kGreater, "2"), (std::vector<DocId>{1, 4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "3"), (std::vector<DocId>{1, 4, 5}));
  EXPECT_EQ(Range("c", RangeOp::kLess, "2"), (std::vector<DocId>{2}));
  EXPECT_EQ(Range("c", RangeOp::kLessOrEqual, "3"), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(Present("c"), (std::vector<DocId>{1, 2, 3, 4, 5, 6}));
}

TEST_F(FilterIndexOrderedTest, MalformedAndUnknownTagKeysNeverMatchAndLeaveTheirNeighboursAlone) {
  for (const std::string column : {"malformed", "unknown"}) {
    Add(1, {{column, int64_t{1}}});
    Add(2, {{column, int64_t{2}}});
    Add(3, {{column, int64_t{3}}});
  }
  const char int64_tag = static_cast<char>(internal::kTypeIndexInt64);
  FilterIndexTestAccess::InsertRawKey(index_, "malformed", std::string(1, int64_tag) + "abc", 4);
  FilterIndexTestAccess::InsertRawKey(index_, "unknown", std::string(1, static_cast<char>(0xee)) + "zz", 4);

  for (const std::string column : {"malformed", "unknown"}) {
    EXPECT_EQ(Range(column, RangeOp::kGreater, "1"), (std::vector<DocId>{2, 3})) << column;
    EXPECT_EQ(Range(column, RangeOp::kGreaterOrEqual, "1"), (std::vector<DocId>{1, 2, 3})) << column;
    EXPECT_EQ(Range(column, RangeOp::kLess, "3"), (std::vector<DocId>{1, 2})) << column;
    EXPECT_EQ(Range(column, RangeOp::kLessOrEqual, "3"), (std::vector<DocId>{1, 2, 3})) << column;
    EXPECT_EQ(Range(column, RangeOp::kGreater, "0"), (std::vector<DocId>{1, 2, 3})) << column;
    EXPECT_EQ(Range(column, RangeOp::kLess, "zzz"), (std::vector<DocId>{})) << column;
    EXPECT_EQ(Equal(column, "3"), (std::vector<DocId>{3})) << column;
    EXPECT_EQ(Equal(column, "4"), (std::vector<DocId>{})) << column;
  }
}

TEST_F(FilterIndexOrderedTest, EqualityFindsOneNumberUnderEveryStoredType) {
  AddColumn({int8_t{5}, uint8_t{5}, int16_t{5}, uint16_t{5}, int32_t{5}, uint32_t{5}, int64_t{5}, uint64_t{5},
             TimeValue{5}, std::string("5"), 5.0, int64_t{6}, uint64_t{4}, true});
  EXPECT_EQ(Equal("c", "5"), (std::vector<DocId>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}));
  EXPECT_EQ(Equal("c", "1"), (std::vector<DocId>{14}));
}

TEST_F(FilterIndexOrderedTest, EqualityNeverWrapsBetweenTheIntegerDomains) {
  AddColumn({int64_t{-1}, std::numeric_limits<uint64_t>::max(), std::numeric_limits<int64_t>::min(), kTwoTo63});
  EXPECT_EQ(Equal("c", "-1"), (std::vector<DocId>{1}));
  EXPECT_EQ(Equal("c", "18446744073709551615"), (std::vector<DocId>{2}));
  EXPECT_EQ(Equal("c", "-9223372036854775808"), (std::vector<DocId>{3}));
  EXPECT_EQ(Equal("c", "9223372036854775808"), (std::vector<DocId>{4}));
}

TEST_F(FilterIndexOrderedTest, NegativeZeroIsZeroInBothIntegerDomains) {
  const FilterOperands negative_zero = BuildFilterOperands("-0");
  for (const auto& [column, zero, one] :
       {std::tuple<std::string, FilterValue, FilterValue>{"signed", int64_t{0}, int64_t{1}},
        {"unsigned", uint64_t{0}, uint64_t{1}}}) {
    SCOPED_TRACE(column);
    Add(1, {{column, zero}});
    Add(2, {{column, one}});
    EXPECT_EQ(Equal(column, "-0"), (std::vector<DocId>{1}));
    // != keeps what is not equal, so it drops the zero and keeps the one.
    EXPECT_TRUE(FilterValueEquals(zero, negative_zero));
    EXPECT_FALSE(FilterValueEquals(one, negative_zero));
  }
}

TEST_F(FilterIndexOrderedTest, DoubleEqualityComparesTheObjectRepresentation) {
  AddColumn({0.0, -0.0, 1.5});
  EXPECT_EQ(Equal("c", "0.0"), (std::vector<DocId>{1}));
  EXPECT_EQ(Equal("c", "-0.0"), (std::vector<DocId>{2}));

  FilterOperands nan;
  nan.real = DoubleFromBits(kQuietNaNBits);
  EXPECT_TRUE(FilterValueEquals(FilterValue{DoubleFromBits(kQuietNaNBits)}, nan));
  EXPECT_FALSE(FilterValueEquals(FilterValue{DoubleFromBits(kQuietNaNWithPayloadBits)}, nan));
}

TEST_F(FilterIndexOrderedTest, NullAndUninterpretableOperandsEqualNothing) {
  Add(1, {{"c", std::monostate{}}});
  Add(2, {{"c", int64_t{0}}});
  Add(3, {{"c", false}});
  EXPECT_EQ(Equal("c", "abc"), (std::vector<DocId>{}));
  EXPECT_EQ(Equal("c", ""), (std::vector<DocId>{}));
  EXPECT_EQ(Equal("missing", "0"), (std::vector<DocId>{}));
  EXPECT_FALSE(FilterValueEquals(FilterValue{std::monostate{}}, BuildFilterOperands("")));
}

TEST_F(FilterIndexOrderedTest, EqualityOrsIntoTheDestinationAndRefusesANullOne) {
  AddColumn({int64_t{1}, uint64_t{1}, int64_t{2}});
  auto bitmap = MakeEmptyRoaring();
  roaring_bitmap_add(bitmap.get(), 100);
  ASSERT_TRUE(index_.OrEqualBitmapInto("c", "1", bitmap.get()));
  EXPECT_EQ(RoaringToVector(*bitmap), (std::vector<DocId>{1, 2, 100}));

  const auto refused = index_.OrEqualBitmapInto("c", "1", nullptr);
  ASSERT_FALSE(refused);
  EXPECT_EQ(refused.error().code(), mygram::utils::ErrorCode::kInternalError);
}

TEST_F(FilterIndexOrderedTest, RangeOrsIntoTheDestinationAndLeavesItsBitsAlone) {
  AddColumn({int64_t{1}, int64_t{2}, int64_t{3}});
  auto bitmap = MakeEmptyRoaring();
  roaring_bitmap_add(bitmap.get(), 100);
  ASSERT_TRUE(index_.OrRangeBitmapInto("c", RangeOp::kGreater, "1", bitmap.get()));
  EXPECT_EQ(RoaringToVector(*bitmap), (std::vector<DocId>{2, 3, 100}));
  ASSERT_TRUE(index_.OrPresentBitmapInto("c", bitmap.get()));
  EXPECT_EQ(RoaringToVector(*bitmap), (std::vector<DocId>{1, 2, 3, 100}));
}

TEST_F(FilterIndexOrderedTest, UnknownColumnContributesNothing) {
  AddColumn({int64_t{1}});
  EXPECT_EQ(Range("missing", RangeOp::kGreater, "0"), (std::vector<DocId>{}));
  EXPECT_EQ(Present("missing"), (std::vector<DocId>{}));
}

TEST_F(FilterIndexOrderedTest, PresentTracksDocumentsWithAStoredValue) {
  Add(1, {{"c", int64_t{1}}});
  Add(2, {{"c", std::monostate{}}});
  Add(3, {{"c", std::string("x")}});
  Add(4, {{"other", int64_t{1}}});
  EXPECT_EQ(Present("c"), (std::vector<DocId>{1, 3}));

  // NULL to value, value to NULL, value to another value.
  Update(2, {{"c", std::monostate{}}}, {{"c", int64_t{2}}});
  Update(1, {{"c", int64_t{1}}}, {{"c", std::monostate{}}});
  Update(3, {{"c", std::string("x")}}, {{"c", std::string("y")}});
  EXPECT_EQ(Present("c"), (std::vector<DocId>{2, 3}));

  // Column dropped from a document, then added back.
  Update(3, {{"c", std::string("y")}}, {{"other", int64_t{3}}});
  EXPECT_EQ(Present("c"), (std::vector<DocId>{2}));
  Update(3, {{"other", int64_t{3}}}, {{"c", std::string("z")}, {"other", int64_t{3}}});
  EXPECT_EQ(Present("c"), (std::vector<DocId>{2, 3}));
  EXPECT_EQ(Present("other"), (std::vector<DocId>{3, 4}));

  index_.RemoveDocument(2, {{"c", int64_t{2}}});
  index_.RemoveDocument(3, {{"c", std::string("z")}, {"other", int64_t{3}}});
  EXPECT_EQ(Present("c"), (std::vector<DocId>{}));
  EXPECT_EQ(Present("other"), (std::vector<DocId>{4}));
  EXPECT_TRUE(index_.HasColumn("c"));  // doc 1 still holds a NULL there
}

TEST_F(FilterIndexOrderedTest, AllNullColumnHasNoPresentDocuments) {
  Add(1, {{"c", std::monostate{}}});
  Add(2, {{"c", std::monostate{}}});
  EXPECT_TRUE(index_.HasColumn("c"));
  EXPECT_EQ(Present("c"), (std::vector<DocId>{}));
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, ""), (std::vector<DocId>{}));
}

TEST_F(FilterIndexOrderedTest, PresentSpansContainerBoundaries) {
  for (DocId doc_id = 1; doc_id <= 5000; ++doc_id) {
    Add(doc_id, {{"c", int64_t{doc_id % 3}}});
  }
  Add(70000, {{"c", int64_t{1}}});
  EXPECT_EQ(Present("c").size(), 5001U);
  EXPECT_EQ(Range("c", RangeOp::kGreaterOrEqual, "1").size(), 3334U + 1U);
  for (DocId doc_id = 1; doc_id <= 5000; ++doc_id) {
    index_.RemoveDocument(doc_id, {{"c", int64_t{doc_id % 3}}});
  }
  EXPECT_EQ(Present("c"), (std::vector<DocId>{70000}));
}

TEST_F(FilterIndexOrderedTest, FacetTiesFollowAscendingValues) {
  const auto expect_order = [this](const std::string& column, const std::vector<FilterValue>& expected) {
    SCOPED_TRACE(column);
    std::vector<std::string> keys;
    for (const auto& value : expected) {
      keys.push_back(FilterIndex::SerializeFilterValue(value));
    }
    const auto counts = index_.GetColumnValueCounts(column);
    std::vector<std::string> actual;
    for (const auto& entry : counts) {
      actual.push_back(entry.first);
    }
    EXPECT_EQ(actual, keys);

    auto all = MakeEmptyRoaring();
    roaring_bitmap_add_range(all.get(), 1, 1000);
    EXPECT_EQ(index_.GetColumnValueCountsFiltered(column, all.get()), counts);
  };
  // Keys are little-endian, so the bytes of 256 come before those of 1, and those of -1 last.
  const std::vector<std::pair<std::string, std::vector<FilterValue>>> columns{
      {"int16", {int16_t{-1}, int16_t{1}, int16_t{256}}},
      {"time", {TimeValue{-3600}, TimeValue{1}, TimeValue{256}}},
      {"double", {-2.0, 0.5, 256.0}},
      {"string", {std::string("a"), std::string("b"), std::string("ba")}},
      // Integers of one column stored under several types compare by value.
      {"mixed", {int64_t{-5}, int32_t{1}, uint8_t{2}, int64_t{3}, uint64_t{UINT64_MAX}}},
  };
  DocId doc_id = 1;
  for (const auto& [column, values] : columns) {
    for (auto value = values.rbegin(); value != values.rend(); ++value) {
      Add(doc_id++, {{column, *value}});
    }
  }
  for (const auto& [column, values] : columns) {
    expect_order(column, values);
  }

  // The count still comes first.
  Add(doc_id++, {{"int16", int16_t{256}}});
  expect_order("int16", {int16_t{256}, int16_t{-1}, int16_t{1}});
}

TEST(FilterOperandsTest, ConvertsTheLiteralOncePerComparisonClass) {
  const FilterOperands number = BuildFilterOperands("42");
  EXPECT_EQ(number.text, "42");
  EXPECT_EQ(number.signed_integer, std::optional<int64_t>{42});
  EXPECT_EQ(number.unsigned_integer, std::optional<uint64_t>{42});
  EXPECT_EQ(number.real, std::optional<double>{42.0});
  EXPECT_FALSE(number.boolean.has_value());

  const FilterOperands negative = BuildFilterOperands("-1");
  EXPECT_EQ(negative.signed_integer, std::optional<int64_t>{-1});
  EXPECT_FALSE(negative.unsigned_integer.has_value());

  const FilterOperands boolean = BuildFilterOperands("1");
  EXPECT_EQ(boolean.boolean, std::optional<bool>{true});

  const FilterOperands text = BuildFilterOperands("abc");
  EXPECT_FALSE(text.signed_integer.has_value());
  EXPECT_FALSE(text.unsigned_integer.has_value());
  EXPECT_FALSE(text.real.has_value());
  EXPECT_FALSE(text.boolean.has_value());
}

}  // namespace
}  // namespace mygramdb::storage
