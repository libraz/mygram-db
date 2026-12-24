/**
 * @file query_parser_paging_test.cpp
 * @brief Tests of the LIMIT and OFFSET clauses
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "query/query_parser.h"

using namespace mygramdb::query;
using namespace mygram::utils;

/**
 * @brief Test SEARCH with LIMIT
 */
TEST(QueryParserTest, SearchWithLimit) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 50");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_EQ(query->limit, 50);
  EXPECT_EQ(query->offset, 0);
}

/**
 * @brief Test SEARCH with OFFSET
 */
TEST(QueryParserTest, SearchWithOffset) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello OFFSET 100");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->limit, 100);
  EXPECT_EQ(query->offset, 100);
}

/**
 * @brief Test SEARCH with LIMIT and OFFSET
 */
TEST(QueryParserTest, SearchWithLimitAndOffset) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 50 OFFSET 200");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->limit, 50);
  EXPECT_EQ(query->offset, 200);
}

/**
 * @brief Test SEARCH with maximum LIMIT
 */
TEST(QueryParserTest, SearchWithMaxLimit) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 1000");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->limit, 1000);
}

/**
 * @brief Test SEARCH exceeding maximum LIMIT
 */
TEST(QueryParserTest, SearchExceedMaxLimit) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 1001");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("maximum"), std::string::npos);
}

TEST(QueryParserTest, SearchExceedsDefaultQueryLengthLimit) {
  QueryParser parser;
  std::string long_term(200, 'a');
  auto query = parser.Parse("SEARCH articles " + long_term);

  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryTooLong);
  EXPECT_NE(query.error().message().find("exceeds"), std::string::npos);
}

TEST(QueryParserTest, SearchAllowsCustomQueryLengthLimit) {
  QueryParser parser;
  parser.SetMaxQueryLength(256);

  std::string long_term(200, 'a');
  auto query = parser.Parse("SEARCH articles " + long_term);

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
}

/**
 * @brief Test invalid LIMIT value
 */
TEST(QueryParserTest, InvalidLimitValue) {
  QueryParser parser;

  auto query1 = parser.Parse("SEARCH articles hello LIMIT abc");
  EXPECT_FALSE(query1);

  auto query2 = parser.Parse("SEARCH articles hello LIMIT 0");
  EXPECT_FALSE(query2);

  auto query3 = parser.Parse("SEARCH articles hello LIMIT -10");
  EXPECT_FALSE(query3);
}

/**
 * @brief Test invalid OFFSET value
 */
TEST(QueryParserTest, InvalidOffsetValue) {
  QueryParser parser;

  auto query1 = parser.Parse("SEARCH articles hello OFFSET abc");
  EXPECT_FALSE(query1);

  auto query2 = parser.Parse("SEARCH articles hello OFFSET -10");
  EXPECT_FALSE(query2);
}

/**
 * @brief Test missing LIMIT value
 */
TEST(QueryParserTest, MissingLimitValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT");

  EXPECT_FALSE(query);
}

/**
 * @brief Test missing OFFSET value
 */
TEST(QueryParserTest, MissingOffsetValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello OFFSET");

  EXPECT_FALSE(query);
}

/**
 * @brief Test large OFFSET value
 */
TEST(QueryParserTest, LargeOffsetValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello OFFSET 1000000");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->offset, 1000000);
}

/**
 * @brief Test SEARCH with NOT, FILTER, LIMIT, and OFFSET
 */
TEST(QueryParserTest, SearchWithNotFilterLimitOffset) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello NOT world FILTER status = 1 LIMIT 50 OFFSET 100");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "world");
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->limit, 50);
  EXPECT_EQ(query->offset, 100);
}

/**
 * @brief Test COUNT with LIMIT (unsupported)
 */
TEST(QueryParserTest, CountWithLimitStillUnsupported) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello NOT world LIMIT 50");

  EXPECT_FALSE(query);
}

// LIMIT offset,count Tests
/**
 * @brief Test LIMIT with offset,count format
 */
TEST(QueryParserTest, LimitWithOffsetCountFormat) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 10,50");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->offset, 10);
  EXPECT_EQ(query->limit, 50);
  EXPECT_TRUE(query->offset_explicit);
  EXPECT_TRUE(query->limit_explicit);
}

/**
 * @brief Test LIMIT 0,100 (offset 0)
 */
TEST(QueryParserTest, LimitWithZeroOffset) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 0,100");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->offset, 0);
  EXPECT_EQ(query->limit, 100);
}

/**
 * @brief Test LIMIT 100,1000 (maximum)
 */
TEST(QueryParserTest, LimitWithLargeOffsetAndMax) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 100,1000");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->offset, 100);
  EXPECT_EQ(query->limit, 1000);
}

/**
 * @brief Test LIMIT with invalid offset,count (negative offset)
 */
TEST(QueryParserTest, LimitWithNegativeOffset) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT -10,50");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("offset must be non-negative"), std::string::npos);
}

/**
 * @brief Test LIMIT with invalid offset,count (zero count)
 */
TEST(QueryParserTest, LimitWithZeroCount) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 10,0");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("count must be positive"), std::string::npos);
}

/**
 * @brief Test LIMIT with invalid offset,count format
 */
TEST(QueryParserTest, LimitWithInvalidOffsetCountFormat) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT abc,def");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Invalid LIMIT offset,count format"), std::string::npos);
}

/**
 * @brief Test LIMIT offset,count exceeding maximum
 */
TEST(QueryParserTest, LimitOffsetCountExceedingMax) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 10,1001");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("maximum"), std::string::npos);
}

/**
 * @brief Test LIMIT offset,count with SORT
 */
TEST(QueryParserTest, LimitOffsetCountWithSort) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at DESC LIMIT 50,100");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->offset, 50);
  EXPECT_EQ(query->limit, 100);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "created_at");
}

// =============================================================================
// LIMIT/OFFSET Boundary Value Tests
// =============================================================================

/**
 * @test LIMIT with zero should be rejected
 *
 * LIMIT 0 is invalid - requesting 0 results doesn't make sense.
 */
TEST(QueryParserTest, LimitZeroRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 0");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("positive"), std::string::npos);
}

/**
 * @test LIMIT with negative value should be rejected
 */
TEST(QueryParserTest, LimitNegativeRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT -1");
  EXPECT_FALSE(query);
  // Parser returns error for invalid LIMIT value
}

/**
 * @test OFFSET with negative value should be rejected
 */
TEST(QueryParserTest, OffsetNegativeRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET -1");
  EXPECT_FALSE(query);
  // Parser returns error for negative OFFSET
}

/**
 * @test OFFSET with zero should be accepted
 *
 * OFFSET 0 is valid and equivalent to no offset.
 */
TEST(QueryParserTest, OffsetZeroAccepted) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET 0");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 0);
}

/**
 * @test Large OFFSET should be accepted
 *
 * Large offsets are valid, though may return empty results.
 */
TEST(QueryParserTest, LargOffsetAccepted) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET 1000000");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 1000000);
}

/**
 * @test LIMIT offset,count format - both valid
 */
TEST(QueryParserTest, LimitOffsetCountFormatValid) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 10,50");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 10);
  EXPECT_EQ(query->limit, 50);
  EXPECT_TRUE(query->offset_explicit);
  EXPECT_TRUE(query->limit_explicit);
}

/**
 * @test LIMIT offset,count format - zero offset valid
 */
TEST(QueryParserTest, LimitOffsetCountFormatZeroOffset) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 0,100");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 0);
  EXPECT_EQ(query->limit, 100);
}

/**
 * @test LIMIT offset,count format - zero count rejected
 */
TEST(QueryParserTest, LimitOffsetCountFormatZeroCount) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 10,0");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("positive"), std::string::npos);
}

/**
 * @test LIMIT offset,count format - negative offset rejected
 */
TEST(QueryParserTest, LimitOffsetCountFormatNegativeOffset) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT -10,50");
  EXPECT_FALSE(query);
  // Invalid format or negative offset
}

/**
 * @test LIMIT offset,count format - count exceeds maximum
 */
TEST(QueryParserTest, LimitOffsetCountFormatExceedsMax) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 10,1001");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("maximum"), std::string::npos);
}

/**
 * @test LIMIT without value should be rejected
 */
TEST(QueryParserTest, LimitWithoutValueRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("requires"), std::string::npos);
}

/**
 * @test OFFSET without value should be rejected
 */
TEST(QueryParserTest, OffsetWithoutValueRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("requires"), std::string::npos);
}

/**
 * @test LIMIT with non-numeric value should be rejected
 */
TEST(QueryParserTest, LimitNonNumericRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT abc");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Invalid LIMIT"), std::string::npos);
}

/**
 * @test OFFSET with non-numeric value should be rejected
 */
TEST(QueryParserTest, OffsetNonNumericRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET xyz");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Invalid OFFSET"), std::string::npos);
}

/**
 * @test LIMIT 1 is minimum valid value
 */
TEST(QueryParserTest, LimitOneAccepted) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 1");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->limit, 1);
}

/**
 * @test LIMIT at maximum (1000) is accepted
 */
TEST(QueryParserTest, LimitMaxAccepted) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 1000");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->limit, 1000);
}

/**
 * @test LIMIT just above maximum (1001) is rejected
 */
TEST(QueryParserTest, LimitJustAboveMaxRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 1001");
  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("maximum"), std::string::npos);
}

/**
 * @test OFFSET order - OFFSET before LIMIT should work
 */
TEST(QueryParserTest, OffsetBeforeLimitAccepted) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET 20 LIMIT 10");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 20);
  EXPECT_EQ(query->limit, 10);
}

/**
 * @test Duplicate LIMIT should be rejected
 */
TEST(QueryParserTest, DuplicateLimitRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 50 LIMIT 100");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidLimit);
  EXPECT_NE(query.error().message().find("more than once"), std::string::npos);
}

/**
 * @test Duplicate OFFSET should be rejected
 */
TEST(QueryParserTest, DuplicateOffsetRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET 10 OFFSET 20");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidOffset);
  EXPECT_NE(query.error().message().find("more than once"), std::string::npos);
}

TEST(QueryParserTest, LimitOffsetCountWithExplicitOffsetRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 10,50 OFFSET 20");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidOffset);
  EXPECT_NE(query.error().message().find("more than once"), std::string::npos);
}

TEST(QueryParserTest, ExplicitOffsetWithLimitOffsetCountRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET 20 LIMIT 10,50");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidOffset);
  EXPECT_NE(query.error().message().find("more than once"), std::string::npos);
}

/**
 * @test Very large OFFSET that could overflow 32-bit integer
 */
TEST(QueryParserTest, OverflowOffsetHandled) {
  QueryParser parser;

  // std::stoi will throw for overflow values
  auto query = parser.Parse("SEARCH articles hello OFFSET 9999999999");
  EXPECT_FALSE(query);
  // Should return error for invalid value, not crash
}

/**
 * @test Very large LIMIT that could overflow 32-bit integer
 */
TEST(QueryParserTest, OverflowLimitHandled) {
  QueryParser parser;

  // std::stoi will throw for overflow values
  auto query = parser.Parse("SEARCH articles hello LIMIT 9999999999");
  EXPECT_FALSE(query);
  // Should return error for invalid value, not crash
}

/**
 * @test LIMIT with floating point value is rejected
 *
 * std::from_chars requires the entire string to be a valid integer.
 * "10.5" is not a valid uint32_t, so it is rejected with an error.
 */
TEST(QueryParserTest, LimitFloatingPointRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello LIMIT 10.5");
  EXPECT_FALSE(query);  // Rejected: not a valid integer
}

/**
 * @test OFFSET with floating point value is rejected
 *
 * std::from_chars requires the entire string to be a valid integer.
 * "10.5" is not a valid uint32_t, so it is rejected with an error.
 */
TEST(QueryParserTest, OffsetFloatingPointRejected) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET 10.5");
  EXPECT_FALSE(query);  // Rejected: not a valid integer
}

/**
 * @test Combined large OFFSET and LIMIT within bounds
 */
TEST(QueryParserTest, LargeOffsetWithMaxLimit) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello OFFSET 100000 LIMIT 1000");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 100000);
  EXPECT_EQ(query->limit, 1000);
}

TEST(QueryParserTest, FilterColumnNameAtLimit) {
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // Disable query length limit for this test
  std::string column_at_limit(128, 'x');
  auto query = parser.Parse("SEARCH articles hello FILTER " + column_at_limit + " = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, column_at_limit);
  EXPECT_EQ(query->filters[0].value, "1");
}

TEST(QueryParserTest, FilterValueAtLimit) {
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // Disable query length limit for this test
  std::string value_at_limit(1024, 'y');
  auto query = parser.Parse("SEARCH articles hello FILTER status = " + value_at_limit);

  ASSERT_TRUE(query);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
  EXPECT_EQ(query->filters[0].value, value_at_limit);
}

// ============================================================================
// LIMIT/OFFSET boundary tests
// ============================================================================

/**
 * @brief Test LIMIT with value at INT_MAX+1 (2147483648) — should be valid
 */
TEST(QueryParserTest, LimitAboveIntMax) {
  QueryParser parser;
  // 2147483648 exceeds INT_MAX but fits in uint32_t; however it exceeds kMaxLimit (1000)
  // so the query should be parsed but fail validation
  auto query = parser.Parse("SEARCH articles hello LIMIT 2147483648");
  // The LIMIT value exceeds kMaxLimit (1000), so it should fail
  EXPECT_FALSE(query);
}

/**
 * @brief Test LIMIT with negative value — should fail
 */
TEST(QueryParserTest, LimitNegativeValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT -1");
  EXPECT_FALSE(query);
}

/**
 * @brief Test LIMIT 0 — should fail
 */
TEST(QueryParserTest, LimitZero) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 0");
  EXPECT_FALSE(query);
}

/**
 * @brief Test OFFSET with very large value — should be handled
 */
TEST(QueryParserTest, OffsetVeryLargeValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello OFFSET 4294967295");  // UINT32_MAX
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 4294967295U);
}

/**
 * @brief Test OFFSET with value exceeding uint32_t — should fail
 */
TEST(QueryParserTest, OffsetExceedsUint32Max) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello OFFSET 4294967296");  // UINT32_MAX + 1
  EXPECT_FALSE(query);
}

/**
 * @brief Test OFFSET with negative value — should fail
 */
TEST(QueryParserTest, OffsetNegativeValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello OFFSET -10");
  EXPECT_FALSE(query);
}

/**
 * @brief Test LIMIT with comma format and large values
 */
TEST(QueryParserTest, LimitCommaFormatLargeOffset) {
  QueryParser parser;
  // Large offset with small count — offset exceeds kMaxLimit only applies to count/limit
  auto query = parser.Parse("SEARCH articles hello LIMIT 100000,10");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->offset, 100000U);
  EXPECT_EQ(query->limit, 10U);
}

/**
 * @brief Test LIMIT comma format with negative offset — should fail
 */
TEST(QueryParserTest, LimitCommaFormatNegativeOffset) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT -1,10");
  EXPECT_FALSE(query);
}
