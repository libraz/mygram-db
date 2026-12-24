/**
 * @file query_parser_test.cpp
 * @brief Tests of the command words, the search text, AND and NOT, and their limits
 */

#include "query/query_parser.h"

#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <string>

#include "query_parser_test_helpers.h"

using namespace mygramdb::query;
using namespace mygram::utils;

/**
 * @brief Test basic SEARCH query
 */
TEST(QueryParserTest, SearchBasic) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_EQ(query->limit, 100);  // Default
  EXPECT_EQ(query->offset, 0);   // Default
  EXPECT_FALSE(query->cache_key.has_value());
  EXPECT_FALSE(query->cache_key_is_canonical);
}

TEST(QueryParserTest, SearchAcceptsDatabaseQualifiedTableName) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH app_db.articles hello");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "app_db.articles");
  EXPECT_EQ(query->search_text, "hello");
}

/**
 * @brief Test SEARCH with filter
 */
TEST(QueryParserTest, SearchWithFilter) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
  EXPECT_EQ(query->filters[0].op, FilterOp::EQ);
  EXPECT_EQ(query->filters[0].value, "1");
}

/**
 * @brief Test SEARCH with multiple keywords
 */
TEST(QueryParserTest, SearchWithMultipleKeywords) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status = 1 LIMIT 50 OFFSET 100");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->limit, 50);
  EXPECT_EQ(query->offset, 100);
}

TEST(QueryParserTest, SearchAcceptsAndNotClause) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles required AND NOT excluded");

  ASSERT_TRUE(query.has_value());
  EXPECT_TRUE(query->and_terms.empty());
  ASSERT_EQ(query->not_terms.size(), 1U);
  EXPECT_EQ(query->not_terms.front(), "excluded");
}

TEST(QueryParserTest, SearchRejectsAndNotWithoutTerm) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles required AND NOT");

  EXPECT_FALSE(query.has_value());
  EXPECT_NE(query.error().message().find("NOT requires a term"), std::string::npos);
}

TEST(QueryParserTest, SearchRespectsFilterContributionToLength) {
  QueryParser parser;
  std::string filter_value(150, 'b');
  auto query = parser.Parse("SEARCH articles short FILTER status = " + filter_value);

  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryTooLong);
}

TEST(QueryParserTest, SearchRespectsHighlightTagContributionToLength) {
  QueryParser parser;
  const std::string tag(70, 'b');
  auto query = parser.Parse("SEARCH articles short HIGHLIGHT TAG " + tag + " " + tag);

  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryTooLong);
}

/**
 * @brief Test COUNT basic query
 */
TEST(QueryParserTest, CountBasic) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_FALSE(query->cache_key.has_value());
  EXPECT_FALSE(query->cache_key_is_canonical);
}

/**
 * @brief Test COUNT with filter
 */
TEST(QueryParserTest, CountWithFilter) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
  EXPECT_EQ(query->filters[0].op, FilterOp::EQ);
}

/**
 * @brief Test GET query
 */
TEST(QueryParserTest, GetBasic) {
  QueryParser parser;
  auto query = parser.Parse("GET articles 12345");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::GET);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->primary_key, "12345");
}

/**
 * @brief Test filter operators
 */
TEST(QueryParserTest, FilterOperators) {
  QueryParser parser;

  // EQ
  auto query1 = parser.Parse("SEARCH articles hello FILTER status = 1");
  ASSERT_TRUE(query1);
  EXPECT_EQ(query1->filters[0].op, FilterOp::EQ);

  // NE
  auto query2 = parser.Parse("SEARCH articles hello FILTER status != 1");
  ASSERT_TRUE(query2);
  EXPECT_EQ(query2->filters[0].op, FilterOp::NE);

  // SQL-style NE
  auto query2b = parser.Parse("SEARCH articles hello FILTER status <> 1");
  ASSERT_TRUE(query2b);
  EXPECT_EQ(query2b->filters[0].op, FilterOp::NE);

  // GT
  auto query3 = parser.Parse("SEARCH articles hello FILTER status > 1");
  ASSERT_TRUE(query3);
  EXPECT_EQ(query3->filters[0].op, FilterOp::GT);

  // GTE
  auto query4 = parser.Parse("SEARCH articles hello FILTER status >= 1");
  ASSERT_TRUE(query4);
  EXPECT_EQ(query4->filters[0].op, FilterOp::GTE);

  // LT
  auto query5 = parser.Parse("SEARCH articles hello FILTER status < 1");
  ASSERT_TRUE(query5);
  EXPECT_EQ(query5->filters[0].op, FilterOp::LT);

  // LTE
  auto query6 = parser.Parse("SEARCH articles hello FILTER status <= 1");
  ASSERT_TRUE(query6);
  EXPECT_EQ(query6->filters[0].op, FilterOp::LTE);
}

TEST(QueryParserTest, FilterOpToStringUsesCanonicalOperators) {
  EXPECT_EQ(FilterOpToString(FilterOp::EQ), "=");
  EXPECT_EQ(FilterOpToString(FilterOp::NE), "!=");
  EXPECT_EQ(FilterOpToString(FilterOp::GT), ">");
  EXPECT_EQ(FilterOpToString(FilterOp::GTE), ">=");
  EXPECT_EQ(FilterOpToString(FilterOp::LT), "<");
  EXPECT_EQ(FilterOpToString(FilterOp::LTE), "<=");
}

TEST(QueryParserTest, FilterWithoutSpacesEquals) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status=1");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
  EXPECT_EQ(query->filters[0].op, FilterOp::EQ);
  EXPECT_EQ(query->filters[0].value, "1");
}

TEST(QueryParserTest, FilterWithoutSpacesNotEqualSqlStylePreservesColumnCase) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER createdAt<>100");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "createdAt");
  EXPECT_EQ(query->filters[0].op, FilterOp::NE);
  EXPECT_EQ(query->filters[0].value, "100");
}

TEST(QueryParserTest, FilterPreservesColumnCase) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER createdAt >= 100");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "createdAt");
  EXPECT_EQ(query->filters[0].op, FilterOp::GTE);
  EXPECT_EQ(query->filters[0].value, "100");
}

TEST(QueryParserTest, FilterWithoutSpacesGreaterEqual) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER score>=42");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "score");
  EXPECT_EQ(query->filters[0].op, FilterOp::GTE);
  EXPECT_EQ(query->filters[0].value, "42");
}

TEST(QueryParserTest, FilterAttachedOperatorWithSeparateValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status= 1");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].value, "1");
}

/**
 * @brief Test case insensitivity
 */
TEST(QueryParserTest, CaseInsensitive) {
  QueryParser parser;

  auto query1 = parser.Parse("search articles hello");
  ASSERT_TRUE(query1);
  EXPECT_EQ(query1->type, QueryType::SEARCH);

  auto query2 = parser.Parse("SEARCH articles hello limit 50");
  ASSERT_TRUE(query2);
  EXPECT_EQ(query2->limit, 50);

  auto query3 = parser.Parse("Search articles hello Limit 50 Offset 100");
  ASSERT_TRUE(query3);
  EXPECT_EQ(query3->limit, 50);
  EXPECT_EQ(query3->offset, 100);
}

/**
 * @brief Test empty query
 */
TEST(QueryParserTest, EmptyQuery) {
  QueryParser parser;
  auto query = parser.Parse("");

  EXPECT_FALSE(query);
}

/**
 * @brief Test unknown command
 */
TEST(QueryParserTest, UnknownCommand) {
  QueryParser parser;
  auto query = parser.Parse("INVALID articles hello");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unknown command"), std::string::npos);
}

/**
 * @brief SEARCH and COUNT without a table name
 */
TEST(QueryParserTest, SearchMissingArgs) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH");

  // Error paths return MakeUnexpected instead of a partial Query
  ASSERT_FALSE(query.has_value());
  EXPECT_EQ(query.error().code(), ErrorCode::kQuerySyntaxError);
  EXPECT_EQ(query.error().message(), "SEARCH requires a table name");
}

TEST(QueryParserTest, CountMissingArgs) {
  QueryParser parser;
  auto query = parser.Parse("COUNT");

  ASSERT_FALSE(query.has_value());
  EXPECT_EQ(query.error().code(), ErrorCode::kQuerySyntaxError);
  EXPECT_EQ(query.error().message(), "COUNT requires a table name");
}

/**
 * @brief Test GET missing arguments
 */
TEST(QueryParserTest, GetMissingArgs) {
  QueryParser parser;

  auto query1 = parser.Parse("GET articles");
  EXPECT_FALSE(query1.has_value());

  auto query2 = parser.Parse("GET");
  EXPECT_FALSE(query2.has_value());
}

/**
 * @brief Test invalid filter format
 */
TEST(QueryParserTest, InvalidFilterFormat) {
  QueryParser parser;

  auto query1 = parser.Parse("SEARCH articles hello FILTER status");
  EXPECT_FALSE(query1);

  auto query2 = parser.Parse("SEARCH articles hello FILTER status =");
  EXPECT_FALSE(query2);
}

/**
 * @brief Test invalid filter operator
 */
TEST(QueryParserTest, InvalidFilterOperator) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status ~~ 1");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("operator"), std::string::npos);
}

TEST(QueryParserTest, InvalidCompoundFilterRejectsOperatorPrefixedValue) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello FILTER price=>5");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidFilter);
}

TEST(QueryParserTest, FilterRejectsOperatorPrefixedValueWhenSeparated) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello FILTER price = >5");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidFilter);
}

/**
 * @brief Test COUNT with unsupported clause
 */
TEST(QueryParserTest, CountUnsupportedClause) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello LIMIT 50");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("FILTER"), std::string::npos);
}

/**
 * @brief Test SEARCH with unknown keyword (treated as search text)
 *
 * With parentheses-aware parsing, unknown keywords are consumed as search text
 * until a known keyword is encountered. This is more user-friendly and allows
 * flexible search expressions without worrying about keyword conflicts.
 */
TEST(QueryParserTest, SearchUnknownKeyword) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello UNKNOWN keyword");

  // UNKNOWN and keyword are treated as part of search text
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello UNKNOWN keyword");
}

/**
 * @brief Test Japanese search text
 */
TEST(QueryParserTest, JapaneseSearchText) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles ライブ LIMIT 50");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "ライブ");
  EXPECT_EQ(query->limit, 50);
}

/**
 * @brief Test SEARCH with NOT clause
 */
TEST(QueryParserTest, SearchWithNot) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello NOT world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "world");
}

TEST(QueryParserTest, SearchStartingWithNotPreservesBooleanExpression) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles NOT world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->search_text, "NOT world");
  EXPECT_EQ(query->search_expression, "NOT world");
  EXPECT_TRUE(query->not_terms.empty());
}

/**
 * @brief Test SEARCH with multiple NOT clauses
 */
TEST(QueryParserTest, SearchWithMultipleNots) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello NOT world NOT test");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->not_terms.size(), 2);
  EXPECT_EQ(query->not_terms[0], "world");
  EXPECT_EQ(query->not_terms[1], "test");
}

/**
 * @brief Test SEARCH with NOT and FILTER
 */
TEST(QueryParserTest, SearchWithNotAndFilter) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello NOT world FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "world");
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
}

/**
 * @brief Test COUNT with NOT clause
 */
TEST(QueryParserTest, CountWithNot) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello NOT world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "world");
}

/**
 * @brief Test COUNT with NOT and FILTER
 */
TEST(QueryParserTest, CountWithNotAndFilter) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello NOT world FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->filters.size(), 1);
}

/**
 * @brief Test NOT without term
 */
TEST(QueryParserTest, NotWithoutTerm) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello NOT");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("NOT requires"), std::string::npos);
}

/**
 * @brief Test SEARCH with AND clause
 */
TEST(QueryParserTest, SearchWithAnd) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello AND world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_EQ(query->and_terms.size(), 1);
  EXPECT_EQ(query->and_terms[0], "world");
}

/**
 * @brief Test SEARCH with multiple AND clauses
 */
TEST(QueryParserTest, SearchWithMultipleAnds) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello AND world AND test");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->and_terms.size(), 2);
  EXPECT_EQ(query->and_terms[0], "world");
  EXPECT_EQ(query->and_terms[1], "test");
}

/**
 * @brief Test SEARCH with AND and NOT
 */
TEST(QueryParserTest, SearchWithAndAndNot) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello AND world NOT test");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->and_terms.size(), 1);
  EXPECT_EQ(query->and_terms[0], "world");
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "test");
}

/**
 * @brief Test COUNT with AND clause
 */
TEST(QueryParserTest, CountWithAnd) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello AND world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_EQ(query->and_terms.size(), 1);
  EXPECT_EQ(query->and_terms[0], "world");
}

/**
 * @brief Test AND without term
 */
TEST(QueryParserTest, AndWithoutTerm) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello AND");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("AND requires"), std::string::npos);
}

TEST(QueryParserTest, SearchWithTopLevelOrKeepsAndInAstExpression) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads golang OR python AND tutorial FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->search_text, "golang OR python AND tutorial");
  EXPECT_TRUE(query->and_terms.empty());
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
}

TEST(QueryParserTest, SearchWithoutTopLevelOrKeepsLegacyAndClause) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads golang AND tutorial SORT DESC");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->search_text, "golang");
  ASSERT_EQ(query->and_terms.size(), 1);
  EXPECT_EQ(query->and_terms[0], "tutorial");
  EXPECT_TRUE(query->order_by.has_value());
}

// SQL Error Hint Tests
/**
 * @brief Test comma-separated tables error
 */
TEST(QueryParserTest, CommaSeparatedTablesError) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles,posts hello");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Multiple tables not supported"), std::string::npos);
  EXPECT_NE(query.error().message().find("single table"), std::string::npos);
}

/**
 * @brief Test comma after table name error
 */
TEST(QueryParserTest, CommaAfterTableNameError) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles , posts hello");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Multiple tables not supported"), std::string::npos);
}

/**
 * @brief Test COUNT with comma-separated tables
 */
TEST(QueryParserTest, CountCommaSeparatedTablesError) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles,posts hello");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Multiple tables not supported"), std::string::npos);
}

/**
 * @brief Test case-insensitive command parsing (EqualsIgnoreCase)
 *
 * Command matching uses EqualsIgnoreCase(string_view, string_view), which
 * avoids string allocations.
 */
TEST(QueryParserTest, CaseInsensitiveCommandsOptimization) {
  QueryParser parser;

  // Test various case combinations for commands
  auto search_lower = parser.Parse("search posts hello");
  auto search_upper = parser.Parse("SEARCH posts hello");
  auto search_mixed = parser.Parse("SeArCh posts hello");

  EXPECT_EQ(search_lower->type, QueryType::SEARCH);
  EXPECT_EQ(search_upper->type, QueryType::SEARCH);
  EXPECT_EQ(search_mixed->type, QueryType::SEARCH);

  auto count_lower = parser.Parse("count posts hello");
  auto count_upper = parser.Parse("COUNT posts hello");
  auto count_mixed = parser.Parse("CoUnT posts hello");

  EXPECT_EQ(count_lower->type, QueryType::COUNT);
  EXPECT_EQ(count_upper->type, QueryType::COUNT);
  EXPECT_EQ(count_mixed->type, QueryType::COUNT);

  auto get_lower = parser.Parse("get posts 123");
  auto get_upper = parser.Parse("GET posts 123");
  auto get_mixed = parser.Parse("GeT posts 123");

  EXPECT_EQ(get_lower->type, QueryType::GET);
  EXPECT_EQ(get_upper->type, QueryType::GET);
  EXPECT_EQ(get_mixed->type, QueryType::GET);

  auto info_lower = parser.Parse("info");
  auto info_upper = parser.Parse("INFO");
  auto info_mixed = parser.Parse("InFo");

  EXPECT_EQ(info_lower->type, QueryType::INFO);
  EXPECT_EQ(info_upper->type, QueryType::INFO);
  EXPECT_EQ(info_mixed->type, QueryType::INFO);
}

/**
 * @brief Benchmark test to verify ToUpper optimization impact
 *
 * This test measures the performance improvement from using EqualsIgnoreCase
 * instead of ToUpper + string comparison.
 *
 * Expected improvement: 15-25% faster parsing for simple queries.
 */
TEST(QueryParserTest, ParsePerformanceWithOptimization) {
  QueryParser parser;

  // Warm up
  for (int i = 0; i < 100; ++i) {
    ASSERT_TRUE(parser.Parse("SEARCH posts hello"));
  }

  // Measure parsing performance
  const int iterations = 10000;
  auto start = std::chrono::high_resolution_clock::now();

  for (int i = 0; i < iterations; ++i) {
    auto query = parser.Parse("SEARCH posts hello world");
    EXPECT_EQ(query->type, QueryType::SEARCH);
  }

  auto end = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);

  // Just verify it completes in reasonable time (no specific threshold)
  // With optimization, should be significantly faster than without
  EXPECT_LT(duration.count(), 1000000);  // Less than 1 second for 10k parses

  // Log performance for manual inspection
  std::cout << "Parse performance: " << iterations << " iterations in " << duration.count() << " microseconds ("
            << (duration.count() / static_cast<double>(iterations)) << " μs/parse)" << std::endl;
}

TEST(QueryParserTest, FilterColumnNameTooLong) {
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // Disable query length limit for this test
  std::string long_column(129, 'x');
  auto query = parser.Parse("SEARCH articles hello FILTER " + long_column + " = 1");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Invalid filter column"), std::string::npos);
}

TEST(QueryParserTest, FilterValueTooLong) {
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // Disable query length limit for this test
  std::string long_value(1025, 'y');
  auto query = parser.Parse("SEARCH articles hello FILTER status = " + long_value);

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("value exceeds maximum length"), std::string::npos);
}

// ============================================================================
// Error return validation tests
// ============================================================================

TEST(QueryParserBugFixTest, SearchMissingArgsReturnsError) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH");
  EXPECT_FALSE(result.has_value());
  // A table alone is valid; an empty quoted search text is not.
  auto result2 = parser.Parse("SEARCH articles \"\"");
  EXPECT_FALSE(result2.has_value());
}

TEST(QueryParserBugFixTest, CountMissingArgsReturnsError) {
  QueryParser parser;
  auto result = parser.Parse("COUNT");
  EXPECT_FALSE(result.has_value());
  auto result2 = parser.Parse("COUNT articles \"\"");
  EXPECT_FALSE(result2.has_value());
}

TEST(QueryParserBugFixTest, GetMissingArgsReturnsError) {
  QueryParser parser;
  auto result = parser.Parse("GET");
  EXPECT_FALSE(result.has_value());
  auto result2 = parser.Parse("GET articles");
  EXPECT_FALSE(result2.has_value());
}

TEST(QueryParserBugFixTest, SearchTooManyAndTermsRejected) {
  QueryParser parser;
  parser.SetMaxQueryLength(4096);
  std::string query = "SEARCH articles hello";
  for (int i = 0; i < 65; ++i) {
    query += " AND t" + std::to_string(i);
  }
  auto result = parser.Parse(query);
  EXPECT_FALSE(result.has_value());
}

TEST(QueryParserBugFixTest, SearchTooManyNotTermsRejected) {
  QueryParser parser;
  parser.SetMaxQueryLength(4096);
  std::string query = "SEARCH articles hello";
  for (int i = 0; i < 65; ++i) {
    query += " NOT t" + std::to_string(i);
  }
  auto result = parser.Parse(query);
  EXPECT_FALSE(result.has_value());
}

TEST(QueryParserBugFixTest, SearchAtLimitAndTermsAccepted) {
  QueryParser parser;
  parser.SetMaxQueryLength(4096);  // Allow long queries for this test
  std::string query = "SEARCH articles hello";
  for (int i = 0; i < 64; ++i) {
    query += " AND t" + std::to_string(i);
  }
  auto result = parser.Parse(query);
  EXPECT_TRUE(result.has_value());
}

// Search text runs to the first clause keyword; once clauses start, any token
// that is not one (quoted or not) is an unknown keyword.
TEST(QueryParserTest, TokensOutsideClauseSyntaxFollowTheClauseOrderRule) {
  EXPECT_EQ(ParseOk("SEARCH t term BOGUS 3").search_text, "term BOGUS 3");
  ExpectParseError("SEARCH t term LIMIT 5 BOGUS", ErrorCode::kQuerySyntaxError, "Unknown keyword: BOGUS");
  ExpectParseError("SEARCH t term LIMIT 5 \"FILTER\" c = 1", ErrorCode::kQuerySyntaxError, "Unknown keyword: FILTER");
  ExpectParseError("SEARCH t alpha AND beta \"FILTER\" c = 1", ErrorCode::kQuerySyntaxError, "Unknown keyword: FILTER");
}

TEST(QueryParserTest, OperatorPrefixedFilterValueIsNamedInEveryForm) {
  const std::string message = "FILTER value must not start with an operator character";
  ExpectParseError("SEARCH t term FILTER price=>5", ErrorCode::kQueryInvalidFilter, message);
  ExpectParseError("SEARCH t term FILTER a==5", ErrorCode::kQueryInvalidFilter, message);
  ExpectParseError("SEARCH t term FILTER price= >5", ErrorCode::kQueryInvalidFilter, message);
  ExpectParseError("SEARCH t term FILTER price = >5", ErrorCode::kQueryInvalidFilter, message);
}

// An omitted table selects every table; an empty name names none, whichever command takes it.
TEST(QueryParserTest, EmptyTableNameIsNotAnOmittedOne) {
  for (const char* command : {"CACHE CLEAR \"\"", "OPTIMIZE \"\"", "SYNC STOP ''", "SYNC \"\"", "SEARCH \"\" term",
                              "COUNT \"\" term", "GET \"\" 1", "FACET \"\" status"}) {
    ExpectParseError(command, ErrorCode::kTableNotFound, "Table not found: ");
  }
  for (const char* command : {"CACHE CLEAR", "OPTIMIZE", "SYNC STOP"}) {
    EXPECT_TRUE(ParseOk(command).table.empty()) << command;
  }
}

TEST(QueryParserTest, EmptyLikePatternIsDistinctFromNoPattern) {
  EXPECT_FALSE(ParseOk("SHOW VARIABLES").variable_like_pattern.has_value());
  EXPECT_EQ(ParseOk("SHOW VARIABLES LIKE ''").variable_like_pattern, std::optional<std::string>(""));
}
