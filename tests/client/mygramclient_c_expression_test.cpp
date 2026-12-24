/**
 * @file mygramclient_c_expression_test.cpp
 * @brief Tests of the search expression functions of the C API
 */

#include <gtest/gtest.h>

#include <array>
#include <string>
#include <utility>

#include "client/mygramclient_c.h"
#include "support/client_server_fixture.h"

using namespace mygramdb::client;
using namespace mygramdb;
using namespace mygramdb::testing;

/**
 * @brief Test C API parse_search_expression - simple case
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_Simple) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("golang tutorial", &parsed);

  ASSERT_EQ(result, 0);
  ASSERT_NE(parsed, nullptr);

  // Main term should be "golang"
  ASSERT_NE(parsed->main_term, nullptr);
  EXPECT_STREQ(parsed->main_term, "golang");

  // AND terms should contain "tutorial"
  EXPECT_EQ(parsed->and_count, 1);
  ASSERT_NE(parsed->and_terms, nullptr);
  EXPECT_STREQ(parsed->and_terms[0], "tutorial");

  // No NOT terms
  EXPECT_EQ(parsed->not_count, 0);

  mygramclient_free_parsed_expression(parsed);
}

/**
 * @brief Test C API parse_search_expression - with NOT terms
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_WithNotTerms) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("+golang -old -deprecated", &parsed);

  ASSERT_EQ(result, 0);
  ASSERT_NE(parsed, nullptr);

  // Main term should be "golang"
  ASSERT_NE(parsed->main_term, nullptr);
  EXPECT_STREQ(parsed->main_term, "golang");

  // No additional AND terms
  EXPECT_EQ(parsed->and_count, 0);

  // Two NOT terms
  EXPECT_EQ(parsed->not_count, 2);
  ASSERT_NE(parsed->not_terms, nullptr);
  EXPECT_STREQ(parsed->not_terms[0], "old");
  EXPECT_STREQ(parsed->not_terms[1], "deprecated");

  mygramclient_free_parsed_expression(parsed);
}

/**
 * @brief Test C API parse_search_expression - with AND terms
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_WithAndTerms) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("+golang +tutorial +2024", &parsed);

  ASSERT_EQ(result, 0);
  ASSERT_NE(parsed, nullptr);

  // Main term should be "golang"
  ASSERT_NE(parsed->main_term, nullptr);
  EXPECT_STREQ(parsed->main_term, "golang");

  // Two additional AND terms
  EXPECT_EQ(parsed->and_count, 2);
  ASSERT_NE(parsed->and_terms, nullptr);
  EXPECT_STREQ(parsed->and_terms[0], "tutorial");
  EXPECT_STREQ(parsed->and_terms[1], "2024");

  // No NOT terms
  EXPECT_EQ(parsed->not_count, 0);

  mygramclient_free_parsed_expression(parsed);
}

/**
 * @brief Test C API parse_search_expression - complex expression
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_Complex) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("+golang +tutorial -old", &parsed);

  ASSERT_EQ(result, 0);
  ASSERT_NE(parsed, nullptr);

  // Main term
  EXPECT_STREQ(parsed->main_term, "golang");

  // AND terms
  EXPECT_EQ(parsed->and_count, 1);
  EXPECT_STREQ(parsed->and_terms[0], "tutorial");

  // NOT terms
  EXPECT_EQ(parsed->not_count, 1);
  EXPECT_STREQ(parsed->not_terms[0], "old");

  mygramclient_free_parsed_expression(parsed);
}

TEST_F(MygramClientCApiTest, ParseSearchExpression_UnrepresentableComplexExpressionFailsClosed) {
  auto* parsed = reinterpret_cast<MygramParsedExpression_C*>(uintptr_t{1});
  int result = mygramclient_parse_search_expression("+golang (tutorial OR guide)", &parsed);

  EXPECT_EQ(result, -1);
  EXPECT_EQ(parsed, nullptr);
}

TEST_F(MygramClientCApiTest, ParseSearchExpressionExReturnsEveryConcreteDiagnostic) {
  constexpr std::array<std::pair<const char*, const char*>, 10> kCases = {{
      {"+", "Expected term after '+'"},
      {"-", "Expected term after '-'"},
      {"(", "Unbalanced parentheses"},
      {"OR x", "Unexpected 'OR' operator"},
      {")", "Unexpected ')'"},
      {"x OR (", "Unbalanced parentheses after 'OR'"},
      {"x OR", "Expected term after 'OR'"},
      {"", "Empty search expression"},
      {"+golang (tutorial OR guide)", "Expression cannot be represented by the simplified client API"},
      {"-old", "No search terms found"},
  }};

  for (const auto& [expression, expected_diagnostic] : kCases) {
    SCOPED_TRACE(expression);
    auto* parsed = reinterpret_cast<MygramParsedExpression_C*>(uintptr_t{1});
    char* diagnostic = reinterpret_cast<char*>(uintptr_t{1});
    EXPECT_EQ(mygramclient_parse_search_expression_ex(expression, &parsed, &diagnostic), -1);
    EXPECT_EQ(parsed, nullptr);
    ASSERT_NE(diagnostic, nullptr);
    EXPECT_STREQ(diagnostic, expected_diagnostic);
    mygramclient_free_string(diagnostic);
  }
}

TEST_F(MygramClientCApiTest, ExpressionExClearsDiagnosticOnSuccess) {
  MygramParsedExpression_C* parsed = nullptr;
  char* diagnostic = reinterpret_cast<char*>(uintptr_t{1});
  ASSERT_EQ(mygramclient_parse_search_expression_ex("golang tutorial", &parsed, &diagnostic), 0);
  ASSERT_NE(parsed, nullptr);
  EXPECT_EQ(diagnostic, nullptr);
  mygramclient_free_parsed_expression(parsed);

  char* converted = nullptr;
  diagnostic = reinterpret_cast<char*>(uintptr_t{1});
  ASSERT_EQ(mygramclient_convert_search_expression_ex("golang OR rust", &converted, &diagnostic), 0);
  ASSERT_NE(converted, nullptr);
  EXPECT_EQ(diagnostic, nullptr);
  mygramclient_free_string(converted);
}

/**
 * @brief Test C API parse_search_expression - Japanese text
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_Japanese) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("日本語 チュートリアル -古い", &parsed);

  ASSERT_EQ(result, 0);
  ASSERT_NE(parsed, nullptr);

  // Main term should be "日本語"
  EXPECT_STREQ(parsed->main_term, "日本語");

  // AND term should be "チュートリアル"
  EXPECT_EQ(parsed->and_count, 1);
  EXPECT_STREQ(parsed->and_terms[0], "チュートリアル");

  // NOT term should be "古い"
  EXPECT_EQ(parsed->not_count, 1);
  EXPECT_STREQ(parsed->not_terms[0], "古い");

  mygramclient_free_parsed_expression(parsed);
}

/**
 * @brief Test C API parse_search_expression - with emojis
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_Emoji) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("😀 tutorial -🎉", &parsed);

  ASSERT_EQ(result, 0);
  ASSERT_NE(parsed, nullptr);

  // Main term should be "😀"
  EXPECT_STREQ(parsed->main_term, "😀");

  // AND term should be "tutorial"
  EXPECT_EQ(parsed->and_count, 1);
  EXPECT_STREQ(parsed->and_terms[0], "tutorial");

  // NOT term should be "🎉"
  EXPECT_EQ(parsed->not_count, 1);
  EXPECT_STREQ(parsed->not_terms[0], "🎉");

  mygramclient_free_parsed_expression(parsed);
}

/**
 * @brief Test C API parse_search_expression - quoted phrase
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_QuotedPhrase) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("\"machine learning\" tutorial", &parsed);

  ASSERT_EQ(result, 0);
  ASSERT_NE(parsed, nullptr);

  // Main term is the plain phrase text, not pre-quoted: Search()/
  // mygramclient_search_advanced apply wire quoting to it exactly once.
  EXPECT_STREQ(parsed->main_term, "machine learning");

  // AND term should be "tutorial"
  EXPECT_EQ(parsed->and_count, 1);
  EXPECT_STREQ(parsed->and_terms[0], "tutorial");

  mygramclient_free_parsed_expression(parsed);
}

/**
 * @brief Test C API parse_search_expression - NULL input
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_NullInput) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression(nullptr, &parsed);

  EXPECT_EQ(result, -1);
  EXPECT_EQ(parsed, nullptr);
}

/**
 * @brief Test C API parse_search_expression - NULL output pointer
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_NullOutputPointer) {
  int result = mygramclient_parse_search_expression("golang tutorial", nullptr);

  EXPECT_EQ(result, -1);
}

/**
 * @brief Test C API parse_search_expression - empty expression
 */
TEST_F(MygramClientCApiTest, ParseSearchExpression_EmptyExpression) {
  MygramParsedExpression_C* parsed = nullptr;
  int result = mygramclient_parse_search_expression("", &parsed);

  EXPECT_EQ(result, -1);
  EXPECT_EQ(parsed, nullptr);
}

/**
 * @brief Test C API free_parsed_expression - NULL safety
 */
TEST_F(MygramClientCApiTest, FreeParseExpression_NullSafety) {
  // Should not crash
  mygramclient_free_parsed_expression(nullptr);
}

TEST(MygramClientCApiStandaloneTest, ConvertsComplexExpressionLosslessly) {
  char* converted = reinterpret_cast<char*>(static_cast<uintptr_t>(1));
  ASSERT_EQ(mygramclient_convert_search_expression("golang (tutorial OR guide)", &converted), 0);
  ASSERT_NE(converted, nullptr);
  EXPECT_NE(std::string(converted).find("tutorial OR guide"), std::string::npos);
  mygramclient_free_string(converted);

  converted = reinterpret_cast<char*>(static_cast<uintptr_t>(1));
  EXPECT_EQ(mygramclient_convert_search_expression(nullptr, &converted), -1);
  EXPECT_EQ(converted, nullptr);
}
