/**
 * @file search_expression_test.cpp
 * @brief Unit tests for search expression parser
 */

#include "client/search_expression.h"

#include <gtest/gtest.h>

#include <clocale>
#include <string>
#include <utility>
#include <vector>

#include "client/wire_quoting.h"

using namespace mygramdb::client;

/**
 * @brief Test simple required term with +
 */
TEST(SearchExpressionTest, SimpleRequiredTerm) {
  auto result = ParseSearchExpression("+golang");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 1);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_TRUE(expr.excluded_terms.empty());
}

/**
 * @brief Test simple excluded term with -
 */
TEST(SearchExpressionTest, SimpleExcludedTerm) {
  auto result = ParseSearchExpression("-old");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_TRUE(expr.required_terms.empty());
  EXPECT_EQ(expr.excluded_terms.size(), 1);
  EXPECT_EQ(expr.excluded_terms[0], "old");
}

/**
 * @brief Test single term (no prefix - treated as required with implicit AND)
 */
TEST(SearchExpressionTest, OptionalTerm) {
  auto result = ParseSearchExpression("tutorial");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 1);
  EXPECT_EQ(expr.required_terms[0], "tutorial");
  EXPECT_TRUE(expr.excluded_terms.empty());
}

/**
 * @brief Test multiple terms with implicit AND
 */
TEST(SearchExpressionTest, RequiredAndOptional) {
  auto result = ParseSearchExpression("golang tutorial");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 2);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_EQ(expr.required_terms[1], "tutorial");
  EXPECT_TRUE(expr.excluded_terms.empty());
}

/**
 * @brief Test required and excluded
 */
TEST(SearchExpressionTest, RequiredAndExcluded) {
  auto result = ParseSearchExpression("+golang -old");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 1);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_EQ(expr.excluded_terms.size(), 1);
  EXPECT_EQ(expr.excluded_terms[0], "old");
}

/**
 * @brief Test multiple required terms
 */
TEST(SearchExpressionTest, MultipleRequired) {
  auto result = ParseSearchExpression("+golang +tutorial +2024");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 3);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_EQ(expr.required_terms[1], "tutorial");
  EXPECT_EQ(expr.required_terms[2], "2024");
}

/**
 * @brief Test OR expression
 */
TEST(SearchExpressionTest, OrExpression) {
  auto result = ParseSearchExpression("python OR ruby");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_TRUE(expr.HasComplexExpression());  // OR is a complex expression
  EXPECT_FALSE(expr.raw_expression.empty());
  EXPECT_TRUE(expr.required_terms.empty());
  EXPECT_TRUE(expr.excluded_terms.empty());
}

TEST(SearchExpressionTest, OrSubstringInsideOrdinaryWordIsNotComplex) {
  const std::vector<std::string> ordinary_terms = {
      "ORANGE",
      "ORDER",
      "FLOOR",
      "orchestra",
  };

  for (const auto& term : ordinary_terms) {
    auto result = ParseSearchExpression(term);
    ASSERT_TRUE(result) << term;
    EXPECT_FALSE(result->HasComplexExpression()) << term;
    ASSERT_EQ(result->required_terms.size(), 1U) << term;
    EXPECT_EQ(result->required_terms.front(), term);
  }
}

/**
 * @brief Test parenthesized expression
 */
TEST(SearchExpressionTest, ParenthesizedExpression) {
  auto result = ParseSearchExpression("(tutorial OR guide)");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_TRUE(expr.HasComplexExpression());
  EXPECT_FALSE(expr.raw_expression.empty());
}

/**
 * @brief Test required with parenthesized OR
 */
TEST(SearchExpressionTest, RequiredWithParenthesizedOr) {
  auto result = ParseSearchExpression("+golang +(tutorial OR guide)");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 2);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_TRUE(expr.HasComplexExpression());
}

/**
 * @brief Test complex expression
 */
TEST(SearchExpressionTest, ComplexExpression) {
  auto result = ParseSearchExpression("+golang +(tutorial OR guide) -old -deprecated");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 2);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_EQ(expr.excluded_terms.size(), 2);
  EXPECT_EQ(expr.excluded_terms[0], "old");
  EXPECT_EQ(expr.excluded_terms[1], "deprecated");
  EXPECT_TRUE(expr.HasComplexExpression());
}

/**
 * @brief Test ToQueryString with required terms
 */
TEST(SearchExpressionTest, ToQueryStringRequired) {
  auto result = ParseSearchExpression("+golang +tutorial");
  ASSERT_TRUE(result);

  auto& expr = *result;
  std::string query = expr.ToQueryString();
  EXPECT_EQ(query, "golang AND tutorial");
}

/**
 * @brief Test ToQueryString with excluded terms
 */
TEST(SearchExpressionTest, ToQueryStringExcluded) {
  auto result = ParseSearchExpression("+golang -old");
  ASSERT_TRUE(result);

  auto& expr = *result;
  std::string query = expr.ToQueryString();
  EXPECT_EQ(query, "golang AND NOT old");
}

/**
 * @brief Test ToQueryString with multiple terms (implicit AND)
 */
TEST(SearchExpressionTest, ToQueryStringOptional) {
  auto result = ParseSearchExpression("python ruby");
  ASSERT_TRUE(result);

  auto& expr = *result;
  std::string query = expr.ToQueryString();
  // Multiple terms without prefix become implicit AND
  EXPECT_EQ(query, "python AND ruby");
}

/**
 * @brief Test ConvertSearchExpression convenience function
 */
TEST(SearchExpressionTest, ConvertSearchExpression) {
  auto result = ConvertSearchExpression("+golang -old");
  ASSERT_TRUE(result);  // Success

  std::string query = *result;
  EXPECT_FALSE(query.empty());
  EXPECT_TRUE(query.find("golang") != std::string::npos);
  EXPECT_TRUE(query.find("NOT old") != std::string::npos);
}

/**
 * @brief Test SimplifySearchExpression
 */
TEST(SearchExpressionTest, SimplifySearchExpression) {
  auto simplified = SimplifySearchExpression("golang tutorial -old");

  ASSERT_TRUE(simplified) << simplified.error().message();
  EXPECT_EQ(simplified->main_term, "golang");
  ASSERT_EQ(simplified->and_terms.size(), 1);
  EXPECT_EQ(simplified->and_terms[0], "tutorial");
  ASSERT_EQ(simplified->not_terms.size(), 1);
  EXPECT_EQ(simplified->not_terms[0], "old");
}

/**
 * @brief Test empty expression
 */
TEST(SearchExpressionTest, EmptyExpression) {
  auto result = ParseSearchExpression("");
  ASSERT_TRUE(!result);

  EXPECT_EQ(result.error().code(), mygramdb::utils::ErrorCode::kClientExpressionParseError);
  std::string error = result.error().message();
  EXPECT_FALSE(error.empty());
}

/**
 * @brief Test invalid syntax - missing term after +
 */
TEST(SearchExpressionTest, InvalidMissingTermAfterPlus) {
  auto result = ParseSearchExpression("+");
  ASSERT_TRUE(!result);

  EXPECT_EQ(result.error().code(), mygramdb::utils::ErrorCode::kClientExpressionParseError);
  std::string error = result.error().message();
  EXPECT_TRUE(error.find("Expected term after") != std::string::npos || !error.empty());
}

/**
 * @brief Test invalid syntax - unbalanced parentheses
 */
TEST(SearchExpressionTest, InvalidUnbalancedParens) {
  auto result = ParseSearchExpression("(golang tutorial");
  ASSERT_TRUE(!result);

  EXPECT_EQ(result.error().code(), mygramdb::utils::ErrorCode::kClientExpressionParseError);
  std::string error = result.error().message();
  EXPECT_TRUE(error.find("Unbalanced") != std::string::npos || !error.empty());
}

/**
 * @brief Test whitespace handling
 */
TEST(SearchExpressionTest, WhitespaceHandling) {
  auto result = ParseSearchExpression("  +golang   -old   tutorial  ");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 2);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_EQ(expr.required_terms[1], "tutorial");
  EXPECT_EQ(expr.excluded_terms.size(), 1);
  EXPECT_EQ(expr.excluded_terms[0], "old");
}

/**
 * @brief Test Japanese/CJK terms
 */
TEST(SearchExpressionTest, JapaneseTerms) {
  auto result = ParseSearchExpression("+日本語 -古い チュートリアル");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 2);
  EXPECT_EQ(expr.required_terms[0], "日本語");
  EXPECT_EQ(expr.required_terms[1], "チュートリアル");
  EXPECT_EQ(expr.excluded_terms.size(), 1);
  EXPECT_EQ(expr.excluded_terms[0], "古い");
}

/**
 * @brief Test quoted phrase search
 */
TEST(SearchExpressionTest, QuotedPhrase) {
  auto result = ParseSearchExpression("\"machine learning\" tutorial");
  ASSERT_TRUE(result);

  auto& expr = *result;
  ASSERT_EQ(expr.required_terms.size(), 2);
  // Stored as plain phrase text, not pre-quoted: ToQueryString and
  // SimplifySearchExpression's downstream consumers each apply the shared
  // wire-quoting decision exactly once, at their own destination.
  EXPECT_EQ(expr.required_terms[0], "machine learning");
  EXPECT_EQ(expr.required_terms[1], "tutorial");
  EXPECT_EQ(expr.ToQueryString(), "\"machine learning\" AND tutorial");
}

/**
 * @brief Test quoted phrase with exclusion
 */
TEST(SearchExpressionTest, QuotedPhraseWithExclusion) {
  auto result = ParseSearchExpression("\"deep learning\" -tensorflow");
  ASSERT_TRUE(result);

  auto& expr = *result;
  ASSERT_EQ(expr.required_terms.size(), 1);
  EXPECT_EQ(expr.required_terms[0], "deep learning");
  ASSERT_EQ(expr.excluded_terms.size(), 1);
  EXPECT_EQ(expr.excluded_terms[0], "tensorflow");
  EXPECT_EQ(expr.ToQueryString(), "\"deep learning\" AND NOT tensorflow");
}

/**
 * @brief Test quoted phrase in OR expression
 */
TEST(SearchExpressionTest, QuotedPhraseWithOr) {
  auto result = ParseSearchExpression("\"machine learning\" OR \"deep learning\"");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_TRUE(expr.HasComplexExpression());
  EXPECT_FALSE(expr.raw_expression.empty());
  EXPECT_TRUE(expr.raw_expression.find("\"machine learning\"") != std::string::npos);
  EXPECT_TRUE(expr.raw_expression.find("\"deep learning\"") != std::string::npos);
}

/**
 * @brief Test full-width space as delimiter
 */
TEST(SearchExpressionTest, FullWidthSpace) {
  // "golang　tutorial" with full-width space (U+3000)
  auto result = ParseSearchExpression("golang　tutorial");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 2);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_EQ(expr.required_terms[1], "tutorial");
}

/**
 * @brief Test mixed ASCII and full-width spaces
 */
TEST(SearchExpressionTest, MixedSpaces) {
  // "golang tutorial　日本語" with mixed spaces
  auto result = ParseSearchExpression("golang tutorial　日本語");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 3);
  EXPECT_EQ(expr.required_terms[0], "golang");
  EXPECT_EQ(expr.required_terms[1], "tutorial");
  EXPECT_EQ(expr.required_terms[2], "日本語");
}

/**
 * @brief Test converting quoted phrase to query string
 */
TEST(SearchExpressionTest, QuotedPhraseToQueryString) {
  auto result = ConvertSearchExpression("\"machine learning\" tutorial");
  ASSERT_TRUE(result);  // Success

  std::string query = *result;
  EXPECT_EQ(query, "\"machine learning\" AND tutorial");
}

/**
 * @brief Test emoji in search expression
 */
TEST(SearchExpressionTest, EmojiInExpression) {
  auto result = ParseSearchExpression("😀 tutorial");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 2);
  EXPECT_EQ(expr.required_terms[0], "😀");
  EXPECT_EQ(expr.required_terms[1], "tutorial");
}

/**
 * @brief Test multiple emojis
 */
TEST(SearchExpressionTest, MultipleEmojis) {
  auto result = ParseSearchExpression("😀 🎉 👍");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 3);
  EXPECT_EQ(expr.required_terms[0], "😀");
  EXPECT_EQ(expr.required_terms[1], "🎉");
  EXPECT_EQ(expr.required_terms[2], "👍");
}

/**
 * @brief Test emoji with prefix operators
 */
TEST(SearchExpressionTest, EmojiWithPrefixOperators) {
  auto result = ParseSearchExpression("+😀 -🎉");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 1);
  EXPECT_EQ(expr.required_terms[0], "😀");
  EXPECT_EQ(expr.excluded_terms.size(), 1);
  EXPECT_EQ(expr.excluded_terms[0], "🎉");
}

/**
 * @brief Test emoji in quoted phrase
 */
TEST(SearchExpressionTest, EmojiInQuotedPhrase) {
  auto result = ParseSearchExpression("\"Hello 😀 World\"");
  ASSERT_TRUE(result);

  auto& expr = *result;
  ASSERT_EQ(expr.required_terms.size(), 1);
  EXPECT_EQ(expr.required_terms[0], "Hello 😀 World");
  EXPECT_EQ(expr.ToQueryString(), "\"Hello 😀 World\"");
}

/**
 * @brief Test emoji with OR expression
 */
TEST(SearchExpressionTest, EmojiWithOr) {
  auto result = ParseSearchExpression("😀 OR 🎉");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_TRUE(expr.HasComplexExpression());
  EXPECT_TRUE(expr.raw_expression.find("😀") != std::string::npos);
  EXPECT_TRUE(expr.raw_expression.find("🎉") != std::string::npos);
}

/**
 * @brief Test mixed emoji and Japanese text
 */
TEST(SearchExpressionTest, EmojiWithJapanese) {
  auto result = ParseSearchExpression("楽しい😀チュートリアル🎉");
  ASSERT_TRUE(result);

  auto& expr = *result;
  EXPECT_EQ(expr.required_terms.size(), 1);
  EXPECT_EQ(expr.required_terms[0], "楽しい😀チュートリアル🎉");
}

/**
 * @brief Test emoji to query string conversion
 */
TEST(SearchExpressionTest, EmojiToQueryString) {
  auto result = ConvertSearchExpression("😀 tutorial -🎉");
  ASSERT_TRUE(result);  // Success

  std::string query = *result;
  EXPECT_TRUE(query.find("😀") != std::string::npos);
  EXPECT_TRUE(query.find("tutorial") != std::string::npos);
  EXPECT_TRUE(query.find("NOT 🎉") != std::string::npos);
}

/**
 * @brief Test SimplifySearchExpression rejects an OR-only expression
 *
 * The legacy structured API has no way to represent boolean OR: every
 * consumer of main_term (Search(), mygramclient_search_advanced) re-applies
 * wire quoting to it, which would wrap "python OR ruby" as one opaque
 * literal-phrase term instead of parsing it as boolean OR. Returning an
 * error is correct; synthesizing a main_term from it is wrong.
 */
TEST(SearchExpressionTest, SimplifyOrOnly) {
  auto simplified = SimplifySearchExpression("python OR ruby");
  ASSERT_FALSE(simplified);
  EXPECT_EQ(simplified.error().code(), mygramdb::utils::ErrorCode::kClientExpressionParseError);
}

/**
 * @brief Test SimplifySearchExpression rejects a parenthesized OR expression
 */
TEST(SearchExpressionTest, SimplifyParenthesizedOnly) {
  auto simplified = SimplifySearchExpression("(python OR ruby)");
  ASSERT_FALSE(simplified);
  EXPECT_EQ(simplified.error().code(), mygramdb::utils::ErrorCode::kClientExpressionParseError);
}

TEST(SearchExpressionTest, ParenthesizedImplicitAndPreservesWhitespace) {
  auto converted = ConvertSearchExpression("+(machine learning)");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "(machine learning)");

  converted = ConvertSearchExpression("+(a \"quoted phrase\" b)");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "(a \"quoted phrase\" b)");
}

/**
 * @brief Test SimplifySearchExpression with mixed required + OR sub-expression
 */
TEST(SearchExpressionTest, SimplifyMixed) {
  auto simplified = SimplifySearchExpression("+golang (tutorial OR guide)");
  ASSERT_FALSE(simplified);
  EXPECT_EQ(simplified.error().code(), mygramdb::utils::ErrorCode::kClientExpressionParseError);
}

TEST(SearchExpressionTest, BareOrExpressionMatchesItsParenthesizedForm) {
  const std::vector<std::pair<std::string, std::string>> golden = {
      {"a OR b c", "(a OR b c)"}, {"(a OR b c)", "((a OR b c))"},     {"a OR b c OR d", "(a OR b c OR d)"},
      {"x a OR b", "(x a OR b)"}, {"a OR (b c) d", "(a OR (b c) d)"},
  };

  for (const auto& [expression, expected] : golden) {
    auto converted = ConvertSearchExpression(expression);
    ASSERT_TRUE(converted) << expression << ": " << converted.error().message();
    EXPECT_EQ(*converted, expected) << expression;
  }

  // The wrapped form carries the same single group the bare form does.
  for (const std::string expression : {"a OR b c", "a OR b c OR d", "x a OR b"}) {
    auto bare = ParseSearchExpression(expression);
    auto wrapped = ParseSearchExpression("(" + expression + ")");
    ASSERT_TRUE(bare) << expression;
    ASSERT_TRUE(wrapped) << expression;
    EXPECT_TRUE(bare->required_terms.empty()) << expression;
    EXPECT_EQ(wrapped->raw_expression, "(" + bare->raw_expression + ")") << expression;
  }
}

TEST(SearchExpressionTest, LeadingPrefixBeforeOrMatchesItsParenthesizedForm) {
  const std::vector<std::pair<std::string, std::string>> golden = {
      {"+golang OR rust", "(golang OR rust)"},
      {"-old draft OR new", "(NOT old draft OR new)"},
      {"-(a b) OR c", "(NOT (a b) OR c)"},
  };
  for (const auto& [expression, expected] : golden) {
    auto bare = ConvertSearchExpression(expression);
    ASSERT_TRUE(bare) << expression << ": " << bare.error().message();
    EXPECT_EQ(*bare, expected) << expression;

    auto wrapped = ConvertSearchExpression("(" + expression + ")");
    ASSERT_TRUE(wrapped) << expression;
    EXPECT_EQ(*wrapped, "(" + *bare + ")") << expression;
  }
}

TEST(SearchExpressionTest, MalformedOrChainsAreRejected) {
  const std::vector<std::string> expressions = {
      "a OR -b", "a b OR", "foo OR", "a OR b -", "a OR b +", "a - OR b", "- OR b",
  };

  for (const auto& expression : expressions) {
    auto result = ConvertSearchExpression(expression);
    EXPECT_FALSE(result.has_value()) << expression;
    if (!result.has_value()) {
      EXPECT_EQ(result.error().code(), mygramdb::utils::ErrorCode::kClientExpressionParseError) << expression;
    }
  }
}

TEST(SearchExpressionTest, PlusAndMinusInsideTermsAreLiteralText) {
  const std::vector<std::string> terms = {"COVID-19", "e-mail", "UTF-8", "C++"};
  for (const auto& term : terms) {
    auto parsed = ParseSearchExpression(term);
    ASSERT_TRUE(parsed) << term << ": " << parsed.error().message();
    ASSERT_EQ(parsed->required_terms.size(), 1U) << term;
    EXPECT_EQ(parsed->required_terms.front(), term);
    EXPECT_TRUE(parsed->excluded_terms.empty());

    auto converted = ConvertSearchExpression(term);
    ASSERT_TRUE(converted) << term;
    EXPECT_EQ(*converted, term);
  }
}

TEST(SearchExpressionTest, LeadingPlusAndMinusRemainUnaryOperators) {
  auto parsed = ParseSearchExpression("+COVID-19 -e-mail C++");
  ASSERT_TRUE(parsed) << parsed.error().message();
  ASSERT_EQ(parsed->required_terms.size(), 2U);
  EXPECT_EQ(parsed->required_terms[0], "COVID-19");
  EXPECT_EQ(parsed->required_terms[1], "C++");
  ASSERT_EQ(parsed->excluded_terms.size(), 1U);
  EXPECT_EQ(parsed->excluded_terms[0], "e-mail");
}

/**
 * @brief Test ToQueryString wraps OR sub-expressions in parentheses
 *
 * ToQueryString always wraps raw_expression in parens; this pins that
 * behaviour against its documentation.
 */
TEST(SearchExpressionTest, ToQueryStringWrapsOrInParens) {
  auto result = ConvertSearchExpression("python OR ruby");
  ASSERT_TRUE(result);

  std::string query = *result;
  EXPECT_EQ(query, "(python OR ruby)");
}

/**
 * @brief A literal term that collides with a server clause keyword (AND,
 * OR, NOT, FILTER, SORT, LIMIT, OFFSET, HIGHLIGHT, FUZZY, FACET, ORDER --
 * query_parser_internal.h::IsClauseKeyword plus the separate ORDER check)
 * must be quoted, or the server's clause scanner and AST tokenizer both
 * re-read it as the operator instead of search text (both are
 * case-insensitive and both special-case only the bare, unquoted form).
 */
TEST(SearchExpressionTest, ToQueryStringQuotesLiteralTermsCollidingWithKeywords) {
  EXPECT_EQ(*ConvertSearchExpression("golang not"), R"(golang AND "not")");
  EXPECT_EQ(*ConvertSearchExpression("filter"), R"("filter")");
  EXPECT_EQ(*ConvertSearchExpression("sort"), R"("sort")");
  EXPECT_EQ(*ConvertSearchExpression("NOT"), R"("NOT")");
  EXPECT_EQ(*ConvertSearchExpression("golang NOT old"), R"(golang AND "NOT" AND old)");
  EXPECT_EQ(*ConvertSearchExpression("+not"), R"("not")");
}

TEST(SearchExpressionTest, QuotedPhraseShapedLikeAGroupStaysLiteral) {
  auto converted = ConvertSearchExpression("\"(a OR b)\"");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "\"(a OR b)\"");

  auto parsed = ParseSearchExpression("\"(beta)\"");
  ASSERT_TRUE(parsed) << parsed.error().message();
  EXPECT_FALSE(parsed->HasComplexExpression());

  auto simplified = SimplifySearchExpression("\"(beta)\"");
  ASSERT_TRUE(simplified) << simplified.error().message();
  EXPECT_EQ(simplified->main_term, "(beta)");

  simplified = SimplifySearchExpression("foo -\"(x)\"");
  ASSERT_TRUE(simplified) << simplified.error().message();
  ASSERT_EQ(simplified->not_terms.size(), 1U);
  EXPECT_EQ(simplified->not_terms[0], "(x)");
}

TEST(SearchExpressionTest, PrefixedGroupIsTaggedStructurally) {
  auto parsed = ParseSearchExpression("+golang +(tutorial OR guide) -(old)");
  ASSERT_TRUE(parsed) << parsed.error().message();
  ASSERT_EQ(parsed->required_terms.size(), 2U);
  EXPECT_EQ(parsed->required_is_group, (std::vector<bool>{false, true}));
  ASSERT_EQ(parsed->excluded_terms.size(), 1U);
  EXPECT_EQ(parsed->excluded_is_group, (std::vector<bool>{true}));
  EXPECT_EQ(parsed->ToQueryString(), "golang AND (tutorial OR guide) AND NOT (old)");
}

TEST(SearchExpressionTest, MinusInsideGroupNegatesOnlyTheNextOperand) {
  auto converted = ConvertSearchExpression("(a -(b c))");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "((a NOT (b c)))");

  converted = ConvertSearchExpression("(a -) b");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "b AND ((a))");

  converted = ConvertSearchExpression("(a - OR b)");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "((a OR b))");
}

TEST(SearchExpressionTest, OrIsAnOperatorOnlyAsAWholeToken) {
  for (const std::string term : {"OR-tools", "OR.", "or's", "OR\xE5\x9B\x9E\xE8\xB7\xAF"}) {
    auto parsed = ParseSearchExpression(term);
    ASSERT_TRUE(parsed) << term << ": " << parsed.error().message();
    EXPECT_FALSE(parsed->HasComplexExpression()) << term;
    ASSERT_EQ(parsed->required_terms.size(), 1U) << term;
    EXPECT_EQ(parsed->required_terms[0], term);
  }

  auto converted = ConvertSearchExpression("python OR-tools");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "python AND OR-tools");

  converted = ConvertSearchExpression("OR\xE5\x9B\x9E\xE8\xB7\xAF \xE5\x85\xA5\xE9\x96\x80");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "OR\xE5\x9B\x9E\xE8\xB7\xAF AND \xE5\x85\xA5\xE9\x96\x80");

  converted = ConvertSearchExpression("python\xE3\x80\x80OR\xE3\x80\x80ruby");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "(python OR ruby)");
}

namespace {

/// Switches LC_ALL to a UTF-8 locale for the scope; `active()` is false when none is installed.
class ScopedUtf8CLocale {
 public:
  ScopedUtf8CLocale() {
    const char* previous = std::setlocale(LC_ALL, nullptr);
    previous_ = previous != nullptr ? previous : "C";
    for (const char* name : {"en_US.UTF-8", "C.UTF-8", "ja_JP.UTF-8"}) {
      if (std::setlocale(LC_ALL, name) != nullptr) {
        active_ = true;
        return;
      }
    }
  }
  ~ScopedUtf8CLocale() { std::setlocale(LC_ALL, previous_.c_str()); }
  ScopedUtf8CLocale(const ScopedUtf8CLocale&) = delete;
  ScopedUtf8CLocale& operator=(const ScopedUtf8CLocale&) = delete;

  [[nodiscard]] bool active() const { return active_; }

 private:
  std::string previous_;
  bool active_ = false;
};

}  // namespace

TEST(SearchExpressionLocaleTest, MultibyteTermsAreNotSplitUnderUtf8Locale) {
  const ScopedUtf8CLocale locale;
  if (!locale.active()) {
    GTEST_SKIP() << "no UTF-8 locale (en_US.UTF-8, C.UTF-8, ja_JP.UTF-8) is installed";
  }

  // U+00E0 ends in byte 0xA0, U+00C5 in 0x85: both are NBSP/NEL lead-ins only as a full C2 sequence.
  auto parsed = ParseSearchExpression("caf\xC3\xA0 \xC3\x85ngstr\xC3\xB6m");
  ASSERT_TRUE(parsed) << parsed.error().message();
  ASSERT_EQ(parsed->required_terms.size(), 2U);
  EXPECT_EQ(parsed->required_terms[0], "caf\xC3\xA0");
  EXPECT_EQ(parsed->required_terms[1], "\xC3\x85ngstr\xC3\xB6m");

  auto converted = ConvertSearchExpression("OR\xC3\xA0 x\xC3\xA0");
  ASSERT_TRUE(converted) << converted.error().message();
  EXPECT_EQ(*converted, "OR\xC3\xA0 AND x\xC3\xA0");
}

TEST(WireQuotingLocaleTest, ByteClassificationIgnoresProcessLocale) {
  const ScopedUtf8CLocale locale;
  if (!locale.active()) {
    GTEST_SKIP() << "no UTF-8 locale (en_US.UTF-8, C.UTF-8, ja_JP.UTF-8) is installed";
  }
  namespace detail = mygramdb::client::detail;

  for (unsigned int byte = 0x80; byte <= 0xFF; ++byte) {
    EXPECT_FALSE(detail::IsAsciiSpace(static_cast<unsigned char>(byte))) << byte;
    EXPECT_FALSE(detail::IsAsciiControl(static_cast<unsigned char>(byte))) << byte;
  }
  EXPECT_TRUE(detail::IsAsciiControl(0x00));
  EXPECT_TRUE(detail::IsAsciiControl(0x1F));
  EXPECT_TRUE(detail::IsAsciiControl(0x7F));
  EXPECT_FALSE(detail::IsAsciiControl(' '));

  EXPECT_FALSE(detail::NeedsWireQuoting("caf\xC3\xA0"));
  EXPECT_FALSE(detail::NeedsWireQuoting("\xC3\x85ngstr\xC3\xB6m"));
  EXPECT_EQ(detail::QuoteWireToken("\xC3\x85"), "\xC3\x85");

  const std::string input = "caf\xC3\xA0 next";
  size_t pos = 0;
  std::string value;
  ASSERT_TRUE(detail::ParseWireToken(input, pos, value));
  EXPECT_EQ(value, "caf\xC3\xA0");
  ASSERT_TRUE(detail::ParseWireToken(input, pos, value));
  EXPECT_EQ(value, "next");
}
