/**
 * @file query_ast_test.cpp
 * @brief Unit tests for query AST parser
 */

#include "query/query_ast.h"

#include <gtest/gtest.h>

#include "query/substring_search.h"
#include "storage/document_store.h"

namespace mygramdb {
namespace query {

TEST(NormalizedSubstringSearchTest, StreamsMultipleChunksAndReturnsSortedMatches) {
  storage::DocumentStore store;
  auto first = store.AddDocument("1", {}, "alpha");
  auto second = store.AddDocument("2", {}, "beta alpha");
  auto third = store.AddDocument("3", {}, "beta");
  auto fourth = store.AddDocument("4", {}, "alphabet");
  ASSERT_TRUE(first.has_value());
  ASSERT_TRUE(second.has_value());
  ASSERT_TRUE(third.has_value());
  ASSERT_TRUE(fourth.has_value());

  EXPECT_EQ(SearchNormalizedSubstring("alpha", store, 2), (std::vector<storage::DocId>{*first, *second, *fourth}));
  EXPECT_TRUE(SearchNormalizedSubstring("", store, 2).empty());
  EXPECT_TRUE(SearchNormalizedSubstring("alpha", store, 0).empty());
}

// ============================================================================
// Basic Term Tests
// ============================================================================

TEST(QueryASTTest, SingleTerm) {
  QueryASTParser parser;
  auto ast = parser.Parse("golang");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::TERM);
  EXPECT_EQ(ast->term, "golang");
  EXPECT_EQ(parser.GetError(), "");
}

TEST(QueryASTTest, QuotedTerm) {
  QueryASTParser parser;
  auto ast = parser.Parse("\"hello world\"");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::TERM);
  EXPECT_EQ(ast->term, "hello world");
}

TEST(QueryASTTest, SingleQuotedTerm) {
  QueryASTParser parser;
  auto ast = parser.Parse("'hello world'");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::TERM);
  EXPECT_EQ(ast->term, "hello world");
}

TEST(QueryASTTest, EscapeSequencesInQuotes) {
  QueryASTParser parser;
  auto ast = parser.Parse("\"hello\\nworld\\t!\"");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::TERM);
  EXPECT_EQ(ast->term, "hello\nworld\t!");
}

// ============================================================================
// AND Operator Tests
// ============================================================================

TEST(QueryASTTest, SimpleAnd) {
  QueryASTParser parser;
  auto ast = parser.Parse("golang AND python");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);
  ASSERT_EQ(ast->children.size(), 2);

  EXPECT_EQ(ast->children[0]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[0]->term, "golang");

  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "python");
}

TEST(QueryASTTest, MultipleAnd) {
  QueryASTParser parser;
  auto ast = parser.Parse("a AND b AND c");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);

  // Should be left-associative: (a AND b) AND c
  EXPECT_EQ(ast->children[0]->type, NodeType::AND);
  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "c");

  auto left = ast->children[0].get();
  EXPECT_EQ(left->children[0]->type, NodeType::TERM);
  EXPECT_EQ(left->children[0]->term, "a");
  EXPECT_EQ(left->children[1]->type, NodeType::TERM);
  EXPECT_EQ(left->children[1]->term, "b");
}

TEST(QueryASTTest, ImplicitAndTerms) {
  QueryASTParser parser;
  auto ast = parser.Parse("a b c");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);

  // Should be left-associative: (a AND b) AND c
  EXPECT_EQ(ast->children[0]->type, NodeType::AND);
  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "c");

  auto left = ast->children[0].get();
  EXPECT_EQ(left->children[0]->type, NodeType::TERM);
  EXPECT_EQ(left->children[0]->term, "a");
  EXPECT_EQ(left->children[1]->type, NodeType::TERM);
  EXPECT_EQ(left->children[1]->term, "b");
}

TEST(QueryASTTest, ImplicitAndBeforeParentheses) {
  QueryASTParser parser;
  auto ast = parser.Parse("a (b OR c)");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);
  EXPECT_EQ(ast->children[0]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[0]->term, "a");
  EXPECT_EQ(ast->children[1]->type, NodeType::OR);
  EXPECT_EQ(ast->children[1]->children[0]->term, "b");
  EXPECT_EQ(ast->children[1]->children[1]->term, "c");
}

// ============================================================================
// OR Operator Tests
// ============================================================================

TEST(QueryASTTest, SimpleOr) {
  QueryASTParser parser;
  auto ast = parser.Parse("golang OR python");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);
  ASSERT_EQ(ast->children.size(), 2);

  EXPECT_EQ(ast->children[0]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[0]->term, "golang");

  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "python");
}

TEST(QueryASTTest, MultipleOr) {
  QueryASTParser parser;
  auto ast = parser.Parse("a OR b OR c");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);

  // Should be left-associative: (a OR b) OR c
  EXPECT_EQ(ast->children[0]->type, NodeType::OR);
  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "c");
}

// The TCP tokenizer splits on mygram::utils::IsUnicodeWhitespace (U+3000
// ideographic space, U+00A0 no-break space, etc.) and rejoins with ASCII
// spaces before this parser ever sees the text; HTTP mode:boolean instead
// hands the raw JSON string straight through. Both must produce the same
// AST for the same query text, so this parser's own tokenizer has to
// recognize the same separators HTTP's raw pass-through relies on it for.
TEST(QueryASTTest, IdeographicSpaceSeparatesTermsLikeAsciiSpace) {
  QueryASTParser parser;
  // U+3000 is UTF-8 0xE3 0x80 0x80.
  auto ast = parser.Parse("\xE3\x80\x80東京\xE3\x80\x80OR\xE3\x80\x80大阪\xE3\x80\x80");

  ASSERT_NE(ast, nullptr) << parser.GetError();
  EXPECT_EQ(ast->type, NodeType::OR);
  ASSERT_EQ(ast->children.size(), 2);
  EXPECT_EQ(ast->children[0]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[0]->term, "東京");
  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "大阪");
}

TEST(QueryASTTest, NoBreakSpaceSeparatesTermsLikeAsciiSpace) {
  QueryASTParser parser;
  // U+00A0 is UTF-8 0xC2 0xA0.
  auto ast = parser.Parse("golang\xC2\xA0OR\xC2\xA0python");

  ASSERT_NE(ast, nullptr) << parser.GetError();
  EXPECT_EQ(ast->type, NodeType::OR);
  ASSERT_EQ(ast->children.size(), 2);
  EXPECT_EQ(ast->children[0]->term, "golang");
  EXPECT_EQ(ast->children[1]->term, "python");
}

// ============================================================================
// NOT Operator Tests
// ============================================================================

TEST(QueryASTTest, SimpleNot) {
  QueryASTParser parser;
  auto ast = parser.Parse("NOT spam");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::NOT);
  ASSERT_EQ(ast->children.size(), 1);

  EXPECT_EQ(ast->children[0]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[0]->term, "spam");
}

TEST(QueryASTTest, DoubleNot) {
  QueryASTParser parser;
  auto ast = parser.Parse("NOT NOT term");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::NOT);
  EXPECT_EQ(ast->children[0]->type, NodeType::NOT);
  EXPECT_EQ(ast->children[0]->children[0]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[0]->children[0]->term, "term");
}

// ============================================================================
// Operator Precedence Tests (NOT > AND > OR)
// ============================================================================

TEST(QueryASTTest, NotAndPrecedence) {
  // NOT has higher precedence than AND
  // "NOT a AND b" should be parsed as "(NOT a) AND b"
  QueryASTParser parser;
  auto ast = parser.Parse("NOT a AND b");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);
  EXPECT_EQ(ast->children[0]->type, NodeType::NOT);
  EXPECT_EQ(ast->children[0]->children[0]->term, "a");
  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "b");
}

TEST(QueryASTTest, AndOrPrecedence) {
  // AND has higher precedence than OR
  // "a OR b AND c" should be parsed as "a OR (b AND c)"
  QueryASTParser parser;
  auto ast = parser.Parse("a OR b AND c");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);
  EXPECT_EQ(ast->children[0]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[0]->term, "a");

  EXPECT_EQ(ast->children[1]->type, NodeType::AND);
  EXPECT_EQ(ast->children[1]->children[0]->term, "b");
  EXPECT_EQ(ast->children[1]->children[1]->term, "c");
}

TEST(QueryASTTest, ComplexPrecedence) {
  // "a AND b OR c AND d" should be "(a AND b) OR (c AND d)"
  QueryASTParser parser;
  auto ast = parser.Parse("a AND b OR c AND d");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);

  EXPECT_EQ(ast->children[0]->type, NodeType::AND);
  EXPECT_EQ(ast->children[0]->children[0]->term, "a");
  EXPECT_EQ(ast->children[0]->children[1]->term, "b");

  EXPECT_EQ(ast->children[1]->type, NodeType::AND);
  EXPECT_EQ(ast->children[1]->children[0]->term, "c");
  EXPECT_EQ(ast->children[1]->children[1]->term, "d");
}

TEST(QueryASTTest, ImplicitAndOrPrecedence) {
  // "a b OR c" should be "(a AND b) OR c"
  QueryASTParser parser;
  auto ast = parser.Parse("a b OR c");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);

  EXPECT_EQ(ast->children[0]->type, NodeType::AND);
  EXPECT_EQ(ast->children[0]->children[0]->term, "a");
  EXPECT_EQ(ast->children[0]->children[1]->term, "b");

  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "c");
}

// ============================================================================
// Parentheses Tests
// ============================================================================

TEST(QueryASTTest, SimpleParentheses) {
  QueryASTParser parser;
  auto ast = parser.Parse("(golang)");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::TERM);
  EXPECT_EQ(ast->term, "golang");
}

TEST(QueryASTTest, ParenthesesOverridePrecedence) {
  // "(a OR b) AND c" should respect parentheses
  QueryASTParser parser;
  auto ast = parser.Parse("(a OR b) AND c");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);

  EXPECT_EQ(ast->children[0]->type, NodeType::OR);
  EXPECT_EQ(ast->children[0]->children[0]->term, "a");
  EXPECT_EQ(ast->children[0]->children[1]->term, "b");

  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "c");
}

TEST(QueryASTTest, NestedParentheses) {
  // "((a OR b) AND c) OR d"
  QueryASTParser parser;
  auto ast = parser.Parse("((a OR b) AND c) OR d");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);

  auto left = ast->children[0].get();
  EXPECT_EQ(left->type, NodeType::AND);

  EXPECT_EQ(left->children[0]->type, NodeType::OR);
  EXPECT_EQ(left->children[0]->children[0]->term, "a");
  EXPECT_EQ(left->children[0]->children[1]->term, "b");

  EXPECT_EQ(left->children[1]->type, NodeType::TERM);
  EXPECT_EQ(left->children[1]->term, "c");

  EXPECT_EQ(ast->children[1]->type, NodeType::TERM);
  EXPECT_EQ(ast->children[1]->term, "d");
}

TEST(QueryASTTest, MultipleNestedParentheses) {
  // "(((term)))"
  QueryASTParser parser;
  auto ast = parser.Parse("(((term)))");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::TERM);
  EXPECT_EQ(ast->term, "term");
}

TEST(QueryASTTest, ComplexNestedExpression) {
  // "((a AND b) OR (c AND d)) AND NOT e"
  QueryASTParser parser;
  auto ast = parser.Parse("((a AND b) OR (c AND d)) AND NOT e");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);

  // Left side: (a AND b) OR (c AND d)
  auto left = ast->children[0].get();
  EXPECT_EQ(left->type, NodeType::OR);
  EXPECT_EQ(left->children[0]->type, NodeType::AND);
  EXPECT_EQ(left->children[1]->type, NodeType::AND);

  // Right side: NOT e
  auto right = ast->children[1].get();
  EXPECT_EQ(right->type, NodeType::NOT);
  EXPECT_EQ(right->children[0]->term, "e");
}

// ============================================================================
// Error Cases
// ============================================================================

TEST(QueryASTTest, EmptyQuery) {
  QueryASTParser parser;
  auto ast = parser.Parse("");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, WhitespaceOnly) {
  QueryASTParser parser;
  auto ast = parser.Parse("   ");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, UnclosedParenthesis) {
  QueryASTParser parser;
  auto ast = parser.Parse("(a AND b");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, ExtraClosingParenthesis) {
  QueryASTParser parser;
  auto ast = parser.Parse("a AND b)");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, EmptyParentheses) {
  QueryASTParser parser;
  auto ast = parser.Parse("()");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, MismatchedParentheses) {
  QueryASTParser parser;
  auto ast = parser.Parse("((a AND b)");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, UnclosedQuote) {
  QueryASTParser parser;
  auto ast = parser.Parse("\"unclosed");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, OperatorWithoutOperand) {
  QueryASTParser parser;
  auto ast = parser.Parse("AND");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, NotWithoutOperand) {
  QueryASTParser parser;
  auto ast = parser.Parse("NOT");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

TEST(QueryASTTest, RejectsMoreThanSixtyFourTerms) {
  std::string query;
  for (int i = 0; i < 65; ++i) {
    if (!query.empty()) {
      query += " OR ";
    }
    query += "term" + std::to_string(i);
  }

  QueryASTParser parser;
  auto ast = parser.Parse(query);

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError().find("Too many boolean search terms"), std::string::npos);
}

TEST(QueryASTTest, PunctuationIsAcceptedInBooleanOperands) {
  const std::vector<std::string> expressions = {
      "e-mail OR email",
      "foo@example.com OR bar@example.com",
      "v1.2 OR v1.3",
      "c++ OR rust",
  };

  for (const auto& expression : expressions) {
    QueryASTParser parser;
    auto ast = parser.Parse(expression);
    ASSERT_NE(ast, nullptr) << expression << ": " << parser.GetError();
    EXPECT_EQ(ast->type, NodeType::OR) << expression;
  }
}

TEST(QueryASTTest, ControlCharactersRemainInvalidInTerms) {
  QueryASTParser parser;
  auto ast = parser.Parse(std::string("foo") + '\x01' + "bar OR baz");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError().find("Unexpected character"), std::string::npos);
}

TEST(QueryASTTest, VeryLongImplicitAndIsRejectedBeforeBuildingDeepAst) {
  std::string query;
  for (int i = 0; i < 100000; ++i) {
    if (!query.empty()) {
      query += " ";
    }
    query += "term" + std::to_string(i);
  }

  QueryASTParser parser;
  auto ast = parser.Parse(query);

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError().find("Too many boolean search terms"), std::string::npos);
}

TEST(QueryASTTest, TrailingOperator) {
  QueryASTParser parser;
  auto ast = parser.Parse("a AND");

  EXPECT_EQ(ast, nullptr);
  EXPECT_NE(parser.GetError(), "");
}

// ============================================================================
// Case Insensitivity Tests
// ============================================================================

TEST(QueryASTTest, CaseInsensitiveAnd) {
  QueryASTParser parser;
  auto ast = parser.Parse("a and b");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);
}

TEST(QueryASTTest, CaseInsensitiveOr) {
  QueryASTParser parser;
  auto ast = parser.Parse("a or b");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);
}

TEST(QueryASTTest, CaseInsensitiveNot) {
  QueryASTParser parser;
  auto ast = parser.Parse("not a");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::NOT);
}

TEST(QueryASTTest, MixedCase) {
  QueryASTParser parser;
  auto ast = parser.Parse("a AnD b Or c AnD NoT d");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::OR);
}

// ============================================================================
// ToString Tests
// ============================================================================

TEST(QueryASTTest, ToStringSimpleTerm) {
  QueryASTParser parser;
  auto ast = parser.Parse("golang");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->ToString(), "TERM(\"golang\")");
}

TEST(QueryASTTest, ToStringAnd) {
  QueryASTParser parser;
  auto ast = parser.Parse("a AND b");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->ToString(), "AND(TERM(\"a\"), TERM(\"b\"))");
}

TEST(QueryASTTest, ToStringComplexExpression) {
  QueryASTParser parser;
  auto ast = parser.Parse("(a OR b) AND NOT c");

  ASSERT_NE(ast, nullptr);
  std::string result = ast->ToString();
  EXPECT_NE(result.find("AND"), std::string::npos);
  EXPECT_NE(result.find("OR"), std::string::npos);
  EXPECT_NE(result.find("NOT"), std::string::npos);
}

// ============================================================================
// Real-world Query Tests
// ============================================================================

TEST(QueryASTTest, RealWorldQuery1) {
  // "(golang OR python) AND tutorial AND NOT beginner"
  QueryASTParser parser;
  auto ast = parser.Parse("(golang OR python) AND tutorial AND NOT beginner");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);
}

TEST(QueryASTTest, RealWorldQuery2) {
  // "database AND (mysql OR postgresql) AND NOT sqlite"
  QueryASTParser parser;
  auto ast = parser.Parse("database AND (mysql OR postgresql) AND NOT sqlite");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);
}

TEST(QueryASTTest, RealWorldQuery3) {
  // "\"machine learning\" AND (python OR R) AND NOT tensorflow"
  QueryASTParser parser;
  auto ast = parser.Parse("\"machine learning\" AND (python OR R) AND NOT tensorflow");

  ASSERT_NE(ast, nullptr);
  EXPECT_EQ(ast->type, NodeType::AND);
  EXPECT_EQ(ast->children[0]->type, NodeType::AND);
}

TEST(QueryASTParserBugFixTest, DeeplyNestedParensRejected) {
  // 33 levels of nesting should exceed kMaxRecursionDepth (32)
  std::string expr;
  for (int i = 0; i < 33; ++i)
    expr += "(";
  expr += "term";
  for (int i = 0; i < 33; ++i)
    expr += ")";

  QueryASTParser parser;
  auto result = parser.Parse(expr);
  EXPECT_EQ(result, nullptr) << "33 levels of paren nesting should be rejected";
  EXPECT_FALSE(parser.GetError().empty());
}

TEST(QueryASTParserBugFixTest, ModerateParenNestingAccepted) {
  // 31 levels should be within limit
  std::string expr;
  for (int i = 0; i < 31; ++i)
    expr += "(";
  expr += "term";
  for (int i = 0; i < 31; ++i)
    expr += ")";

  QueryASTParser parser;
  auto result = parser.Parse(expr);
  EXPECT_NE(result, nullptr) << "31 levels of paren nesting should be accepted";
}

TEST(QueryASTParserBugFixTest, NestingLimitIsTheSameForParenthesesAndNot) {
  const auto nested = [](size_t depth) { return std::string(depth, '(') + "term" + std::string(depth, ')'); };
  const auto negated = [](size_t depth) {
    std::string expression;
    for (size_t i = 0; i < depth; ++i) {
      expression += "NOT ";
    }
    return expression + "term";
  };
  constexpr size_t kLimit = 32;
  for (const auto& expression : {nested(kLimit), negated(kLimit)}) {
    QueryASTParser parser;
    EXPECT_NE(parser.Parse(expression), nullptr) << expression << ": " << parser.GetError();
  }
  for (const auto& expression : {nested(kLimit + 1), negated(kLimit + 1)}) {
    QueryASTParser parser;
    EXPECT_EQ(parser.Parse(expression), nullptr) << expression;
  }
}

TEST(QueryASTTest, ParenthesesGluedToATermBelongToIt) {
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"b OR f(x)", R"x(OR(TERM("b"), TERM("f(x)")))x"},
      {"(a OR main())", R"x(OR(TERM("a"), TERM("main()")))x"},
      {"a OR f(g(x))", R"x(OR(TERM("a"), TERM("f(g(x))")))x"},
      {"a OR NOT(b)", R"x(OR(TERM("a"), NOT(TERM("b"))))x"},
      {"(a)(b)", R"x(AND(TERM("a"), TERM("b")))x"},
  };
  for (const auto& [expression, tree] : cases) {
    QueryASTParser parser;
    auto ast = parser.Parse(expression);
    ASSERT_NE(ast, nullptr) << expression << ": " << parser.GetError();
    EXPECT_EQ(ast->ToString(), tree) << expression;
  }
}

}  // namespace query
}  // namespace mygramdb
