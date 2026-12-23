/**
 * @file query_ast.cpp
 * @brief AST implementation for boolean query expressions
 */

#include "query/query_ast.h"

#include <algorithm>
#include <cctype>
#include <sstream>

#include "index/index.h"
#include "query/query_parser_internal.h"
#include "query/substring_search.h"
#include "storage/document_store.h"
#include "utils/string_utils.h"

namespace mygramdb::query {

using mygram::utils::ToUpper;

// ============================================================================
// QueryNode
// ============================================================================

std::string QueryNode::ToString() const {
  std::ostringstream oss;

  switch (type) {
    case NodeType::TERM:
      oss << "TERM(\"" << term << "\")";
      break;

    case NodeType::NOT:
      oss << "NOT(";
      if (!children.empty()) {
        oss << children[0]->ToString();
      }
      oss << ")";
      break;

    case NodeType::AND:
      oss << "AND(";
      for (size_t i = 0; i < children.size(); ++i) {
        if (i > 0) {
          oss << ", ";
        }
        oss << children[i]->ToString();
      }
      oss << ")";
      break;

    case NodeType::OR:
      oss << "OR(";
      for (size_t i = 0; i < children.size(); ++i) {
        if (i > 0) {
          oss << ", ";
        }
        oss << children[i]->ToString();
      }
      oss << ")";
      break;
  }

  return oss.str();
}

std::vector<index::DocId> QueryNode::Evaluate(const index::Index& index, const storage::DocumentStore& doc_store,
                                              const std::vector<index::DocId>* all_docs) const {
  using index::DocId;

  switch (type) {
    case NodeType::TERM: {
      // Normalize search term before searching (must match index normalization)
      std::string normalized_term = index.NormalizeText(term);

      // Generate n-grams from the normalized term
      int ngram_size = index.GetNgramSize();
      int kanji_ngram_size = index.GetKanjiNgramSize();
      bool cross_boundary = index.GetCrossBoundaryNgrams();
      auto ngrams = mygram::utils::GenerateQueryNgrams(normalized_term, ngram_size, kanji_ngram_size, cross_boundary);

      // If no n-grams are generated (e.g. a 1-char term with bigram indexing),
      // fall back to normalized substring search so boolean routes match the
      // plain search pipeline behavior when texts are stored.
      if (ngrams.empty()) {
        return SearchNormalizedSubstring(normalized_term, doc_store);
      }

      // Search using generated n-grams
      return index.SearchAnd(ngrams);
    }

    case NodeType::AND: {
      // Collect terms from all children and perform AND search
      std::vector<std::string> terms;
      std::vector<DocId> current_result;
      bool first = true;

      for (const auto& child : children) {
        auto child_result = child->Evaluate(index, doc_store, all_docs);

        if (first) {
          current_result = std::move(child_result);
          first = false;
        } else {
          // Intersect with previous results
          std::vector<DocId> intersection;
          std::set_intersection(current_result.begin(), current_result.end(), child_result.begin(), child_result.end(),
                                std::back_inserter(intersection));
          current_result = std::move(intersection);
        }

        // Early termination if result is empty
        if (current_result.empty()) {
          break;
        }
      }

      return current_result;
    }

    case NodeType::OR: {
      std::vector<DocId> result;

      for (const auto& child : children) {
        auto child_result = child->Evaluate(index, doc_store, all_docs);
        result.insert(result.end(), child_result.begin(), child_result.end());
      }

      std::sort(result.begin(), result.end());
      result.erase(std::unique(result.begin(), result.end()), result.end());
      return result;
    }

    case NodeType::NOT: {
      if (children.empty()) {
        return {};
      }

      // Use pre-computed all_docs if available, otherwise compute once
      std::vector<DocId> all_docs_local;
      const std::vector<DocId>* docs_ptr = all_docs;
      if (docs_ptr == nullptr) {
        all_docs_local = doc_store.GetAllDocIds();
        docs_ptr = &all_docs_local;
      }

      // Get documents matching the child expression (pass all_docs through)
      auto exclude_docs = children[0]->Evaluate(index, doc_store, docs_ptr);

      // Return complement (all_docs - exclude_docs)
      std::vector<DocId> result;
      std::set_difference(docs_ptr->begin(), docs_ptr->end(), exclude_docs.begin(), exclude_docs.end(),
                          std::back_inserter(result));

      return result;
    }
  }

  return {};
}

// ============================================================================
// Tokenizer
// ============================================================================

Tokenizer::Tokenizer(std::string input) : input_(std::move(input)) {}

void Tokenizer::SkipWhitespace() {
  while (pos_ < input_.size()) {
    size_t char_len = 0;
    if (!mygram::utils::IsUnicodeWhitespace(input_, pos_, char_len)) {
      break;
    }
    pos_ += char_len;
  }
}

bool Tokenizer::IsTermChar(size_t pos) const {
  // Boolean syntax is delimited only by whitespace, parentheses, and quotes.
  // All other characters, including ASCII punctuation in e-mail addresses,
  // versions, and language names such as "c++", are literal term characters.
  // Checked via IsUnicodeWhitespace (not a bare std::isspace byte test) so a
  // multi-byte separator like U+3000 is recognized from its leading byte,
  // matching the TCP tokenizer this parser must agree with.
  size_t whitespace_len = 0;
  if (mygram::utils::IsUnicodeWhitespace(input_, pos, whitespace_len)) {
    return false;
  }
  const char character = input_[pos];
  const auto byte = static_cast<unsigned char>(character);
  return std::iscntrl(byte) == 0 && character != '(' && character != ')' && character != '"' && character != '\'';
}

std::string Tokenizer::ReadQuotedString(char quote_char) {
  std::string result;
  pos_++;  // Skip opening quote

  bool escape_next = false;
  while (pos_ < input_.size()) {
    char character = input_[pos_];

    if (escape_next) {
      // Handle escape sequences
      switch (character) {
        case 'n':
          result += '\n';
          break;
        case 't':
          result += '\t';
          break;
        case 'r':
          result += '\r';
          break;
        case '\\':
          result += '\\';
          break;
        case '"':
          result += '"';
          break;
        case '\'':
          result += '\'';
          break;
        default:
          result += character;
          break;
      }
      escape_next = false;
      pos_++;
      continue;
    }

    if (character == '\\') {
      escape_next = true;
      pos_++;
      continue;
    }

    if (character == quote_char) {
      pos_++;  // Skip closing quote
      return result;
    }

    result += character;
    pos_++;
  }

  // Unclosed quote
  SetError(std::string("Unclosed quote: ") + quote_char);
  return "";
}

namespace {

bool IsOperatorKeyword(std::string_view word) {
  return internal::EqualsIgnoreCase(word, "AND") || internal::EqualsIgnoreCase(word, "OR") ||
         internal::EqualsIgnoreCase(word, "NOT");
}

}  // namespace

size_t Tokenizer::GluedGroupEnd(size_t open_pos) const {
  int depth = 0;
  for (size_t pos = open_pos; pos < input_.size(); ++pos) {
    if (input_[pos] == '(') {
      ++depth;
    } else if (input_[pos] == ')') {
      if (--depth == 0) {
        return pos + 1;
      }
    } else if (!IsTermChar(pos)) {
      break;
    }
  }
  return open_pos;
}

std::string Tokenizer::ReadTerm() {
  const size_t start = pos_;
  while (pos_ < input_.size()) {
    if (IsTermChar(pos_)) {
      ++pos_;
      continue;
    }
    // "main()" and "f(x)" are one term; "NOT(x)" keeps its operator.
    const std::string_view read = std::string_view(input_).substr(start, pos_ - start);
    if (input_[pos_] != '(' || IsOperatorKeyword(read)) {
      break;
    }
    const size_t group_end = GluedGroupEnd(pos_);
    if (group_end == pos_) {
      break;
    }
    pos_ = group_end;
  }
  return input_.substr(start, pos_ - start);
}

std::vector<Token> Tokenizer::Tokenize() {
  std::vector<Token> tokens;
  error_.clear();
  has_group_ = false;

  while (pos_ < input_.size()) {
    const size_t before_whitespace = pos_;
    SkipWhitespace();

    if (pos_ >= input_.size()) {
      break;
    }

    char character = input_[pos_];

    // Parentheses
    if (character == '(') {
      has_group_ = has_group_ || pos_ == 0 || pos_ > before_whitespace;
      tokens.emplace_back(TokenType::LPAREN);
      pos_++;
      continue;
    }

    if (character == ')') {
      tokens.emplace_back(TokenType::RPAREN);
      pos_++;
      continue;
    }

    // Quoted string
    if (character == '"' || character == '\'') {
      std::string term = ReadQuotedString(character);
      if (!error_.empty()) {
        return tokens;  // Error already set
      }
      tokens.emplace_back(TokenType::TERM, term);
      continue;
    }

    // Unquoted term or keyword
    if (IsTermChar(pos_)) {
      std::string term = ReadTerm();
      std::string upper_term = ToUpper(term);

      if (upper_term == "AND") {
        tokens.emplace_back(TokenType::AND, term);
      } else if (upper_term == "OR") {
        tokens.emplace_back(TokenType::OR, term);
      } else if (upper_term == "NOT") {
        tokens.emplace_back(TokenType::NOT, term);
      } else {
        tokens.emplace_back(TokenType::TERM, term);
      }
      continue;
    }

    // Unknown character. Keep reading so the caller still sees the operators after it.
    if (error_.empty()) {
      SetError(std::string("Unexpected character: '") + character + "'");
    }
    ++pos_;
  }

  tokens.emplace_back(TokenType::END);
  return tokens;
}

// ============================================================================
// QueryASTParser
// ============================================================================

std::unique_ptr<QueryNode> QueryASTParser::Parse(const std::string& query_str) {
  error_.clear();
  pos_ = 0;
  recursion_depth_ = 0;
  term_count_ = 0;

  // Tokenize input
  Tokenizer tokenizer(query_str);
  tokens_ = tokenizer.Tokenize();

  if (!tokenizer.GetError().empty()) {
    error_ = tokenizer.GetError();
    return nullptr;
  }

  if (tokens_.empty() || tokens_[0].type == TokenType::END) {
    SetError("Empty query");
    return nullptr;
  }

  // Parse expression
  auto root = ParseOrExpr();

  if (!error_.empty()) {
    return nullptr;
  }

  // Check for trailing tokens
  if (!Match(TokenType::END)) {
    SetError("Unexpected token after expression");
    return nullptr;
  }

  return root;
}

const Token& QueryASTParser::CurrentToken() const {
  if (pos_ < tokens_.size()) {
    return tokens_[pos_];
  }
  static const Token kEndToken(TokenType::END);
  return kEndToken;
}

void QueryASTParser::Advance() {
  if (pos_ < tokens_.size()) {
    pos_++;
  }
}

bool QueryASTParser::Match(TokenType type) const {
  return CurrentToken().type == type;
}

bool QueryASTParser::Consume(TokenType type) {
  if (Match(type)) {
    Advance();
    return true;
  }
  return false;
}

bool QueryASTParser::Expect(TokenType type, const std::string& error_msg) {
  if (Match(type)) {
    Advance();
    return true;
  }
  SetError(error_msg);
  return false;
}

std::unique_ptr<QueryNode> QueryASTParser::ParseOrExpr() {
  // or_expr → and_expr (OR and_expr)*
  auto left = ParseAndExpr();
  if (!left || !error_.empty()) {
    return nullptr;
  }

  while (Match(TokenType::OR)) {
    Advance();

    auto right = ParseAndExpr();
    if (!right || !error_.empty()) {
      return nullptr;
    }

    auto or_node = std::make_unique<QueryNode>(NodeType::OR);
    or_node->children.push_back(std::move(left));
    or_node->children.push_back(std::move(right));
    left = std::move(or_node);
  }

  return left;
}

std::unique_ptr<QueryNode> QueryASTParser::ParseAndExpr() {
  // and_expr → not_expr ((AND)? not_expr)*
  auto left = ParseNotExpr();
  if (!left || !error_.empty()) {
    return nullptr;
  }

  while (Match(TokenType::AND) || Match(TokenType::NOT) || Match(TokenType::TERM) || Match(TokenType::LPAREN)) {
    const bool explicit_and = Match(TokenType::AND);
    if (explicit_and) {
      Advance();
    }

    auto right = ParseNotExpr();
    if (!right || !error_.empty()) {
      return nullptr;
    }

    auto and_node = std::make_unique<QueryNode>(NodeType::AND);
    and_node->children.push_back(std::move(left));
    and_node->children.push_back(std::move(right));
    left = std::move(and_node);
  }

  return left;
}

std::unique_ptr<QueryNode> QueryASTParser::ParseNotExpr() {
  // not_expr → NOT not_expr | primary
  if (Match(TokenType::NOT)) {
    if (recursion_depth_ >= kMaxRecursionDepth) {
      SetError("Query too deeply nested (maximum depth: " + std::to_string(kMaxRecursionDepth) + ")");
      return nullptr;
    }
    Advance();

    ++recursion_depth_;
    auto child = ParseNotExpr();
    --recursion_depth_;

    if (!child || !error_.empty()) {
      return nullptr;
    }

    auto not_node = std::make_unique<QueryNode>(NodeType::NOT);
    not_node->children.push_back(std::move(child));
    return not_node;
  }

  return ParsePrimary();
}

std::unique_ptr<QueryNode> QueryASTParser::ParsePrimary() {
  // primary → TERM | '(' or_expr ')'

  if (Match(TokenType::TERM)) {
    ++term_count_;
    if (term_count_ > kMaxTermCount) {
      SetError("Too many boolean search terms (maximum: " + std::to_string(kMaxTermCount) + ")");
      return nullptr;
    }
    std::string term = CurrentToken().value;
    Advance();
    return std::make_unique<QueryNode>(term);
  }

  if (Match(TokenType::LPAREN)) {
    Advance();

    ++recursion_depth_;
    if (recursion_depth_ >= kMaxRecursionDepth) {
      SetError("Maximum expression nesting depth exceeded");
      --recursion_depth_;
      return nullptr;
    }

    auto expr = ParseOrExpr();
    --recursion_depth_;
    if (!expr || !error_.empty()) {
      return nullptr;
    }

    if (!Expect(TokenType::RPAREN, "Expected closing parenthesis ')'")) {
      return nullptr;
    }

    return expr;
  }

  SetError("Expected term or opening parenthesis '('");
  return nullptr;
}

}  // namespace mygramdb::query
