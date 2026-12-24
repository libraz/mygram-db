/**
 * @file search_boolean_ast.cpp
 * @brief Boolean expressions of the search pipeline: detection, term collection and set evaluation
 */

#include <algorithm>
#include <iterator>
#include <string>
#include <utility>
#include <vector>

#include "query/query_ast.h"
#include "server/search_pipeline.h"
#include "server/search_pipeline_internal.h"

namespace mygramdb::server::search_pipeline {
namespace internal {

bool ContainsBooleanSyntax(const std::string& search_text) {
  query::Tokenizer tokenizer(search_text);
  // Text the tokenizer rejects is still boolean when it carries an operator or a group, so that
  // the expression parser reports it instead of the text being searched literally.
  const auto tokens = tokenizer.Tokenize();
  if (tokenizer.HasGroup()) {
    return true;
  }

  auto is_boolean_operator = [](const query::Token& token) {
    return token.type == query::TokenType::AND || token.type == query::TokenType::OR ||
           token.type == query::TokenType::NOT;
  };
  auto can_end_primary = [](const query::Token& token) {
    return token.type == query::TokenType::TERM || token.type == query::TokenType::RPAREN;
  };
  auto can_start_primary = [&](const query::Token& token) {
    return token.type == query::TokenType::TERM || token.type == query::TokenType::LPAREN || is_boolean_operator(token);
  };

  for (size_t i = 0; i < tokens.size(); ++i) {
    if (!is_boolean_operator(tokens[i])) {
      continue;
    }

    const bool has_previous_term = i > 0 && can_end_primary(tokens[i - 1]);
    const bool has_next_term =
        (i + 1) < tokens.size() && tokens[i + 1].type != query::TokenType::END && can_start_primary(tokens[i + 1]);
    if (has_previous_term || has_next_term) {
      return true;
    }
  }

  return false;
}

const std::string& SemanticSearchExpression(const query::Query& query) {
  return query.search_expression.empty() ? query.search_text : query.search_expression;
}

void CollectAstTerms(const query::QueryNode& node, std::vector<std::string>& terms) {
  if (node.type == query::NodeType::TERM) {
    terms.push_back(node.term);
    return;
  }
  for (const auto& child : node.children) {
    if (child != nullptr) {
      CollectAstTerms(*child, terms);
    }
  }
}

bool ContainsAstNot(const query::QueryNode& node) {
  if (node.type == query::NodeType::NOT) {
    return true;
  }
  return std::any_of(node.children.begin(), node.children.end(),
                     [](const auto& child) { return child != nullptr && ContainsAstNot(*child); });
}

void CollectAstScoringTerms(const query::QueryNode& node, std::vector<std::string>& terms, bool under_not) {
  if (node.type == query::NodeType::NOT) {
    for (const auto& child : node.children) {
      if (child != nullptr) {
        CollectAstScoringTerms(*child, terms, true);
      }
    }
    return;
  }

  if (node.type == query::NodeType::TERM) {
    if (!under_not) {
      terms.push_back(node.term);
    }
    return;
  }

  for (const auto& child : node.children) {
    if (child != nullptr) {
      CollectAstScoringTerms(*child, terms, under_not);
    }
  }
}

bool BooleanAstMatchesExpandedText(const query::QueryNode& node, const AstTermMatcher& term_matches, bool negated) {
  switch (node.type) {
    case query::NodeType::TERM:
      return term_matches(node.term, negated);
    case query::NodeType::AND:
      return std::all_of(node.children.begin(), node.children.end(), [&](const auto& child) {
        return child != nullptr && BooleanAstMatchesExpandedText(*child, term_matches, negated);
      });
    case query::NodeType::OR:
      return std::any_of(node.children.begin(), node.children.end(), [&](const auto& child) {
        return child != nullptr && BooleanAstMatchesExpandedText(*child, term_matches, negated);
      });
    case query::NodeType::NOT:
      if (node.children.empty() || node.children[0] == nullptr) {
        return true;
      }
      return !BooleanAstMatchesExpandedText(*node.children[0], term_matches, /*negated=*/true);
  }
  return false;
}

std::vector<storage::DocId> UnionSortedDocuments(std::vector<storage::DocId> lhs, std::vector<storage::DocId> rhs) {
  if (lhs.empty()) {
    return rhs;
  }
  if (rhs.empty()) {
    return lhs;
  }
  std::vector<storage::DocId> result;
  result.reserve(lhs.size() + rhs.size());
  std::set_union(lhs.begin(), lhs.end(), rhs.begin(), rhs.end(), std::back_inserter(result));
  return result;
}

std::vector<storage::DocId> SubtractSortedDocuments(const std::vector<storage::DocId>& lhs,
                                                    const std::vector<storage::DocId>& rhs) {
  if (rhs.empty()) {
    return lhs;
  }
  std::vector<storage::DocId> result;
  result.reserve(lhs.size());
  std::set_difference(lhs.begin(), lhs.end(), rhs.begin(), rhs.end(), std::back_inserter(result));
  return result;
}

std::vector<storage::DocId> IntersectSortedDocuments(const std::vector<storage::DocId>& lhs,
                                                     const std::vector<storage::DocId>& rhs) {
  std::vector<storage::DocId> result;
  result.reserve(std::min(lhs.size(), rhs.size()));
  std::set_intersection(lhs.begin(), lhs.end(), rhs.begin(), rhs.end(), std::back_inserter(result));
  return result;
}

}  // namespace internal

namespace {

/// Whether a subexpression selects by exclusion rather than by matching.
bool AstYieldsComplement(const query::QueryNode& node) {
  switch (node.type) {
    case query::NodeType::TERM:
      return false;
    case query::NodeType::AND:
      return !node.children.empty() && std::all_of(node.children.begin(), node.children.end(), [](const auto& child) {
        return child != nullptr && AstYieldsComplement(*child);
      });
    case query::NodeType::OR:
      return std::any_of(node.children.begin(), node.children.end(),
                         [](const auto& child) { return child != nullptr && AstYieldsComplement(*child); });
    case query::NodeType::NOT:
      return true;
  }
  return false;
}

/// Whether evaluating a subexpression has to name the corpus outright.
///
/// Only the operand of a NOT must be produced in full, so the corpus is needed
/// exactly when some NOT is applied to something that is itself an exclusion.
bool AstNeedsCorpusDuringEvaluation(const query::QueryNode& node) {
  if (node.type == query::NodeType::NOT) {
    if (node.children.empty() || node.children[0] == nullptr) {
      return false;
    }
    return AstYieldsComplement(*node.children[0]) || AstNeedsCorpusDuringEvaluation(*node.children[0]);
  }
  return std::any_of(node.children.begin(), node.children.end(),
                     [](const auto& child) { return child != nullptr && AstNeedsCorpusDuringEvaluation(*child); });
}

}  // namespace

namespace internal {

bool AstNeedsCorpus(const query::QueryNode& node) {
  return AstYieldsComplement(node) || AstNeedsCorpusDuringEvaluation(node);
}

AstDocumentSet EvaluateBooleanAstExpanded(const query::QueryNode& node, const AstTermSearch& search_term,
                                          const CorpusProvider& corpus, const ExclusionVerifier& verify_exclusion,
                                          bool negated) {
  switch (node.type) {
    case query::NodeType::TERM:
      return {search_term(node.term, negated), false};
    case query::NodeType::AND: {
      std::vector<storage::DocId> matched;
      std::vector<storage::DocId> excluded;
      bool has_matched = false;
      bool has_excluded = false;
      for (const auto& child : node.children) {
        if (child == nullptr) {
          return {};
        }
        auto child_result = EvaluateBooleanAstExpanded(*child, search_term, corpus, verify_exclusion, negated);
        if (child_result.complement) {
          excluded = UnionSortedDocuments(std::move(excluded), std::move(child_result.docs));
          has_excluded = true;
          continue;
        }
        if (!has_matched) {
          matched = std::move(child_result.docs);
          has_matched = true;
        } else {
          matched = IntersectSortedDocuments(matched, child_result.docs);
        }
        if (matched.empty()) {
          break;
        }
      }
      if (has_matched) {
        return {has_excluded ? SubtractSortedDocuments(matched, excluded) : std::move(matched), false};
      }
      // Every child was an exclusion, so the conjunction is itself an
      // exclusion: everything outside the union of what they remove.
      if (has_excluded) {
        return {std::move(excluded), true};
      }
      return {};
    }
    case query::NodeType::OR: {
      std::vector<storage::DocId> matched;
      std::vector<storage::DocId> excluded;
      bool has_excluded = false;
      for (const auto& child : node.children) {
        if (child == nullptr) {
          continue;
        }
        auto child_result = EvaluateBooleanAstExpanded(*child, search_term, corpus, verify_exclusion, negated);
        if (!child_result.complement) {
          matched = UnionSortedDocuments(std::move(matched), std::move(child_result.docs));
          continue;
        }
        if (!has_excluded) {
          excluded = std::move(child_result.docs);
          has_excluded = true;
        } else {
          excluded = IntersectSortedDocuments(excluded, child_result.docs);
        }
      }
      if (!has_excluded) {
        return {std::move(matched), false};
      }
      // A union that contains a complement is itself a complement: only the
      // documents every exclusion removes, and that no positive branch selects,
      // stay out.
      return {SubtractSortedDocuments(excluded, matched), true};
    }
    case query::NodeType::NOT: {
      if (node.children.empty() || node.children[0] == nullptr) {
        return {{}, true};
      }
      auto child_result =
          EvaluateBooleanAstExpanded(*node.children[0], search_term, corpus, verify_exclusion, /*negated=*/true);
      // A negated exclusion is the only shape whose operand cannot be named
      // without the corpus.
      std::vector<storage::DocId> excluded =
          child_result.complement ? SubtractSortedDocuments(corpus(), child_result.docs) : std::move(child_result.docs);
      if (verify_exclusion) {
        excluded = verify_exclusion(excluded, *node.children[0]);
      }
      return {std::move(excluded), true};
    }
  }
  return {};
}

std::vector<storage::DocId> MaterializeAstDocumentSet(AstDocumentSet evaluated, const CorpusProvider& corpus) {
  if (!evaluated.complement) {
    return std::move(evaluated.docs);
  }
  return SubtractSortedDocuments(corpus(), evaluated.docs);
}

}  // namespace internal

}  // namespace mygramdb::server::search_pipeline
