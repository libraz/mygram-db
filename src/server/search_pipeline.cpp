/**
 * @file search_pipeline.cpp
 * @brief Shared search pipeline implementation
 */

#include "server/search_pipeline.h"

#include <roaring/roaring.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <sstream>
#include <unordered_map>
#include <unordered_set>
#include <variant>

#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "config/config.h"
#include "index/bm25_scorer.h"
#include "query/highlighter.h"
#include "query/query_ast.h"
#include "query/query_normalizer.h"
#include "query/result_sorter.h"
#include "query/substring_search.h"
#include "query/synonym_dictionary.h"
#include "server/server_types.h"
#include "storage/filter_index.h"
#include "utils/comparison_utils.h"
#include "utils/constants.h"
#include "utils/edit_distance.h"
#include "utils/roaring_bitmap_ptr.h"
#include "utils/string_utils.h"

namespace mygramdb::server::search_pipeline {

namespace {

/// Check if verify_text should be applied based on mode and search terms
/// @param verify_mode The verify_text config value ("off", "ascii", "all")
/// @param terms_begin Iterator to first term
/// @param terms_end Iterator past last term
/// @return true if verify_text should be applied
template <typename Iter>
bool ShouldApplyVerifyText(const std::string& verify_mode, Iter terms_begin, Iter terms_end) {
  if (verify_mode == "off") {
    return false;
  }
  if (verify_mode == "all") {
    return true;
  }
  if (verify_mode == "ascii") {
    for (auto it = terms_begin; it != terms_end; ++it) {
      for (unsigned char ch : *it) {
        if (ch >= mygram::constants::kFirstNonAsciiByte) {
          return false;
        }
      }
    }
    return true;
  }
  return false;
}

/// Overload for a flat vector of terms
bool ShouldApplyVerifyText(const std::string& verify_mode, const std::vector<std::string>& terms) {
  return ShouldApplyVerifyText(verify_mode, terms.begin(), terms.end());
}

bool HasUncoveredHybridFragment(std::string_view normalized_term, int ngram_size, int kanji_ngram_size,
                                bool cross_boundary_ngrams) {
  if (normalized_term.empty() || kanji_ngram_size <= 0) {
    return false;
  }

  const int ascii_ngram_size = ngram_size > 0 ? ngram_size : 2;
  if (ascii_ngram_size <= 0) {
    return false;
  }

  auto codepoints = mygram::utils::Utf8ToCodepoints(normalized_term);
  if (codepoints.size() < 2) {
    return false;
  }

  bool has_cjk = false;
  bool has_non_cjk = false;
  for (uint32_t codepoint : codepoints) {
    if (mygram::utils::IsCJKIdeograph(codepoint)) {
      has_cjk = true;
    } else {
      has_non_cjk = true;
    }
  }
  if (!has_cjk || !has_non_cjk) {
    return false;
  }

  std::vector<bool> covered(codepoints.size(), false);
  for (size_t i = 0; i < codepoints.size(); ++i) {
    const bool start_is_cjk = mygram::utils::IsCJKIdeograph(codepoints[i]);
    const int term_ngram_size = start_is_cjk ? kanji_ngram_size : ascii_ngram_size;
    if (term_ngram_size <= 0 || i + static_cast<size_t>(term_ngram_size) > codepoints.size()) {
      continue;
    }

    if (!cross_boundary_ngrams) {
      bool boundary_crossed = false;
      for (int j = 1; j < term_ngram_size; ++j) {
        if (mygram::utils::IsCJKIdeograph(codepoints[i + static_cast<size_t>(j)]) != start_is_cjk) {
          boundary_crossed = true;
          break;
        }
      }
      if (boundary_crossed) {
        continue;
      }
    }

    for (int j = 0; j < term_ngram_size; ++j) {
      covered[i + static_cast<size_t>(j)] = true;
    }
  }

  return std::any_of(covered.begin(), covered.end(), [](bool is_covered) { return !is_covered; });
}

bool RequiresExactTextForHybridFragments(const std::vector<std::string>& terms, index::Index* current_index,
                                         int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams) {
  if (current_index == nullptr) {
    return false;
  }
  for (const auto& term : terms) {
    const auto normalized = current_index->NormalizeText(term);
    if (HasUncoveredHybridFragment(normalized, ngram_size, kanji_ngram_size, cross_boundary_ngrams)) {
      return true;
    }
  }
  return false;
}

/// Every variant of every group. The verify_text mode and the hybrid-fragment guard are decided on
/// these wherever synonyms are expanded, whichever path executes the query.
std::vector<std::string> FlattenSynonymVariants(const std::vector<SynonymTermGroup>& groups) {
  std::vector<std::string> variants;
  for (const auto& group : groups) {
    variants.insert(variants.end(), group.normalized_terms.begin(), group.normalized_terms.end());
  }
  return variants;
}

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

void CollectAstScoringTerms(const query::QueryNode& node, std::vector<std::string>& terms, bool under_not = false) {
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

/// A term whose n-grams exist but carry no postings must not be cached: the
/// next document may populate that posting list, and a cached empty result
/// would mask it until an n-gram invalidation arrives for an n-gram the entry
/// never registered.
///
/// A term shorter than the n-gram size is a different case. It produces no
/// n-grams at all and is answered by a linear substring scan over every stored
/// text, so it can never be reached through n-gram invalidation — but the
/// caller registers such entries for invalidation on any text change in the
/// table, which is a strictly wider trigger. Vetoing them anyway is what made
/// repeated short-term queries rescan the whole corpus every time.
bool ContainsEmptyPostingTerm(const std::vector<SearchTermInfo>& term_infos, bool invalidate_on_any_text_change) {
  return std::any_of(term_infos.begin(), term_infos.end(), [&](const SearchTermInfo& term_info) {
    // NOT-term infos are registered for cache invalidation only; an empty
    // posting list is their normal state and must not block caching.
    if (term_info.is_not_term) {
      return false;
    }
    if (term_info.ngrams.empty()) {
      return term_info.normalized_term.empty() || !invalidate_on_any_text_change;
    }
    return term_info.estimated_size == 0 || term_info.estimated_size == std::numeric_limits<size_t>::max();
  });
}

/// Whether a completed result may be cached. An entry invalidated by every text change in the table
/// cannot outlive the document that would populate an empty posting list.
bool IsCacheAdmissible(const std::vector<SearchTermInfo>& term_infos, bool invalidate_on_any_text_change) {
  return invalidate_on_any_text_change || !ContainsEmptyPostingTerm(term_infos, invalidate_on_any_text_change);
}

bool RequiresSubstringFallback(const std::vector<SearchTermInfo>& term_infos) {
  return std::any_of(term_infos.begin(), term_infos.end(), [](const SearchTermInfo& term_info) {
    return term_info.ngrams.empty() && !term_info.normalized_term.empty();
  });
}

std::optional<mygram::utils::Error> SubstringFallbackError(const std::vector<SearchTermInfo>& term_infos,
                                                           const storage::DocumentStore* doc_store) {
  // Production stores retain normalized text in every verify_text mode. Keep
  // this guard for stores that explicitly disable retention.
  if (doc_store == nullptr || doc_store->IsStoreTextsEnabled() || !RequiresSubstringFallback(term_infos)) {
    return std::nullopt;
  }
  return mygram::utils::MakeError(
      mygram::utils::ErrorCode::kIndexNotFound,
      "Query term is too short for n-gram search and requires normalized text for substring fallback. "
      "memory.verify_text controls substring post-filtering only; it does not enable text retention.");
}

/// Term callbacks of the boolean evaluators receive the term and whether it stands under a NOT.
/// FUZZY widens what a positive term matches, never what a NOT removes, so negated terms match exactly.
using AstTermMatcher = std::function<bool(const std::string& term, bool negated)>;
using AstTermSearch = std::function<std::vector<storage::DocId>(const std::string& term, bool negated)>;

bool BooleanAstMatchesExpandedText(const query::QueryNode& node, const AstTermMatcher& term_matches,
                                   bool negated = false) {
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
  std::vector<storage::DocId> result;
  result.reserve(lhs.size() + rhs.size());
  std::set_union(lhs.begin(), lhs.end(), rhs.begin(), rhs.end(), std::back_inserter(result));
  return result;
}

/// Narrows an exclusion set to the documents whose stored text really satisfies
/// the negated subexpression. Empty when the verification policy is off.
using ExclusionVerifier =
    std::function<std::vector<storage::DocId>(const std::vector<storage::DocId>&, const query::QueryNode&)>;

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

/// The documents a subexpression selects, possibly named by what it excludes.
///
/// `docs` is the selection itself when `complement` is false, and the documents
/// removed from the corpus when it is true. A NOT is a complement, and naming a
/// complement outright means producing every document in the table -- an
/// allocation and a sort proportional to the corpus, on every request. Carrying
/// the exclusion instead lets the enclosing AND subtract it from the matches it
/// already has, which is what the flat NOT clause does.
struct AstDocumentSet {
  std::vector<storage::DocId> docs;
  bool complement = false;
};

/// Supplies the corpus to the shapes that genuinely need it.
using CorpusProvider = std::function<const std::vector<storage::DocId>&()>;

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

/// Whether answering a query requires enumerating the table at all.
bool AstNeedsCorpus(const query::QueryNode& node) {
  return AstYieldsComplement(node) || AstNeedsCorpusDuringEvaluation(node);
}

AstDocumentSet EvaluateBooleanAstExpanded(const query::QueryNode& node, const AstTermSearch& search_term,
                                          const CorpusProvider& corpus,
                                          const ExclusionVerifier& verify_exclusion = nullptr, bool negated = false) {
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

/// Resolve a subexpression result to the documents it selects.
std::vector<storage::DocId> MaterializeAstDocumentSet(AstDocumentSet evaluated, const CorpusProvider& corpus) {
  if (!evaluated.complement) {
    return std::move(evaluated.docs);
  }
  return SubtractSortedDocuments(corpus(), evaluated.docs);
}

/// Keep the candidates whose stored normalized text satisfies @p matches.
///
/// Text is materialized in bounded chunks rather than for the whole candidate
/// set at once, so peak memory does not scale with the number of candidates.
/// Documents with no stored text are kept, so a snapshot restored without text
/// storage cannot turn a hit into a miss.
std::vector<storage::DocId> RetainCandidatesMatchingText(const std::vector<storage::DocId>& candidates,
                                                         const storage::DocumentStore* doc_store,
                                                         const std::function<bool(const std::string&)>& matches) {
  std::vector<storage::DocId> verified;
  if (candidates.empty() || doc_store == nullptr) {
    return verified;
  }
  verified.reserve(candidates.size());
  doc_store->VisitNormalizedTextsFor(candidates, storage::DocumentStore::kSelectedNormalizedTextChunkSize,
                                     [&](size_t /*index*/, storage::DocId doc_id, const std::string* text) {
                                       if (text == nullptr || matches(*text)) {
                                         verified.push_back(doc_id);
                                       }
                                       return true;
                                     });
  return verified;
}

std::vector<std::string> NormalizeTerms(const std::vector<std::string>& terms, index::Index* current_index) {
  std::vector<std::string> normalized_terms;
  normalized_terms.reserve(terms.size());
  for (const auto& term : terms) {
    normalized_terms.push_back(current_index->NormalizeText(term));
  }
  return normalized_terms;
}

/// Predicate accepting a text that contains every normalized term (AND).
auto MakeAllTermsPresentMatcher(std::vector<std::string> normalized_terms) {
  return [terms = std::move(normalized_terms)](const std::string& text) {
    return std::all_of(terms.begin(), terms.end(),
                       [&](const std::string& term) { return text.find(term) != std::string::npos; });
  };
}

/// The one FUZZY text matcher: a normalized term is present exactly or within
/// max_distance edits. Every FUZZY verification, flat or boolean, decides
/// through here.
bool FuzzyTermPresent(const std::string& text, const std::string& normalized_term, uint32_t max_distance) {
  // Exact substring match first; it is cheaper than edit distance.
  return text.find(normalized_term) != std::string::npos ||
         mygram::utils::ContainsFuzzyMatch(text, normalized_term, max_distance);
}

/// Predicate accepting a text where every normalized term is present per
/// FuzzyTermPresent. The FUZZY path's hybrid-fragment guard must use this
/// instead of MakeAllTermsPresentMatcher: an exact-only matcher would reject a
/// candidate that only n-gram-intersected because it is a genuine fuzzy
/// match, contradicting FUZZY's own matching semantics.
auto MakeAllTermsFuzzyPresentMatcher(std::vector<std::string> normalized_terms, uint32_t max_distance) {
  return [terms = std::move(normalized_terms), max_distance](const std::string& text) {
    return std::all_of(terms.begin(), terms.end(),
                       [&](const std::string& term) { return FuzzyTermPresent(text, term, max_distance); });
  };
}

/// Predicate accepting a text that contains at least one of the normalized
/// terms (OR).
auto MakeAnyTermPresentMatcher(std::vector<std::string> normalized_terms) {
  return [terms = std::move(normalized_terms)](const std::string& text) {
    return std::any_of(terms.begin(), terms.end(),
                       [&](const std::string& term) { return text.find(term) != std::string::npos; });
  };
}

/// Predicate accepting a text that contains at least one term of every synonym
/// group (OR within a group, AND across groups).
auto MakeSynonymGroupsMatcher(const std::vector<SynonymTermGroup>& synonym_groups) {
  return [&synonym_groups](const std::string& text) {
    return std::all_of(synonym_groups.begin(), synonym_groups.end(), [&](const auto& group) {
      return std::any_of(group.normalized_terms.begin(), group.normalized_terms.end(),
                         [&](const std::string& term) { return text.find(term) != std::string::npos; });
    });
  };
}

/// Reject candidates that only satisfy the partial n-gram coverage of a term
/// mixing CJK and non-CJK characters.
///
/// When kanji_ngram_size differs from ngram_size, such a term leaves fragments
/// that generate no n-gram, so an n-gram intersection returns documents that do
/// not contain the term. Every path producing candidates from an intersection
/// routes through here so the rule lives in one place. It is deliberately not
/// gated on memory.verify_text, which selects precision/performance rather than
/// correctness.
///
/// @param terms Terms deciding whether the guard applies (non-normalized or
///        already normalized; normalization is idempotent)
/// @param make_text_matches Factory for the path-specific exact-substring
///        predicate, invoked only when the guard applies so that paths do not
///        pay for normalization they will not use
template <typename MatcherFactory>
std::vector<storage::DocId> EnforceExactTextForHybridFragments(std::vector<storage::DocId> results,
                                                               const std::vector<std::string>& terms,
                                                               index::Index* current_index,
                                                               storage::DocumentStore* doc_store, int ngram_size,
                                                               int kanji_ngram_size, bool cross_boundary_ngrams,
                                                               MatcherFactory make_text_matches) {
  if (results.empty() ||
      !RequiresExactTextForHybridFragments(terms, current_index, ngram_size, kanji_ngram_size, cross_boundary_ngrams)) {
    return results;
  }
  return RetainCandidatesMatchingText(results, doc_store, make_text_matches());
}

std::vector<storage::DocId> PostFilterByBooleanText(const std::vector<storage::DocId>& candidates,
                                                    const query::QueryNode& ast,
                                                    const std::unordered_map<std::string, SearchTermInfo>& term_infos,
                                                    storage::DocumentStore* doc_store) {
  return RetainCandidatesMatchingText(candidates, doc_store, [&](const std::string& text) {
    auto term_matches = [&](const std::string& term, bool /*negated*/) {
      auto info_iter = term_infos.find(term);
      return info_iter != term_infos.end() && !info_iter->second.normalized_term.empty() &&
             text.find(info_iter->second.normalized_term) != std::string::npos;
    };
    return BooleanAstMatchesExpandedText(ast, term_matches);
  });
}

/// Intersect accumulator with new sorted results (AND semantics).
/// On first call (is_first=true), moves new_results into accumulator.
/// Returns false if accumulator becomes empty (and is_first is false).
bool IntersectSorted(std::vector<storage::DocId>& accumulator, std::vector<storage::DocId>&& new_results,
                     bool& is_first) {
  if (is_first) {
    accumulator = std::move(new_results);
    is_first = false;
  } else if (!accumulator.empty() && !new_results.empty()) {
    std::vector<storage::DocId> intersection;
    intersection.reserve(std::min(accumulator.size(), new_results.size()));
    std::set_intersection(accumulator.begin(), accumulator.end(), new_results.begin(), new_results.end(),
                          std::back_inserter(intersection));
    accumulator = std::move(intersection);
  } else {
    accumulator.clear();
  }
  return !accumulator.empty();
}

std::vector<storage::DocId> SearchTermDocuments(const SearchTermInfo& term_info, index::Index* current_index,
                                                storage::DocumentStore* current_doc_store) {
  if (term_info.scanned_docs != nullptr) {
    return *term_info.scanned_docs;
  }
  if (term_info.ngrams.empty()) {
    return current_doc_store != nullptr
               ? query::SearchNormalizedSubstring(term_info.normalized_term, *current_doc_store)
               : std::vector<storage::DocId>{};
  }
  return current_index->SearchAnd(term_info.ngrams);
}

/// Candidates for one term under FUZZY, shared by the flat and boolean paths.
///
/// A term too short for n-grams takes the same substring scan the non-fuzzy
/// path uses, so FUZZY stays a superset of the plain result. Otherwise the
/// term needs max(1, |ngrams| - max_distance * n) of its n-grams, where n is
/// the code point length of its longest n-gram: one edit touches at most that many.
std::vector<storage::DocId> FuzzyTermDocuments(const SearchTermInfo& term_info, uint32_t max_distance,
                                               index::Index* current_index, storage::DocumentStore* current_doc_store) {
  if (term_info.ngrams.empty()) {
    return SearchTermDocuments(term_info, current_index, current_doc_store);
  }
  size_t longest_ngram = 0;
  for (const auto& ngram : term_info.ngrams) {
    longest_ngram = std::max(longest_ngram, mygram::utils::CountCodePoints(ngram));
  }
  const size_t drop = static_cast<size_t>(max_distance) * longest_ngram;
  const size_t threshold = term_info.ngrams.size() > drop ? term_info.ngrams.size() - drop : 1;
  return current_index->SearchByThreshold(term_info.ngrams, threshold);
}

/// Synonym dictionary terms are expanded with, positive and NOT alike. FUZZY
/// takes precedence over synonyms on every path.
const query::SynonymDictionary* TermExpansionSynonyms(const query::SynonymDictionary* synonym_dict, bool fuzzy) {
  return fuzzy ? nullptr : synonym_dict;
}

SynonymTermGroup ExpandNormalizedTermWithSynonyms(std::string_view normalized,
                                                  const query::SynonymDictionary* synonym_dict,
                                                  index::Index* current_index, int ngram_size, int kanji_ngram_size,
                                                  bool cross_boundary_ngrams);

/// Decide whether NOT terms must be confirmed against stored text, using the
/// same verification policy the positive terms of the path are judged by.
bool ShouldVerifyExclusions(const config::Config* full_config, const std::vector<std::string>& positive_terms,
                            const std::vector<std::string>& not_terms) {
  if (full_config == nullptr || not_terms.empty()) {
    return false;
  }
  std::vector<std::string> terms = positive_terms;
  terms.insert(terms.end(), not_terms.begin(), not_terms.end());
  return ShouldApplyVerifyText(full_config->memory.verify_text, terms);
}

/// Apply NOT filter and column filters (shared by all Execute* functions)
void ApplyNotAndFilters(SearchPipelineResult& result, const query::Query& query, index::Index* current_index,
                        storage::DocumentStore* current_doc_store, int ngram_size, int kanji_ngram_size,
                        bool cross_boundary, const query::SynonymDictionary* synonym_dict = nullptr,
                        const std::unordered_map<std::string, SearchTermInfo>* precomputed_infos = nullptr,
                        bool verify_exclusions = false) {
  if (!query.not_terms.empty()) {
    result.results =
        ApplyNotFilter(result.results, query.not_terms, current_index, current_doc_store, ngram_size, kanji_ngram_size,
                       cross_boundary, synonym_dict, precomputed_infos, verify_exclusions);
  }
  result.after_not = result.results.size();
  if (!query.filters.empty()) {
    result.results = ApplyFiltersWithBitmap(result.results, query.filters, current_doc_store);
  }
  result.after_filters = result.results.size();
}

}  // namespace

query::Query BuildCanonicalCacheQuery(const query::Query& query, const FullPipelineParams& params) {
  query::Query cache_query = query;
  cache_query.cache_key.reset();
  cache_query.cache_key_discriminator.clear();

  auto text_normalizer = [&params](std::string_view text) {
    return params.current_index != nullptr ? params.current_index->NormalizeText(text) : std::string(text);
  };
  cache::CacheSemanticContext semantic_context;
  // The key is built from the parsed tree, not re-normalized raw text, so
  // expressions that fold to the same text but parse differently (for example
  // full-width parentheses) get distinct keys.
  query::QueryASTParser ast_parser;
  std::unique_ptr<query::QueryNode> boolean_ast;
  if (ContainsBooleanSyntax(SemanticSearchExpression(query))) {
    semantic_context.execution_mode = cache::CacheExecutionMode::kBooleanAst;
    boolean_ast = ast_parser.Parse(SemanticSearchExpression(query));
  } else if (query.fuzzy_max_distance.has_value()) {
    semantic_context.execution_mode = cache::CacheExecutionMode::kFuzzy;
  } else if (params.synonym_dict != nullptr) {
    semantic_context.execution_mode = cache::CacheExecutionMode::kSynonym;
  }
  if (params.full_config != nullptr) {
    semantic_context.verification_policy = params.full_config->memory.verify_text;
  }
  if (params.synonym_dict != nullptr) {
    semantic_context.synonym_revision = params.synonym_dict->Revision();
  }

  const std::string normalized =
      cache::QueryNormalizer::Normalize(cache_query, text_normalizer, semantic_context, boolean_ast.get());
  if (!normalized.empty()) {
    const cache::CacheKey key = cache::CacheKeyGenerator::Generate(normalized);
    cache_query.cache_key = std::make_pair(key.hash_high, key.hash_low);
    cache_query.cache_key_discriminator = normalized;
    cache_query.cache_key_is_canonical = true;
  }

  return cache_query;
}

namespace {

bool HasInvalidUtf8SearchTerm(const query::Query& query) {
  if (!query.search_text.empty() && !mygram::utils::IsValidUtf8(query.search_text)) {
    return true;
  }
  for (const auto& term : query.and_terms) {
    if (!mygram::utils::IsValidUtf8(term)) {
      return true;
    }
  }
  for (const auto& term : query.not_terms) {
    if (!mygram::utils::IsValidUtf8(term)) {
      return true;
    }
  }
  return false;
}

void PopulateTermDocumentFrequency(SearchTermInfo& term_info, index::Index* current_index,
                                   const storage::DocumentStore* current_doc_store) {
  term_info.term_doc_freq = 0;
  term_info.term_doc_freq_computed = current_doc_store != nullptr;
  if (current_doc_store == nullptr) {
    return;
  }
  if (term_info.ngrams.empty()) {
    // The same scan answers such a term, so its frequency counts the documents it matched.
    term_info.scanned_docs = std::make_shared<const std::vector<storage::DocId>>(
        query::SearchNormalizedSubstring(term_info.normalized_term, *current_doc_store));
    term_info.term_doc_freq = term_info.scanned_docs->size();
    return;
  }
  if (term_info.estimated_size == 0 || term_info.estimated_size == std::numeric_limits<size_t>::max()) {
    return;
  }

  // Every n-gram candidate has to be inspected to get an exact frequency, but
  // materializing all of their texts at once would copy a large fraction of the
  // corpus for a common term.
  const auto candidates = current_index->SearchAnd(term_info.ngrams);
  uint64_t matching = 0;
  current_doc_store->VisitNormalizedTextsFor(
      candidates, storage::DocumentStore::kSelectedNormalizedTextChunkSize,
      [&](size_t /*index*/, storage::DocId /*doc_id*/, const std::string* text) {
        if (text != nullptr && text->find(term_info.normalized_term) != std::string::npos) {
          ++matching;
        }
        return true;
      });
  term_info.term_doc_freq = matching;
}

SearchTermInfo GenerateTermInfoNgrams(const std::string& search_term, index::Index* current_index, int ngram_size,
                                      int kanji_ngram_size, bool cross_boundary_ngrams) {
  std::string normalized = current_index->NormalizeText(search_term);
  auto ngrams = mygram::utils::GenerateQueryNgrams(normalized, ngram_size, kanji_ngram_size, cross_boundary_ngrams);
  mygram::utils::DeduplicateSorted(ngrams);
  return {std::move(ngrams), std::numeric_limits<size_t>::max(), 0, std::move(normalized), false};
}

std::vector<SearchTermInfo> GenerateTermInfoNgrams(const std::vector<std::string>& search_terms,
                                                   index::Index* current_index, int ngram_size, int kanji_ngram_size,
                                                   bool cross_boundary_ngrams) {
  std::vector<SearchTermInfo> term_infos;
  term_infos.reserve(search_terms.size());
  for (const auto& search_term : search_terms) {
    term_infos.push_back(
        GenerateTermInfoNgrams(search_term, current_index, ngram_size, kanji_ngram_size, cross_boundary_ngrams));
  }
  return term_infos;
}

void EstimateTermInfoPostingSize(SearchTermInfo& term_info, index::Index* current_index) {
  size_t min_size = std::numeric_limits<size_t>::max();
  for (const auto& ngram : term_info.ngrams) {
    const uint64_t posting_size = current_index->EstimatePostingSize(ngram);
    if (posting_size == 0) {
      min_size = 0;
      break;
    }
    min_size = std::min(min_size, static_cast<size_t>(posting_size));
  }
  term_info.estimated_size = min_size;
}

void EstimateTermInfoPostingSizes(std::vector<SearchTermInfo>& term_infos, index::Index* current_index) {
  for (auto& term_info : term_infos) {
    EstimateTermInfoPostingSize(term_info, current_index);
  }
}

}  // namespace

std::vector<SearchTermInfo> GenerateTermInfos(const std::vector<std::string>& search_terms, index::Index* current_index,
                                              int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams,
                                              bool compute_term_doc_freq,
                                              const storage::DocumentStore* current_doc_store) {
  auto term_infos =
      GenerateTermInfoNgrams(search_terms, current_index, ngram_size, kanji_ngram_size, cross_boundary_ngrams);
  EstimateTermInfoPostingSizes(term_infos, current_index);
  for (auto& term_info : term_infos) {
    if (compute_term_doc_freq) {
      PopulateTermDocumentFrequency(term_info, current_index, current_doc_store);
    }
  }
  return term_infos;
}

namespace {

using TermInfoLookup = std::unordered_map<std::string, SearchTermInfo>;

TermInfoLookup GenerateUniqueTermInfoLookup(const std::vector<std::string>& terms, index::Index* current_index,
                                            int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams,
                                            bool estimate_posting_sizes = true) {
  std::vector<std::string> unique_terms;
  unique_terms.reserve(terms.size());
  std::unordered_set<std::string> seen;
  seen.reserve(terms.size());
  for (const auto& term : terms) {
    if (seen.insert(term).second) {
      unique_terms.push_back(term);
    }
  }

  auto unique_infos =
      GenerateTermInfoNgrams(unique_terms, current_index, ngram_size, kanji_ngram_size, cross_boundary_ngrams);
  if (estimate_posting_sizes) {
    EstimateTermInfoPostingSizes(unique_infos, current_index);
  }
  TermInfoLookup lookup;
  lookup.reserve(unique_terms.size());
  for (size_t i = 0; i < unique_terms.size(); ++i) {
    lookup.emplace(std::move(unique_terms[i]), std::move(unique_infos[i]));
  }
  return lookup;
}

std::vector<SearchTermInfo> SelectTermInfos(const std::vector<std::string>& terms, const TermInfoLookup& lookup) {
  std::vector<SearchTermInfo> selected;
  selected.reserve(terms.size());
  for (const auto& term : terms) {
    auto info_iter = lookup.find(term);
    if (info_iter != lookup.end()) {
      selected.push_back(info_iter->second);
    }
  }
  return selected;
}

}  // namespace

TopNOptimizationResult ApplySearchTopNOptimization(
    const query::Query& query, index::Index* current_index, storage::DocumentStore* current_doc_store,
    const config::Config* full_config, const std::vector<SearchTermInfo>& term_infos,
    const std::vector<std::string>& all_search_terms, bool semantics_reproducible_by_single_term_ngram_and,
    bool cache_hit, const std::string& primary_key_column, std::vector<storage::DocId>& results,
    const query::SynonymDictionary* synonym_dict) {
  TopNOptimizationResult result;
  if (current_index == nullptr || current_doc_store == nullptr) {
    return result;
  }

  // A cache hit never has term_infos, so its eligibility for a single-term
  // ngram-AND slice is derived from the query shape instead: mirrors the
  // miss path's own fuzzy path (a separate early return before
  // semantics_reproducible_by_single_term_ngram_and is ever computed) and
  // synonym path (params.synonym_dict != nullptr also returns early there),
  // so a non-fuzzy, non-synonym-configured single-term query is exactly the
  // shape that flag would have been true for.
  bool single_term_ngram_and_shape = false;
  if (cache_hit) {
    const bool has_synonym_dict = synonym_dict != nullptr && !synonym_dict->IsEmpty();
    const bool hybrid_exact_required = RequiresExactTextForHybridFragments(
        all_search_terms, current_index, current_index->GetNgramSize(), current_index->GetKanjiNgramSize(),
        current_index->GetCrossBoundaryNgrams());
    single_term_ngram_and_shape = all_search_terms.size() == 1 && !query.fuzzy_max_distance.has_value() &&
                                  !has_synonym_dict && !hybrid_exact_required;
  } else {
    if (term_infos.empty() || term_infos[0].ngrams.empty() || term_infos[0].estimated_size == 0) {
      return result;
    }
    single_term_ngram_and_shape = semantics_reproducible_by_single_term_ngram_and && term_infos.size() == 1;
  }

  result.considered = true;

  query::OrderByClause order_by;
  if (query.order_by.has_value()) {
    order_by = query.order_by.value();
  } else {
    order_by.column = "";
    order_by.order = query::SortOrder::DESC;
  }

  auto equals_ignore_case = [](const std::string& lhs, const std::string& rhs) {
    return mygram::utils::EqualsAsciiCaseInsensitive(lhs, rhs);
  };

  const bool is_primary_key_order = order_by.IsPrimaryKey() || equals_ignore_case(order_by.column, primary_key_column);
  const bool is_score_sort = query.order_by.has_value() && query.order_by->IsScoreSort();
  const bool verify_text_required =
      full_config != nullptr && ShouldApplyVerifyText(full_config->memory.verify_text, all_search_terms);
  const bool doc_id_order_matches_primary_key = current_doc_store->IsPrimaryKeyDocIdOrderValid();

  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  constexpr uint32_t kMaxOffsetForOptimization = 10000;
  constexpr double kReuseThreshold = 0.5;
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)

  result.applicable = single_term_ngram_and_shape && query.not_terms.empty() && query.filters.empty() &&
                      query.limit > 0 && query.offset <= kMaxOffsetForOptimization && is_primary_key_order &&
                      !is_score_sort && !verify_text_required && doc_id_order_matches_primary_key;
  if (!result.applicable) {
    return result;
  }

  result.total_results = results.size();
  result.reverse = order_by.order == query::SortOrder::DESC;
  // Debug-info cosmetic only (see search_handler.cpp's optimization_used
  // string); a cache hit's slice is a pure vector operation either way, so
  // there is no term_infos to report a single-ngram fast path from.
  result.single_ngram = !cache_hit && term_infos[0].ngrams.size() == 1;
  if (result.total_results == 0) {
    result.no_results = true;
    return result;
  }

  const size_t index_limit = query.offset + query.limit;
  const bool should_reuse =
      (static_cast<double>(index_limit) / static_cast<double>(result.total_results)) > kReuseThreshold;
  if (should_reuse) {
    result.reused_existing = true;
    return result;
  }

  // `results` is already the full, ascending-sorted intersection this
  // function's own total_results was read from; slicing it directly (rather
  // than re-running SearchAnd with a limit) keeps the reported total and the
  // returned page derived from the same point-in-time index read, and avoids
  // paying for posting-list intersection twice.
  const size_t take = std::min(index_limit, results.size());
  if (result.reverse) {
    std::vector<storage::DocId> top(results.end() - static_cast<std::ptrdiff_t>(take), results.end());
    std::reverse(top.begin(), top.end());
    results = std::move(top);
  } else {
    results.resize(take);
  }
  result.optimized = true;
  return result;
}

mygram::utils::Expected<std::vector<storage::DocId>, mygram::utils::Error> ScoreAndSortByRelevance(
    const query::Query& query, const std::vector<storage::DocId>& results,
    const std::vector<std::string>& all_search_terms, std::vector<SearchTermInfo>& term_infos,
    const RelevanceSortParams& params) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (params.full_config == nullptr || !params.full_config->bm25.enable) {
    return MakeUnexpected(
        MakeError(ErrorCode::kQueryInvalidSort, "SORT _score requires BM25 to be enabled in configuration"));
  }
  // Production stores retain normalized text regardless of memory.verify_text.
  if (params.doc_store == nullptr || !params.doc_store->IsStoreTextsEnabled()) {
    return MakeUnexpected(
        MakeError(ErrorCode::kNotImplemented,
                  "SORT _score requires normalized text in the document store. memory.verify_text controls substring "
                  "post-filtering only; it does not enable text retention."));
  }
  if (params.index == nullptr || params.bm25_stats == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kTableNotFound, "table not found"));
  }

  // Regenerate term_infos when document frequencies are missing (the cache-hit
  // path skips GenerateTermInfos).
  const bool needs_term_doc_freq = std::any_of(term_infos.begin(), term_infos.end(),
                                               [](const auto& term_info) { return !term_info.term_doc_freq_computed; });
  if ((term_infos.empty() || needs_term_doc_freq) && !all_search_terms.empty()) {
    term_infos = GenerateTermInfos(all_search_terms, params.index, params.ngram_size, params.kanji_ngram_size,
                                   params.cross_boundary_ngrams, /*compute_term_doc_freq=*/true, params.doc_store);
  }

  // Reuse pre-computed term_infos (already normalized and ngram-generated).
  //
  // BM25Scorer consumes the two vectors as parallel arrays, so index i of one
  // must describe the same query term as index i of the other. term_infos are
  // ordered by posting-list size and a cache hit supplies them directly, so
  // their positions do not correspond to all_search_terms: an entry that
  // carries no normalized term leaves both vectors rather than being resolved
  // positionally against that other sequence.
  std::vector<std::string> normalized_terms;
  std::vector<uint64_t> term_dfs;
  normalized_terms.reserve(term_infos.size());
  term_dfs.reserve(term_infos.size());
  for (const auto& term_info : term_infos) {
    if (term_info.normalized_term.empty()) {
      continue;
    }
    normalized_terms.push_back(term_info.normalized_term);
    term_dfs.push_back(term_info.term_doc_freq);
  }

  const auto& bm25_config = params.full_config->bm25;
  const index::BM25Params bm25_params{bm25_config.k1, bm25_config.b};
  auto scored = index::BM25Scorer::ScoreDocuments(results, normalized_terms, term_dfs, *params.doc_store,
                                                  params.bm25_stats->doc_count.load(std::memory_order_relaxed),
                                                  params.bm25_stats->avg_doc_length(), bm25_params);
  if (!scored) {
    return MakeUnexpected(scored.error());
  }

  std::vector<double> scores;
  scores.reserve(scored->size());
  for (const auto& scored_doc : *scored) {
    scores.push_back(scored_doc.score);
  }

  return query::ResultSorter::SortByScore(results, scores, query.order_by->order, query.limit, query.offset);
}

mygram::utils::Expected<std::vector<storage::DocId>, mygram::utils::Error> SortAndPaginateResults(
    const query::Query& query, FullPipelineOutput& output, const RelevanceSortParams& params,
    const std::string& primary_key_column) {
  const bool primary_key_order = !query.order_by.has_value() || query.order_by->IsPrimaryKey() ||
                                 mygram::utils::EqualsAsciiCaseInsensitive(query.order_by->column, primary_key_column);
  if (primary_key_order && params.doc_store != nullptr) {
    const bool descending = !query.order_by.has_value() || query.order_by->order == query::SortOrder::DESC;
    using OptionalPage = std::optional<std::vector<storage::DocId>>;
    mygram::utils::Expected<OptionalPage, mygram::utils::Error> page{OptionalPage{}};
    if (output.match_set != nullptr) {
      page = query::ResultSorter::PrimaryKeyOrderPage(*output.match_set, *output.pk_order_exceptions, *params.doc_store,
                                                      descending, query.offset, query.limit);
    } else if (!output.results.empty() && std::is_sorted(output.results.begin(), output.results.end())) {
      // Taken after the results exist, as the exception set must be.
      auto exceptions = params.doc_store->SnapshotPrimaryKeyOrderExceptions();
      if (!exceptions) {
        return mygram::utils::MakeUnexpected(exceptions.error());
      }
      output.pk_order_exceptions = std::move(*exceptions);
      page = query::ResultSorter::PrimaryKeyOrderPage(output.results, *output.pk_order_exceptions, *params.doc_store,
                                                      descending, query.offset, query.limit);
    }
    if (!page) {
      return mygram::utils::MakeUnexpected(page.error());
    }
    if (page->has_value()) {
      return std::move(**page);
    }
  }

  if (output.match_set != nullptr) {
    output.results = mygram::utils::RoaringToVector(*output.match_set);
  }
  if (!query.order_by.has_value() || !query.order_by->IsScoreSort()) {
    return query::ResultSorter::SortAndPaginate(output.results, *params.doc_store, query, primary_key_column);
  }
  return ScoreAndSortByRelevance(query, output.results, output.all_search_terms, output.term_infos, params);
}

std::vector<std::string> GenerateHighlightSnippets(const query::HighlightOptions& options,
                                                   const std::vector<std::string>& all_search_terms,
                                                   const std::vector<storage::DocId>& page, index::Index* index,
                                                   storage::DocumentStore* doc_store,
                                                   const query::SynonymDictionary* synonym_dict) {
  auto normalized_terms = BuildHighlightTerms(all_search_terms, index, synonym_dict);

  auto original_texts = doc_store->GetOriginalTextBatch(page);

  // Normalized text is only read below when a page document's original text
  // is absent (binlog_event_processor.cpp populates original text for
  // effectively every live document), so fetch it just for that subset
  // instead of copying it for the whole page and discarding most of it.
  std::vector<storage::DocId> missing_original;
  for (size_t i = 0; i < page.size(); ++i) {
    if (!original_texts[i].has_value()) {
      missing_original.push_back(page[i]);
    }
  }
  auto normalized_texts = doc_store->GetNormalizedTextBatch(missing_original);

  std::vector<std::string> snippets;
  snippets.reserve(page.size());
  size_t missing_index = 0;
  for (size_t i = 0; i < page.size(); ++i) {
    if (original_texts[i].has_value()) {
      auto highlighted = query::Highlighter::GenerateOriginal(
          *original_texts[i], normalized_terms, [&](std::string_view text) { return index->NormalizeText(text); },
          options);
      snippets.push_back(std::move(highlighted.snippet));
      continue;
    }
    const auto& normalized_text = normalized_texts[missing_index++];
    if (normalized_text.has_value()) {
      auto highlighted = query::Highlighter::Generate(*normalized_text, normalized_terms, options);
      snippets.push_back(std::move(highlighted.snippet));
    } else {
      snippets.emplace_back();
    }
  }
  return snippets;
}

std::vector<std::string> GenerateHighlightSnippets(const query::Query& query,
                                                   const std::vector<std::string>& all_search_terms,
                                                   const std::vector<storage::DocId>& page, index::Index* index,
                                                   storage::DocumentStore* doc_store,
                                                   const query::SynonymDictionary* synonym_dict) {
  if (!query.highlight.has_value()) {
    return {};
  }
  return GenerateHighlightSnippets(*query.highlight, all_search_terms, page, index, doc_store,
                                   TermExpansionSynonyms(synonym_dict, query.fuzzy_max_distance.has_value()));
}

std::vector<std::string> BuildHighlightTerms(const std::vector<std::string>& search_terms, index::Index* current_index,
                                             const query::SynonymDictionary* synonym_dict) {
  std::vector<std::string> terms;
  terms.reserve(search_terms.size());

  for (const auto& term : search_terms) {
    std::string normalized = current_index != nullptr ? current_index->NormalizeText(term) : term;
    if (normalized.empty()) {
      continue;
    }
    terms.push_back(normalized);

    std::istringstream pieces(normalized);
    std::string piece;
    while (pieces >> piece) {
      if (piece != normalized) {
        terms.push_back(piece);
      }
    }
  }

  if (synonym_dict != nullptr && !synonym_dict->IsEmpty()) {
    std::vector<std::string> expanded;
    for (const auto& term : terms) {
      auto synonyms = synonym_dict->Expand(term);
      expanded.insert(expanded.end(), std::make_move_iterator(synonyms.begin()),
                      std::make_move_iterator(synonyms.end()));
    }
    terms = std::move(expanded);
  }

  mygram::utils::DeduplicateSorted(terms);
  return terms;
}

std::vector<std::string> MergeSortedTermNgramsForCache(const std::vector<SearchTermInfo>& term_infos) {
  struct HeapEntry {
    size_t term_index = 0;
    size_t ngram_index = 0;
  };

  struct Greater {
    const std::vector<SearchTermInfo>* term_infos = nullptr;

    bool operator()(const HeapEntry& lhs, const HeapEntry& rhs) const {
      return (*term_infos)[lhs.term_index].ngrams[lhs.ngram_index] >
             (*term_infos)[rhs.term_index].ngrams[rhs.ngram_index];
    }
  };

  size_t total_ngrams = 0;
  for (const auto& term_info : term_infos) {
    total_ngrams += term_info.ngrams.size();
  }

  std::vector<std::string> all_ngrams;
  all_ngrams.reserve(total_ngrams);

  std::priority_queue<HeapEntry, std::vector<HeapEntry>, Greater> heap(Greater{&term_infos});
  for (size_t term_index = 0; term_index < term_infos.size(); ++term_index) {
    if (!term_infos[term_index].ngrams.empty()) {
      heap.push(HeapEntry{term_index, 0});
    }
  }

  while (!heap.empty()) {
    HeapEntry entry = heap.top();
    heap.pop();

    const auto& ngram = term_infos[entry.term_index].ngrams[entry.ngram_index];
    if (all_ngrams.empty() || all_ngrams.back() != ngram) {
      all_ngrams.push_back(ngram);
    }

    ++entry.ngram_index;
    if (entry.ngram_index < term_infos[entry.term_index].ngrams.size()) {
      heap.push(entry);
    }
  }

  return all_ngrams;
}

SearchPipelineResult Execute(const query::Query& query, const std::vector<SearchTermInfo>& term_infos,
                             const std::vector<std::string>& all_search_terms, index::Index* current_index,
                             storage::DocumentStore* current_doc_store, const config::Config* full_config,
                             int ngram_size, int kanji_ngram_size, bool cross_boundary, size_t filter_threshold) {
  SearchPipelineResult result;

  // Check ALL terms for empty n-gram results (not just the first).
  // If any term has zero or max estimated size, the intersection result
  // is guaranteed to be empty, so skip the expensive search.
  for (const auto& ti : term_infos) {
    if ((ti.estimated_size == 0 || ti.estimated_size == std::numeric_limits<size_t>::max()) &&
        (!ti.ngrams.empty() || ti.normalized_term.empty())) {
      result.empty_term_detected = true;
      return result;
    }
  }

  // Perform intersection (AND of all terms)
  if (!term_infos.empty()) {
    result.results = SearchTermDocuments(term_infos[0], current_index, current_doc_store);
    result.total_candidates = result.results.size();
    for (size_t i = 1; i < term_infos.size() && !result.results.empty(); ++i) {
      if (term_infos[i].ngrams.empty()) {
        auto and_results = SearchTermDocuments(term_infos[i], current_index, current_doc_store);
        std::vector<storage::DocId> intersection;
        intersection.reserve(std::min(result.results.size(), and_results.size()));
        std::set_intersection(result.results.begin(), result.results.end(), and_results.begin(), and_results.end(),
                              std::back_inserter(intersection));
        result.results = std::move(intersection);
        continue;
      }

      // Use filter approach when candidate set is small enough
      if (result.results.size() <= filter_threshold) {
        result.results = current_index->FilterByNgrams(result.results, term_infos[i].ngrams);
      } else {
        auto and_results = current_index->SearchAnd(term_infos[i].ngrams);
        std::vector<storage::DocId> intersection;
        intersection.reserve(std::min(result.results.size(), and_results.size()));
        std::set_intersection(result.results.begin(), result.results.end(), and_results.begin(), and_results.end(),
                              std::back_inserter(intersection));
        result.results = std::move(intersection);
      }
    }
  }
  result.after_intersection = result.results.size();

  // Apply NOT filter
  if (!query.not_terms.empty()) {
    result.results =
        ApplyNotFilter(result.results, query.not_terms, current_index, current_doc_store, ngram_size, kanji_ngram_size,
                       cross_boundary, /*synonym_dict=*/nullptr, /*precomputed_infos=*/nullptr,
                       ShouldVerifyExclusions(full_config, all_search_terms, query.not_terms));
  }
  result.after_not = result.results.size();

  // Apply column filters
  if (!query.filters.empty()) {
    result.results = ApplyFiltersWithBitmap(result.results, query.filters, current_doc_store);
  }
  result.after_filters = result.results.size();

  // Apply verify_text post-filter
  result.results =
      ApplyVerifyTextFilter(std::move(result.results), all_search_terms, current_index, current_doc_store, full_config);
  result.results = EnforceExactTextForHybridFragments(
      std::move(result.results), all_search_terms, current_index, current_doc_store, ngram_size, kanji_ngram_size,
      cross_boundary, [&]() { return MakeAllTermsPresentMatcher(NormalizeTerms(all_search_terms, current_index)); });

  return result;
}

namespace {

/// Sorted DocIDs matching any NOT term, under the same expansion and verification ApplyNotFilter uses.
std::vector<storage::DocId> CollectNotTermMatches(
    const std::vector<std::string>& not_terms, index::Index* current_index, storage::DocumentStore* current_doc_store,
    int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams, const query::SynonymDictionary* synonym_dict,
    const std::unordered_map<std::string, SearchTermInfo>* precomputed_infos, bool verify_exclusions) {
  std::vector<storage::DocId> excluded_docs;
  std::vector<storage::DocId> temp;

  for (const auto& not_term : not_terms) {
    std::vector<SearchTermInfo> term_infos;
    if (synonym_dict != nullptr) {
      const SearchTermInfo* precomputed_info = nullptr;
      if (precomputed_infos != nullptr) {
        auto info_iter = precomputed_infos->find(not_term);
        if (info_iter != precomputed_infos->end()) {
          precomputed_info = &info_iter->second;
        }
      }
      const std::string normalized =
          precomputed_info != nullptr ? precomputed_info->normalized_term : current_index->NormalizeText(not_term);
      auto group = ExpandNormalizedTermWithSynonyms(normalized, synonym_dict, current_index, ngram_size,
                                                    kanji_ngram_size, cross_boundary_ngrams);
      term_infos = std::move(group.variants);
    } else {
      if (precomputed_infos != nullptr) {
        auto info_iter = precomputed_infos->find(not_term);
        if (info_iter != precomputed_infos->end()) {
          term_infos.push_back(info_iter->second);
        }
      }
      if (term_infos.empty()) {
        term_infos = GenerateTermInfos({not_term}, current_index, ngram_size, kanji_ngram_size, cross_boundary_ngrams);
      }
    }

    std::vector<storage::DocId> term_docs;
    for (const auto& term_info : term_infos) {
      term_docs =
          UnionSortedDocuments(std::move(term_docs), SearchTermDocuments(term_info, current_index, current_doc_store));
    }
    // A mixed CJK/ASCII term with uncovered fragments is confirmed under every policy, as a positive one is.
    const bool hybrid_exact_required =
        std::any_of(term_infos.begin(), term_infos.end(), [&](const SearchTermInfo& term_info) {
          return HasUncoveredHybridFragment(term_info.normalized_term, ngram_size, kanji_ngram_size,
                                            cross_boundary_ngrams);
        });
    if (verify_exclusions || hybrid_exact_required) {
      // Documents without stored text stay excluded: the n-gram decision is all that remains there.
      std::vector<std::string> normalized_variants;
      normalized_variants.reserve(term_infos.size());
      for (const auto& term_info : term_infos) {
        if (!term_info.normalized_term.empty()) {
          normalized_variants.push_back(term_info.normalized_term);
        }
      }
      term_docs = RetainCandidatesMatchingText(term_docs, current_doc_store,
                                               MakeAnyTermPresentMatcher(std::move(normalized_variants)));
    }
    temp.clear();
    temp.reserve(excluded_docs.size() + term_docs.size());
    std::set_union(excluded_docs.begin(), excluded_docs.end(), term_docs.begin(), term_docs.end(),
                   std::back_inserter(temp));
    excluded_docs.swap(temp);
  }
  return excluded_docs;
}

}  // namespace

std::vector<storage::DocId> ApplyNotFilter(const std::vector<storage::DocId>& results,
                                           const std::vector<std::string>& not_terms, index::Index* current_index,
                                           storage::DocumentStore* current_doc_store, int ngram_size,
                                           int kanji_ngram_size, bool cross_boundary_ngrams,
                                           const query::SynonymDictionary* synonym_dict,
                                           const std::unordered_map<std::string, SearchTermInfo>* precomputed_infos,
                                           bool verify_exclusions) {
  if (results.empty() || not_terms.empty()) {
    return results;
  }

  const auto excluded_docs =
      CollectNotTermMatches(not_terms, current_index, current_doc_store, ngram_size, kanji_ngram_size,
                            cross_boundary_ngrams, synonym_dict, precomputed_infos, verify_exclusions);
  if (excluded_docs.empty()) {
    return results;
  }

  std::vector<storage::DocId> filtered;
  filtered.reserve(results.size());
  std::set_difference(results.begin(), results.end(), excluded_docs.begin(), excluded_docs.end(),
                      std::back_inserter(filtered));
  return filtered;
}

namespace {

// Reuse the shared RAII bitmap pointer from utils so this TU does not need
// a private copy of the deleter.
using mygram::utils::MakeEmptyRoaring;
using mygram::utils::MakeRoaringFromVector;
using mygram::utils::RoaringBitmapPtr;
using mygram::utils::RoaringToVector;

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;
using storage::BuildFilterOperands;
using storage::FilterOperands;

/// Compare two doubles the way the bitmap index does: on their stored
/// representation.
///
/// ApplyFiltersWithBitmap answers EQ/NE from serialized value keys, so it can
/// only ever match a bit-identical double; tolerating a neighbourhood there
/// would mean scanning every distinct value of the column instead of a bitmap
/// lookup. The per-document path therefore decides EQ/NE the same way.
bool DoubleValuesIdentical(double lhs, double rhs) {
  uint64_t lhs_bits = 0;
  uint64_t rhs_bits = 0;
  std::memcpy(&lhs_bits, &lhs, sizeof(lhs_bits));
  std::memcpy(&rhs_bits, &rhs, sizeof(rhs_bits));
  return lhs_bits == rhs_bits;
}

/// The storage ordering operator for GT/GTE/LT/LTE; nullopt for every other operator.
std::optional<storage::RangeOp> ToRangeOp(query::FilterOp op) {
  switch (op) {
    case query::FilterOp::GT:
      return storage::RangeOp::kGreater;
    case query::FilterOp::GTE:
      return storage::RangeOp::kGreaterOrEqual;
    case query::FilterOp::LT:
      return storage::RangeOp::kLess;
    case query::FilterOp::LTE:
      return storage::RangeOp::kLessOrEqual;
    default:
      return std::nullopt;
  }
}

std::vector<query::FilterCondition> ResolveFilterColumns(const std::vector<query::FilterCondition>& filters,
                                                         storage::DocumentStore* doc_store) {
  if (doc_store == nullptr) {
    return filters;
  }

  std::vector<query::FilterCondition> resolved = filters;
  for (auto& filter : resolved) {
    if (auto column = doc_store->ResolveFilterColumnName(filter.column)) {
      filter.column = *column;
    }
  }
  return resolved;
}

/// Build a bitmap union of all type interpretations of a filter value string
RoaringBitmapPtr BuildTypeUnionBitmap(const storage::FilterIndex* filter_index, const std::string& column,
                                      const std::string& value) {
  RoaringBitmapPtr union_bm = MakeEmptyRoaring();
  if (union_bm == nullptr) {
    return nullptr;
  }

  auto try_add = [&](const storage::FilterValue& fv) {
    std::string key = storage::FilterIndex::SerializeFilterValue(fv);
    filter_index->OrEqBitmapInto(column, key, union_bm.get());
  };

  const FilterOperands operands = BuildFilterOperands(value);

  try_add(storage::FilterValue{operands.text});

  if (operands.boolean.has_value()) {
    try_add(storage::FilterValue{*operands.boolean});
  }

  // int64_t and narrower signed types
  if (operands.signed_integer.has_value()) {
    const int64_t val = *operands.signed_integer;
    try_add(storage::FilterValue{val});
    if (val >= INT8_MIN && val <= INT8_MAX) {
      try_add(storage::FilterValue{static_cast<int8_t>(val)});
    }
    if (val >= INT16_MIN && val <= INT16_MAX) {
      try_add(storage::FilterValue{static_cast<int16_t>(val)});
    }
    if (val >= INT32_MIN && val <= INT32_MAX) {
      try_add(storage::FilterValue{static_cast<int32_t>(val)});
    }
    // TimeValue (TIME columns stored as seconds)
    try_add(storage::FilterValue{storage::TimeValue{val}});
  }

  // uint64_t and narrower unsigned types
  if (operands.unsigned_integer.has_value()) {
    const uint64_t val = *operands.unsigned_integer;
    try_add(storage::FilterValue{val});
    if (val <= UINT8_MAX) {
      try_add(storage::FilterValue{static_cast<uint8_t>(val)});
    }
    if (val <= UINT16_MAX) {
      try_add(storage::FilterValue{static_cast<uint16_t>(val)});
    }
    if (val <= UINT32_MAX) {
      try_add(storage::FilterValue{static_cast<uint32_t>(val)});
    }
  }

  if (operands.real.has_value()) {
    try_add(storage::FilterValue{*operands.real});
  }

  return union_bm;
}

/// Narrow @p candidates in place to the rows matching every filter.
/// On failure @p candidates still holds every matching row (filters applied so far only removed non-matches).
Expected<void, Error> IntersectFiltersInto(roaring_bitmap_t* candidates,
                                           const std::vector<query::FilterCondition>& filters,
                                           const storage::FilterIndex& filter_index) {
  const auto allocation_failure = [] {
    return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Failed to allocate a filter bitmap"));
  };
  for (const auto& filter : filters) {
    RoaringBitmapPtr selected;
    if (filter.op == query::FilterOp::EQ || filter.op == query::FilterOp::NE) {
      selected = BuildTypeUnionBitmap(&filter_index, filter.column, filter.value);
      if (selected == nullptr) {
        return allocation_failure();
      }
    } else {
      selected = MakeEmptyRoaring();
      if (selected == nullptr) {
        return allocation_failure();
      }
      const auto range_op = ToRangeOp(filter.op);
      auto added = range_op.has_value()
                       ? filter_index.OrRangeBitmapInto(filter.column, *range_op, filter.value, selected.get())
                       : filter_index.OrPresentBitmapInto(filter.column, selected.get());
      if (!added) {
        return MakeUnexpected(added.error());
      }
    }
    // NE and IS NULL remove the selected rows; every other operator keeps only them.
    if (filter.op == query::FilterOp::NE || filter.op == query::FilterOp::IS_NULL) {
      roaring_bitmap_andnot_inplace(candidates, selected.get());
    } else {
      roaring_bitmap_and_inplace(candidates, selected.get());
    }
  }
  return {};
}

}  // namespace

std::vector<storage::DocId> ApplyFilters(const std::vector<storage::DocId>& results,
                                         const std::vector<query::FilterCondition>& filters,
                                         storage::DocumentStore* doc_store) {
  const auto resolved_filters = ResolveFilterColumns(filters, doc_store);
  // Eventual-consistency contract with BinlogEventProcessor: binlog apply
  // updates DocumentStore and Index in two steps. A concurrent search can see
  // a doc id whose store/filter row has not reached the same phase yet, or has
  // just been removed from one side. Treat that as a transient non-match; do
  // not crash, and do not assume a cross-store snapshot lock.
  std::vector<storage::DocId> filtered_results;
  filtered_results.reserve(results.size());

  // Convert all filter values once before the main loop
  std::vector<FilterOperands> operands_per_filter;
  operands_per_filter.reserve(resolved_filters.size());
  for (const auto& filter_cond : resolved_filters) {
    operands_per_filter.push_back(BuildFilterOperands(filter_cond.value));
  }

  std::vector<std::string> columns;
  columns.reserve(resolved_filters.size());
  for (const auto& filter_cond : resolved_filters) {
    columns.push_back(filter_cond.column);
  }

  // Fetch filter values and evaluate them in bounded chunks, mirroring
  // DocumentStore::VisitNormalizedTextsFor's contract: GetFilterValuesBatchMultiColumn
  // takes one shared_lock and copies a [columns][chunk] block of FilterValue for its
  // duration, then releases it before the next chunk. A single call for the whole
  // candidate set would hold that lock, and the memory, for the entire scan instead
  // of one chunk's worth -- the cost this reuses DocumentStore's own chunk size to
  // bound, exactly as text verification already does.
  constexpr size_t kFilterChunkSize = storage::DocumentStore::kSelectedNormalizedTextChunkSize;
  for (size_t chunk_begin = 0; chunk_begin < results.size(); chunk_begin += kFilterChunkSize) {
    const size_t chunk_end = std::min(chunk_begin + kFilterChunkSize, results.size());
    const std::vector<storage::DocId> chunk_doc_ids(results.begin() + static_cast<std::ptrdiff_t>(chunk_begin),
                                                    results.begin() + static_cast<std::ptrdiff_t>(chunk_end));
    auto batch_filter_values = doc_store->GetFilterValuesBatchMultiColumn(chunk_doc_ids, columns);

    for (size_t doc_idx = 0; doc_idx < chunk_doc_ids.size(); ++doc_idx) {
      bool matches_all_filters = true;

      for (size_t i = 0; i < resolved_filters.size(); ++i) {
        const auto& filter_cond = resolved_filters[i];
        const auto& operands = operands_per_filter[i];
        const auto& stored_value = batch_filter_values[i][doc_idx];

        // No stored value (NULL, unconvertible at ingestion, or an unconfigured column).
        if (!query::FilterOpTakesValue(filter_cond.op)) {
          const bool is_null = !stored_value || std::holds_alternative<std::monostate>(*stored_value);
          if (is_null != (filter_cond.op == query::FilterOp::IS_NULL)) {
            matches_all_filters = false;
            break;
          }
          continue;
        }

        // NULL values: only match for NE operator
        if (!stored_value) {
          if (filter_cond.op != query::FilterOp::NE) {
            matches_all_filters = false;
            break;
          }
          continue;  // NULL != anything is true
        }

        // Ordering operators share the filter index's rule.
        if (const auto range_op = ToRangeOp(filter_cond.op)) {
          if (!storage::FilterValueMatchesRange(*stored_value, *range_op, operands)) {
            matches_all_filters = false;
            break;
          }
          continue;
        }

        // EQ / NE
        auto op_str = query::FilterOpToString(filter_cond.op);
        // A literal the stored type cannot hold matches nothing under =, and
        // every candidate under != (the bitmap path's NOT-in-empty-set).
        const bool unconvertible_result = filter_cond.op == query::FilterOp::NE;
        bool matches = std::visit(
            [&](const auto& val) -> bool {
              using T = std::decay_t<decltype(val)>;
              if constexpr (std::is_same_v<T, std::monostate>) {
                // NULL value: handled above
                return filter_cond.op == query::FilterOp::NE;
              } else if constexpr (std::is_same_v<T, std::string>) {
                return mygram::utils::CompareValues(val, filter_cond.value, op_str);
              } else if constexpr (std::is_same_v<T, bool>) {
                if (!operands.boolean.has_value()) {
                  return unconvertible_result;
                }
                return mygram::utils::CompareValues(val, *operands.boolean, op_str);
              } else if constexpr (std::is_same_v<T, double>) {
                if (!operands.real.has_value()) {
                  return unconvertible_result;
                }
                return DoubleValuesIdentical(val, *operands.real) == (filter_cond.op == query::FilterOp::EQ);
              } else if constexpr (std::is_same_v<T, storage::TimeValue>) {
                if (!operands.signed_integer.has_value()) {
                  return unconvertible_result;
                }
                return mygram::utils::CompareValues(val.seconds, *operands.signed_integer, op_str);
              } else if constexpr (std::is_same_v<T, uint64_t> || std::is_same_v<T, uint32_t> ||
                                   std::is_same_v<T, uint16_t> || std::is_same_v<T, uint8_t>) {
                if (!operands.unsigned_integer.has_value()) {
                  return unconvertible_result;
                }
                return mygram::utils::CompareValues(static_cast<uint64_t>(val), *operands.unsigned_integer, op_str);
              } else {
                if (!operands.signed_integer.has_value()) {
                  return unconvertible_result;
                }
                return mygram::utils::CompareValues(static_cast<int64_t>(val), *operands.signed_integer, op_str);
              }
            },
            stored_value.value());

        if (!matches) {
          matches_all_filters = false;
          break;
        }
      }

      if (matches_all_filters) {
        filtered_results.push_back(chunk_doc_ids[doc_idx]);
      }
    }
  }

  return filtered_results;
}

namespace {

/// Narrow @p candidates in place to the rows matching every filter. Non-range conditions run on
/// bitmaps first; range conditions then run per document when fewer than kRangeBitmapMinCandidates
/// rows survive, and on bitmaps otherwise.
/// On failure @p candidates still holds every matching row.
Expected<void, Error> NarrowCandidatesByFilters(roaring_bitmap_t* candidates,
                                                const std::vector<query::FilterCondition>& filters,
                                                const storage::FilterIndex& filter_index,
                                                storage::DocumentStore* doc_store) {
  std::vector<query::FilterCondition> point_filters;
  std::vector<query::FilterCondition> range_filters;
  for (const auto& filter : filters) {
    (ToRangeOp(filter.op).has_value() ? range_filters : point_filters).push_back(filter);
  }
  if (auto narrowed = IntersectFiltersInto(candidates, point_filters, filter_index); !narrowed) {
    return narrowed;
  }
  if (range_filters.empty()) {
    return {};
  }
  // A range bitmap costs the stored values in the range, so a few survivors are cheaper to probe.
  if (roaring_bitmap_get_cardinality(candidates) >= kRangeBitmapMinCandidates) {
    return IntersectFiltersInto(candidates, range_filters, filter_index);
  }
  try {
    const auto survivors = RoaringToVector(*candidates);
    const auto kept = ApplyFilters(survivors, range_filters, doc_store);
    std::vector<storage::DocId> rejected;
    rejected.reserve(survivors.size() - kept.size());
    std::set_difference(survivors.begin(), survivors.end(), kept.begin(), kept.end(), std::back_inserter(rejected));
    roaring_bitmap_remove_many(candidates, rejected.size(), rejected.data());
  } catch (const std::bad_alloc&) {
    return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Insufficient memory to evaluate filters"));
  }
  return {};
}

}  // namespace

std::vector<storage::DocId> ApplyFiltersWithBitmap(const std::vector<storage::DocId>& results,
                                                   const std::vector<query::FilterCondition>& filters,
                                                   storage::DocumentStore* doc_store) {
  const auto resolved_filters = ResolveFilterColumns(filters, doc_store);
  // Take a shared_ptr snapshot of filter_index -- keeps it alive even if
  // a concurrent writer replaces doc_store's filter_index_ pointer.
  auto filter_index = doc_store->GetFilterIndex();
  if (filter_index == nullptr) {
    return ApplyFilters(results, resolved_filters, doc_store);
  }

  // Both paths decide every row by the same rule, so an allocation failure falls back without changing rows.
  RoaringBitmapPtr result_bm = MakeRoaringFromVector(results);
  if (result_bm == nullptr || !NarrowCandidatesByFilters(result_bm.get(), resolved_filters, *filter_index, doc_store)) {
    return ApplyFilters(results, resolved_filters, doc_store);
  }

  return RoaringToVector(*result_bm);
}

Expected<RoaringBitmapPtr, Error> FilterBitmapCandidates(RoaringBitmapPtr candidates,
                                                         const std::vector<query::FilterCondition>& filters,
                                                         storage::DocumentStore* doc_store) {
  assert(candidates != nullptr);
  const auto resolved_filters = ResolveFilterColumns(filters, doc_store);
  auto filter_index = doc_store->GetFilterIndex();
  if (filter_index != nullptr &&
      NarrowCandidatesByFilters(candidates.get(), resolved_filters, *filter_index, doc_store)) {
    return candidates;
  }

  const auto allocation_failure = [] {
    return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Insufficient memory to evaluate filters"));
  };
  // What is left is a superset of the answer and ApplyFilters re-applies every filter, so the rows match.
  try {
    RoaringBitmapPtr filtered =
        MakeRoaringFromVector(ApplyFilters(RoaringToVector(*candidates), resolved_filters, doc_store));
    if (filtered != nullptr) {
      return filtered;
    }
  } catch (const std::bad_alloc&) {
    return allocation_failure();
  }
  return allocation_failure();
}

std::vector<storage::DocId> PostFilterByText(const std::vector<storage::DocId>& candidates,
                                             const std::vector<std::string>& normalized_terms,
                                             storage::DocumentStore* doc_store) {
  return RetainCandidatesMatchingText(candidates, doc_store, [&](const std::string& text) {
    return std::all_of(normalized_terms.begin(), normalized_terms.end(),
                       [&](const std::string& term) { return text.find(term) != std::string::npos; });
  });
}

std::vector<storage::DocId> ApplyVerifyTextFilter(std::vector<storage::DocId> results,
                                                  const std::vector<std::string>& search_terms,
                                                  index::Index* current_index, storage::DocumentStore* doc_store,
                                                  const config::Config* full_config) {
  if (results.empty() || full_config == nullptr) {
    return results;
  }
  const auto& verify_mode = full_config->memory.verify_text;
  if (!ShouldApplyVerifyText(verify_mode, search_terms)) {
    return results;
  }
  // Normalize each search term using the same settings as index
  std::vector<std::string> normalized_terms;
  normalized_terms.reserve(search_terms.size());
  for (const auto& term : search_terms) {
    normalized_terms.push_back(current_index->NormalizeText(term));
  }
  return PostFilterByText(results, normalized_terms, doc_store);
}

std::optional<CacheLookupResult> TryCacheLookup(const query::Query& query, cache::CacheManager* cache_manager,
                                                storage::DocumentStore* doc_store, CacheMissReason* miss_reason) {
  auto set_reason = [&](CacheMissReason r) {
    if (miss_reason != nullptr) {
      *miss_reason = r;
    }
  };

  if (cache_manager == nullptr || !cache_manager->IsEnabled()) {
    set_reason(CacheMissReason::kDisabled);
    return std::nullopt;
  }

  // The staleness check runs inside the lookup so a stale payload is counted
  // as a miss rather than as a hit, and the cache erases it.
  using LookupOutcome = cache::QueryCache::LookupOutcome;
  LookupOutcome outcome = LookupOutcome::kNotFound;
  auto cached_lookup = cache_manager->LookupWithMetadata(
      query, [doc_store](const std::vector<storage::DocId>& results) { return IsCacheStale(results, doc_store); },
      &outcome);
  if (!cached_lookup.has_value()) {
    switch (outcome) {
      case LookupOutcome::kStale:
        set_reason(CacheMissReason::kStale);
        break;
      case LookupOutcome::kInvalidated:
        set_reason(CacheMissReason::kInvalidated);
        break;
      case LookupOutcome::kHit:
      case LookupOutcome::kNotFound:
      case LookupOutcome::kTTLExpired:
        set_reason(CacheMissReason::kNotFound);
        break;
    }
    return std::nullopt;
  }

  const auto& cached_entry = cached_lookup.value();
  CacheLookupResult result;
  result.results = std::move(cached_lookup->results);
  auto now = std::chrono::steady_clock::now();
  result.cache_age_ms = std::chrono::duration<double, std::milli>(now - cached_entry.created_at).count();
  result.cache_saved_ms = cached_entry.query_cost_ms;
  set_reason(CacheMissReason::kHit);
  return result;
}

bool IsCacheStale(const std::vector<storage::DocId>& results, storage::DocumentStore* doc_store) {
  if (results.empty()) {
    return false;
  }
  // Sample doc IDs and check in batch (one lock acquisition instead of N individual ones)
  const size_t sample_size = CacheStaleSampleSize(results.size());
  size_t step = std::max(size_t{1}, results.size() / sample_size);
  std::vector<storage::DocId> sampled_ids;
  sampled_ids.reserve(sample_size);
  size_t count = 0;
  for (size_t i = 0; count < sample_size && i < results.size(); i += step, ++count) {
    sampled_ids.push_back(results[i]);
  }
  auto pks = doc_store->GetPrimaryKeysBatch(sampled_ids);
  for (const auto& pk : pks) {
    if (!pk.has_value()) {
      return true;
    }
  }
  return false;
}

size_t CacheStaleSampleSize(size_t result_count) {
  constexpr size_t kCacheStaleMinSamples = 10;
  constexpr size_t kCacheStaleMaxSamples = 1024;
  constexpr size_t kCacheStaleSampleDivisor = 10;
  const size_t proportional_samples = std::max(kCacheStaleMinSamples, result_count / kCacheStaleSampleDivisor);
  return std::min(result_count, std::min(kCacheStaleMaxSamples, proportional_samples));
}

void InsertToCache(cache::CacheManager* cache_manager, const query::Query& query,
                   const std::vector<storage::DocId>& results, const std::vector<SearchTermInfo>& term_infos,
                   double query_time_ms, int ngram_size, int kanji_ngram_size, bool cross_boundary,
                   std::optional<uint64_t> data_version, bool invalidate_on_any_text_change) {
  if (cache_manager == nullptr || !cache_manager->IsEnabled()) {
    return;
  }
  if (ContainsEmptyPostingTerm(term_infos, invalidate_on_any_text_change)) {
    return;
  }
  auto all_ngrams = MergeSortedTermNgramsForCache(term_infos);
  if (data_version.has_value()) {
    cache_manager->InsertIfVersion(query, results, all_ngrams, query_time_ms, *data_version, ngram_size,
                                   kanji_ngram_size, cross_boundary, invalidate_on_any_text_change);
  } else {
    cache_manager->Insert(query, results, all_ngrams, query_time_ms, ngram_size, kanji_ngram_size, cross_boundary,
                          invalidate_on_any_text_change);
  }
}

namespace {

SynonymTermGroup GenerateNormalizedTermWithSynonymsNgrams(std::string_view normalized,
                                                          const query::SynonymDictionary* synonym_dict, int ngram_size,
                                                          int kanji_ngram_size, bool cross_boundary_ngrams) {
  SynonymTermGroup group;
  auto synonyms = synonym_dict->Expand(std::string(normalized));

  for (const auto& synonym : synonyms) {
    auto ngrams = mygram::utils::GenerateQueryNgrams(synonym, ngram_size, kanji_ngram_size, cross_boundary_ngrams);
    mygram::utils::DeduplicateSorted(ngrams);
    group.variants.push_back({std::move(ngrams), std::numeric_limits<size_t>::max(), 0, synonym, false});
    group.normalized_terms.push_back(synonym);
  }
  return group;
}

std::vector<SynonymTermGroup> GenerateTermsWithSynonymsNgrams(const std::vector<std::string>& search_terms,
                                                              const query::SynonymDictionary* synonym_dict,
                                                              index::Index* current_index, int ngram_size,
                                                              int kanji_ngram_size, bool cross_boundary_ngrams) {
  std::vector<SynonymTermGroup> groups;
  groups.reserve(search_terms.size());
  for (const auto& term : search_terms) {
    const std::string normalized = current_index->NormalizeText(term);
    groups.push_back(GenerateNormalizedTermWithSynonymsNgrams(normalized, synonym_dict, ngram_size, kanji_ngram_size,
                                                              cross_boundary_ngrams));
  }
  return groups;
}

void EstimateSynonymGroupPostingSizes(SynonymTermGroup& group, index::Index* current_index) {
  EstimateTermInfoPostingSizes(group.variants, current_index);
}

SynonymTermGroup ExpandNormalizedTermWithSynonyms(std::string_view normalized,
                                                  const query::SynonymDictionary* synonym_dict,
                                                  index::Index* current_index, int ngram_size, int kanji_ngram_size,
                                                  bool cross_boundary_ngrams) {
  auto group = GenerateNormalizedTermWithSynonymsNgrams(normalized, synonym_dict, ngram_size, kanji_ngram_size,
                                                        cross_boundary_ngrams);
  EstimateSynonymGroupPostingSizes(group, current_index);
  return group;
}

}  // namespace

std::vector<SynonymTermGroup> ExpandTermsWithSynonyms(const std::vector<std::string>& search_terms,
                                                      const query::SynonymDictionary* synonym_dict,
                                                      index::Index* current_index, int ngram_size, int kanji_ngram_size,
                                                      bool cross_boundary_ngrams) {
  auto groups = GenerateTermsWithSynonymsNgrams(search_terms, synonym_dict, current_index, ngram_size, kanji_ngram_size,
                                                cross_boundary_ngrams);
  for (auto& group : groups) {
    EstimateSynonymGroupPostingSizes(group, current_index);
  }
  return groups;
}

SearchPipelineResult ExecuteWithBooleanAst(const query::Query& query, const query::QueryNode& ast,
                                           index::Index* current_index, storage::DocumentStore* current_doc_store,
                                           const config::Config* full_config,
                                           const std::vector<std::string>& verify_terms_for_mode, int ngram_size,
                                           int kanji_ngram_size, bool cross_boundary,
                                           std::optional<uint32_t> fuzzy_max_distance = std::nullopt,
                                           const query::SynonymDictionary* synonym_dict = nullptr,
                                           const TermInfoLookup* precomputed_term_infos = nullptr) {
  SearchPipelineResult result;
  const query::SynonymDictionary* expansion_synonyms =
      TermExpansionSynonyms(synonym_dict, fuzzy_max_distance.has_value());
  auto find_precomputed = [&](const std::string& term) -> const SearchTermInfo* {
    if (precomputed_term_infos == nullptr) {
      return nullptr;
    }
    auto info_iter = precomputed_term_infos->find(term);
    return info_iter == precomputed_term_infos->end() ? nullptr : &info_iter->second;
  };
  auto fuzzy_term_search = [&](const std::string& term) {
    std::vector<SearchTermInfo> generated_infos;
    const SearchTermInfo* info = find_precomputed(term);
    if (info == nullptr) {
      generated_infos = GenerateTermInfos({term}, current_index, ngram_size, kanji_ngram_size, cross_boundary);
      info = generated_infos.empty() ? nullptr : &generated_infos.front();
    }
    return info != nullptr ? FuzzyTermDocuments(*info, *fuzzy_max_distance, current_index, current_doc_store)
                           : std::vector<storage::DocId>{};
  };
  auto regular_term_search = [&](const std::string& term) {
    std::vector<SearchTermInfo> generated_infos;
    const SearchTermInfo* info = find_precomputed(term);
    if (info == nullptr) {
      generated_infos = GenerateTermInfos({term}, current_index, ngram_size, kanji_ngram_size, cross_boundary);
      info = generated_infos.empty() ? nullptr : &generated_infos.front();
    }
    return info != nullptr ? SearchTermDocuments(*info, current_index, current_doc_store)
                           : std::vector<storage::DocId>{};
  };
  auto synonym_term_search = [&](const std::string& term) {
    const SearchTermInfo* info = find_precomputed(term);
    const std::string normalized = info != nullptr ? info->normalized_term : current_index->NormalizeText(term);
    auto group = ExpandNormalizedTermWithSynonyms(normalized, expansion_synonyms, current_index, ngram_size,
                                                  kanji_ngram_size, cross_boundary);
    std::vector<storage::DocId> matches;
    for (const auto& variant : group.variants) {
      matches =
          UnionSortedDocuments(std::move(matches), SearchTermDocuments(variant, current_index, current_doc_store));
    }
    return matches;
  };

  // Substring variants of every term the query mentions, materialized on demand
  // and shared by the exclusion verifier, the verification filter and the
  // hybrid-fragment guard.
  std::unordered_map<std::string, std::vector<std::string>> term_variants;
  auto prepare_term = [&](const std::string& term) {
    if (term_variants.find(term) != term_variants.end()) {
      return;
    }
    const SearchTermInfo* info = find_precomputed(term);
    std::string normalized = info != nullptr ? info->normalized_term : current_index->NormalizeText(term);
    if (normalized.empty()) {
      term_variants.emplace(term, std::vector<std::string>{});
    } else if (expansion_synonyms != nullptr) {
      term_variants.emplace(term, expansion_synonyms->Expand(normalized));
    } else {
      term_variants.emplace(term, std::vector<std::string>{std::move(normalized)});
    }
  };
  auto prepare_all_terms = [&]() {
    std::function<void(const query::QueryNode&)> prepare_ast = [&](const query::QueryNode& node) {
      if (node.type == query::NodeType::TERM) {
        prepare_term(node.term);
      }
      for (const auto& child : node.children) {
        if (child != nullptr) {
          prepare_ast(*child);
        }
      }
    };
    prepare_ast(ast);
    for (const auto& and_term : query.and_terms) {
      prepare_term(and_term);
    }
  };
  auto term_present_in = [&](const std::string& text, const std::string& term, bool allow_fuzzy) {
    const auto variants = term_variants.find(term);
    if (variants == term_variants.end()) {
      return false;
    }
    return std::any_of(variants->second.begin(), variants->second.end(), [&](const std::string& variant) {
      return allow_fuzzy ? FuzzyTermPresent(text, variant, *fuzzy_max_distance)
                         : text.find(variant) != std::string::npos;
    });
  };
  auto matches_ast = [&](const query::QueryNode& node, const std::string& text, bool allow_fuzzy) {
    return BooleanAstMatchesExpandedText(node, [&](const std::string& term, bool negated) {
      return term_present_in(text, term, allow_fuzzy && !negated);
    });
  };
  auto matches_query_shape = [&](const std::string& text, bool allow_fuzzy) {
    return matches_ast(ast, text, allow_fuzzy) &&
           std::all_of(query.and_terms.begin(), query.and_terms.end(),
                       [&](const std::string& term) { return term_present_in(text, term, allow_fuzzy); });
  };

  // A NOT node removes documents, so its evidence is held to the same
  // verification policy and hybrid-fragment guard as the positive terms.
  ExclusionVerifier verify_exclusion;
  if (ContainsAstNot(ast)) {
    const bool policy_verifies =
        full_config != nullptr && ShouldApplyVerifyText(full_config->memory.verify_text, verify_terms_for_mode);
    verify_exclusion = [&, policy_verifies](const std::vector<storage::DocId>& excluded,
                                            const query::QueryNode& negated) {
      prepare_all_terms();
      if (!policy_verifies) {
        std::vector<std::string> negated_terms;
        CollectAstTerms(negated, negated_terms);
        const bool hybrid_exact_required =
            std::any_of(negated_terms.begin(), negated_terms.end(), [&](const std::string& term) {
              const auto& variants = term_variants.at(term);
              return std::any_of(variants.begin(), variants.end(), [&](const std::string& variant) {
                return HasUncoveredHybridFragment(variant, ngram_size, kanji_ngram_size, cross_boundary);
              });
            });
        if (!hybrid_exact_required) {
          return excluded;
        }
      }
      return RetainCandidatesMatchingText(excluded, current_doc_store, [&](const std::string& text) {
        return matches_ast(negated, text, /*allow_fuzzy=*/false);
      });
    };
  }

  // Enumerating the table allocates and orders one entry per document, so only
  // a query whose answer is genuinely an exclusion pays for it. An exclusion
  // under a conjunction is not such a query: it subtracts from the matches its
  // siblings already produced.
  const auto all_docs = AstNeedsCorpus(ast) ? current_doc_store->GetAllDocIds() : std::vector<storage::DocId>{};
  CorpusProvider corpus = [&all_docs]() -> const std::vector<storage::DocId>& { return all_docs; };

  const AstTermSearch term_search = [&](const std::string& term, bool negated) {
    if (fuzzy_max_distance.has_value() && !negated) {
      return fuzzy_term_search(term);
    }
    return expansion_synonyms != nullptr ? synonym_term_search(term) : regular_term_search(term);
  };
  result.results =
      MaterializeAstDocumentSet(EvaluateBooleanAstExpanded(ast, term_search, corpus, verify_exclusion), corpus);
  result.total_candidates = result.results.size();

  for (const auto& and_term : query.and_terms) {
    const auto and_results = term_search(and_term, /*negated=*/false);
    if (and_results.empty()) {
      result.results.clear();
      result.empty_term_detected = true;
      return result;
    }
    std::vector<storage::DocId> intersection;
    std::set_intersection(result.results.begin(), result.results.end(), and_results.begin(), and_results.end(),
                          std::back_inserter(intersection));
    result.results = std::move(intersection);
    if (result.results.empty()) {
      break;
    }
  }
  result.after_intersection = result.results.size();

  ApplyNotAndFilters(result, query, current_index, current_doc_store, ngram_size, kanji_ngram_size, cross_boundary,
                     expansion_synonyms, precomputed_term_infos,
                     ShouldVerifyExclusions(full_config, verify_terms_for_mode, query.not_terms));

  if (!result.results.empty() && full_config != nullptr &&
      ShouldApplyVerifyText(full_config->memory.verify_text, verify_terms_for_mode)) {
    if (fuzzy_max_distance.has_value() || expansion_synonyms != nullptr) {
      prepare_all_terms();
      result.results = RetainCandidatesMatchingText(result.results, current_doc_store, [&](const std::string& text) {
        return matches_query_shape(text, fuzzy_max_distance.has_value());
      });
    } else {
      TermInfoLookup fallback_term_infos;
      const TermInfoLookup* verify_term_infos = precomputed_term_infos;
      if (verify_term_infos == nullptr) {
        std::vector<std::string> ast_terms;
        CollectAstTerms(ast, ast_terms);
        fallback_term_infos =
            GenerateUniqueTermInfoLookup(ast_terms, current_index, ngram_size, kanji_ngram_size, cross_boundary);
        verify_term_infos = &fallback_term_infos;
      }
      result.results = PostFilterByBooleanText(result.results, ast, *verify_term_infos, current_doc_store);
      std::vector<std::string> normalized_and_terms;
      normalized_and_terms.reserve(query.and_terms.size());
      for (const auto& and_term : query.and_terms) {
        auto info_iter = verify_term_infos->find(and_term);
        normalized_and_terms.push_back(info_iter != verify_term_infos->end() ? info_iter->second.normalized_term
                                                                             : current_index->NormalizeText(and_term));
      }
      result.results = PostFilterByText(result.results, normalized_and_terms, current_doc_store);
    }
  }

  result.results = EnforceExactTextForHybridFragments(
      std::move(result.results), verify_terms_for_mode, current_index, current_doc_store, ngram_size, kanji_ngram_size,
      cross_boundary, [&]() {
        prepare_all_terms();
        return [&](const std::string& text) { return matches_query_shape(text, fuzzy_max_distance.has_value()); };
      });
  return result;
}

SearchPipelineResult ExecuteWithSynonyms(const query::Query& query, const std::vector<SynonymTermGroup>& synonym_groups,
                                         index::Index* current_index, storage::DocumentStore* current_doc_store,
                                         const config::Config* full_config, int ngram_size, int kanji_ngram_size,
                                         bool cross_boundary, size_t filter_threshold,
                                         const query::SynonymDictionary* synonym_dict) {
  (void)filter_threshold;  // Reserved for future optimization
  SearchPipelineResult result;
  bool first_group = true;

  for (const auto& group : synonym_groups) {
    // Union within this synonym group (OR semantics)
    std::vector<storage::DocId> group_results;

    for (const auto& variant : group.variants) {
      if (variant.normalized_term.empty() || (!variant.ngrams.empty() && variant.estimated_size == 0)) {
        continue;
      }

      auto var_results = SearchTermDocuments(variant, current_index, current_doc_store);
      if (group_results.empty()) {
        group_results = std::move(var_results);
      } else {
        std::vector<storage::DocId> merged;
        merged.reserve(group_results.size() + var_results.size());
        std::set_union(group_results.begin(), group_results.end(), var_results.begin(), var_results.end(),
                       std::back_inserter(merged));
        group_results = std::move(merged);
      }
    }

    // Intersect across groups (AND semantics)
    if (first_group) {
      result.total_candidates = group_results.size();
    }
    IntersectSorted(result.results, std::move(group_results), first_group);
  }
  result.after_intersection = result.results.size();

  if (first_group) {
    result.empty_term_detected = true;
    return result;
  }

  const std::vector<std::string> expanded_terms = FlattenSynonymVariants(synonym_groups);

  // Apply NOT filter and column filters
  ApplyNotAndFilters(result, query, current_index, current_doc_store, ngram_size, kanji_ngram_size, cross_boundary,
                     synonym_dict, /*precomputed_infos=*/nullptr,
                     ShouldVerifyExclusions(full_config, expanded_terms, query.not_terms));

  // Apply synonym-aware verify_text
  result.results =
      PostFilterByTextWithSynonyms(result.results, synonym_groups, current_index, current_doc_store, full_config);

  result.results = EnforceExactTextForHybridFragments(std::move(result.results), expanded_terms, current_index,
                                                      current_doc_store, ngram_size, kanji_ngram_size, cross_boundary,
                                                      [&]() { return MakeSynonymGroupsMatcher(synonym_groups); });

  return result;
}

std::vector<storage::DocId> PostFilterByTextWithSynonyms(const std::vector<storage::DocId>& candidates,
                                                         const std::vector<SynonymTermGroup>& synonym_groups,
                                                         index::Index* current_index, storage::DocumentStore* doc_store,
                                                         const config::Config* full_config) {
  (void)current_index;  // Available for future normalization needs

  if (candidates.empty() || full_config == nullptr) {
    return candidates;
  }

  const auto& verify_mode = full_config->memory.verify_text;
  if (!ShouldApplyVerifyText(verify_mode, FlattenSynonymVariants(synonym_groups))) {
    return candidates;
  }

  return RetainCandidatesMatchingText(candidates, doc_store, MakeSynonymGroupsMatcher(synonym_groups));
}

SearchPipelineResult ExecuteWithFuzzy(const query::Query& query, const std::vector<SearchTermInfo>& term_infos,
                                      const std::vector<std::string>& all_search_terms, uint32_t max_distance,
                                      index::Index* current_index, storage::DocumentStore* current_doc_store,
                                      const config::Config* full_config, int ngram_size, int kanji_ngram_size,
                                      bool cross_boundary, size_t filter_threshold) {
  (void)filter_threshold;  // Reserved for future optimization
  SearchPipelineResult result;

  if (term_infos.empty()) {
    result.empty_term_detected = true;
    return result;
  }

  bool first_term = true;
  for (const auto& ti : term_infos) {
    if (ti.ngrams.empty() && ti.normalized_term.empty()) {
      // Genuinely empty term: no candidates can match it.
      result.results.clear();
      result.empty_term_detected = true;
      first_term = false;
      break;
    }

    // SubstringFallbackError, run before this path, guarantees the text
    // storage a term too short for n-grams is scanned in.
    auto term_results = FuzzyTermDocuments(ti, max_distance, current_index, current_doc_store);

    // AND across terms
    if (first_term) {
      result.total_candidates = term_results.size();
    }
    IntersectSorted(result.results, std::move(term_results), first_term);
  }
  result.after_intersection = result.results.size();

  if (first_term) {
    // No terms were processed at all (shouldn't happen since we check term_infos.empty() above)
    result.empty_term_detected = true;
    return result;
  }

  // Apply NOT filter and column filters
  ApplyNotAndFilters(result, query, current_index, current_doc_store, ngram_size, kanji_ngram_size, cross_boundary,
                     /*synonym_dict=*/nullptr, /*precomputed_infos=*/nullptr,
                     ShouldVerifyExclusions(full_config, all_search_terms, query.not_terms));

  // Apply fuzzy verify_text post-filter
  if (!result.results.empty() && full_config != nullptr) {
    const auto& verify_mode = full_config->memory.verify_text;
    if (ShouldApplyVerifyText(verify_mode, all_search_terms)) {
      result.results = PostFilterByFuzzyText(result.results, NormalizeTerms(all_search_terms, current_index),
                                             max_distance, current_doc_store);
    }
  }
  result.results = EnforceExactTextForHybridFragments(
      std::move(result.results), all_search_terms, current_index, current_doc_store, ngram_size, kanji_ngram_size,
      cross_boundary,
      [&]() { return MakeAllTermsFuzzyPresentMatcher(NormalizeTerms(all_search_terms, current_index), max_distance); });

  return result;
}

std::vector<storage::DocId> PostFilterByFuzzyText(const std::vector<storage::DocId>& candidates,
                                                  const std::vector<std::string>& normalized_terms,
                                                  uint32_t max_distance, storage::DocumentStore* doc_store) {
  return RetainCandidatesMatchingText(candidates, doc_store,
                                      MakeAllTermsFuzzyPresentMatcher(normalized_terms, max_distance));
}

namespace {

/// Fail like a positive term does when an exclusion would rest on a term the
/// n-gram index cannot see and no normalized text is stored to scan instead.
std::optional<mygram::utils::Error> NotTermsFallbackError(
    const std::vector<std::string>& not_terms, const query::SynonymDictionary* synonym_dict,
    index::Index* current_index, storage::DocumentStore* current_doc_store, int ngram_size, int kanji_ngram_size,
    bool cross_boundary, const std::vector<SynonymTermGroup>* precomputed_groups = nullptr,
    const std::vector<SearchTermInfo>* precomputed_infos = nullptr) {
  if (not_terms.empty() || current_doc_store == nullptr || current_doc_store->IsStoreTextsEnabled()) {
    return std::nullopt;
  }
  if (synonym_dict == nullptr) {
    if (precomputed_infos != nullptr) {
      return SubstringFallbackError(*precomputed_infos, current_doc_store);
    }
    return SubstringFallbackError(
        GenerateTermInfoNgrams(not_terms, current_index, ngram_size, kanji_ngram_size, cross_boundary),
        current_doc_store);
  }
  const auto generated_groups = precomputed_groups == nullptr
                                    ? GenerateTermsWithSynonymsNgrams(not_terms, synonym_dict, current_index,
                                                                      ngram_size, kanji_ngram_size, cross_boundary)
                                    : std::vector<SynonymTermGroup>{};
  const auto& groups = precomputed_groups != nullptr ? *precomputed_groups : generated_groups;
  for (const auto& group : groups) {
    if (auto error = SubstringFallbackError(group.variants, current_doc_store)) {
      return error;
    }
  }
  return std::nullopt;
}

/// Every live row, less the NOT-term matches, narrowed by the filters, as a bitmap.
///
/// The query cache is neither consulted nor filled; the canonical key is still
/// reported so DEBUG output keeps its shape. The match set is intersected with
/// a live set taken after filtering, so a row deleted meanwhile (whose filter
/// values are already gone and would satisfy IS NULL) is not reported.
Expected<FullPipelineOutput, Error> ExecuteTextlessPipeline(const query::Query& query,
                                                            const FullPipelineParams& params) {
  const auto start_time = std::chrono::high_resolution_clock::now();
  auto* doc_store = params.current_doc_store;
  FullPipelineOutput output;
  output.canonical_cache_key = BuildCanonicalCacheQuery(query, params).cache_key;
  output.cache_miss_reason = CacheMissReason::kDisabled;
  output.path_taken = PipelinePath::REGULAR;

  if (auto error = NotTermsFallbackError(query.not_terms, params.synonym_dict, params.current_index, doc_store,
                                         params.ngram_size, params.kanji_ngram_size, params.cross_boundary_ngrams)) {
    return MakeUnexpected(std::move(*error));
  }

  auto live = doc_store->SnapshotLiveDocs();
  if (!live) {
    return MakeUnexpected(live.error());
  }
  RoaringBitmapPtr matches = std::move(*live);
  output.total_candidates = static_cast<size_t>(roaring_bitmap_get_cardinality(matches.get()));
  output.after_intersection = output.total_candidates;

  if (!query.not_terms.empty()) {
    const auto excluded = CollectNotTermMatches(
        query.not_terms, params.current_index, doc_store, params.ngram_size, params.kanji_ngram_size,
        params.cross_boundary_ngrams, params.synonym_dict, /*precomputed_infos=*/nullptr,
        ShouldVerifyExclusions(params.full_config, /*positive_terms=*/{}, query.not_terms));
    if (!excluded.empty()) {
      RoaringBitmapPtr excluded_bitmap = MakeRoaringFromVector(excluded);
      if (excluded_bitmap == nullptr) {
        return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Failed to allocate exclusion bitmap"));
      }
      roaring_bitmap_andnot_inplace(matches.get(), excluded_bitmap.get());
    }
  }
  output.after_not = static_cast<size_t>(roaring_bitmap_get_cardinality(matches.get()));

  if (!query.filters.empty()) {
    auto filtered = FilterBitmapCandidates(std::move(matches), query.filters, doc_store);
    if (!filtered) {
      return MakeUnexpected(filtered.error());
    }
    matches = std::move(*filtered);
  }

  auto listing = doc_store->SnapshotForListing();
  if (!listing) {
    return MakeUnexpected(listing.error());
  }
  roaring_bitmap_and_inplace(matches.get(), listing->live.get());
  output.after_filters = static_cast<size_t>(roaring_bitmap_get_cardinality(matches.get()));
  output.total_matched = output.after_filters;
  output.match_set = std::move(matches);
  output.pk_order_exceptions = std::move(listing->pk_order_exceptions);

  const auto end_time = std::chrono::high_resolution_clock::now();
  output.query_time_ms = std::chrono::duration<double, std::milli>(end_time - start_time).count();
  return output;
}

/// The search-text path of ExecuteFullPipeline; the caller has validated its inputs.
Expected<FullPipelineOutput, Error> ExecuteTextPipeline(const query::Query& query, const FullPipelineParams& params) {
  FullPipelineOutput output;

  query::QueryASTParser ast_parser;
  const std::string& semantic_expression = SemanticSearchExpression(query);
  auto boolean_ast = ast_parser.Parse(semantic_expression);
  const bool has_boolean_syntax = ContainsBooleanSyntax(semantic_expression);
  if (!boolean_ast && has_boolean_syntax) {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kQueryExpressionParseError,
                                 "Invalid boolean search expression: " + ast_parser.GetError()));
  }

  const query::Query cache_query = BuildCanonicalCacheQuery(query, params);
  output.canonical_cache_key = cache_query.cache_key;

  // Try cache lookup first (skip if caller already checked)
  auto cache_lookup_start = std::chrono::high_resolution_clock::now();
  if (params.skip_cache_lookup) {
    // Caller already performed cache lookup; skip to avoid redundant hash
    // computation and lock acquisition on every cache miss. Treat as
    // "disabled" from this pipeline's perspective: the lookup outcome is
    // owned by the caller and not represented here.
    output.cache_miss_reason = CacheMissReason::kDisabled;
  } else {
    CacheMissReason miss_reason = CacheMissReason::kDisabled;
    auto cache_result = TryCacheLookup(cache_query, params.cache_manager, params.current_doc_store, &miss_reason);
    output.cache_miss_reason = miss_reason;
    if (cache_result) {
      auto cache_lookup_end = std::chrono::high_resolution_clock::now();
      output.results = std::move(cache_result->results);
      output.cache_hit = true;
      output.cache_age_ms = cache_result->cache_age_ms;
      output.cache_saved_ms = cache_result->cache_saved_ms;
      output.path_taken = PipelinePath::CACHE_HIT;
      output.query_time_ms = std::chrono::duration<double, std::milli>(cache_lookup_end - cache_lookup_start).count();

      // Reconstruct the same positive/scoring term list as the miss path.
      // Falling back to the raw boolean expression made cache-hit highlights
      // include operators and NOT-excluded terms.
      if (boolean_ast && has_boolean_syntax) {
        CollectAstScoringTerms(*boolean_ast, output.all_search_terms);
      } else if (!query.search_text.empty()) {
        output.all_search_terms.push_back(query.search_text);
      }
      output.all_search_terms.insert(output.all_search_terms.end(), query.and_terms.begin(), query.and_terms.end());
      // A normal cache hit only needs the cached DocIds and raw scoring terms.
      // Term metadata is generated lazily by the debug or BM25 caller when it
      // is actually consumed; rebuilding it here made every hit repeat
      // normalization, n-gram generation, and posting-size probes.
      return output;
    }
  }
  const auto query_work_start = std::chrono::high_resolution_clock::now();

  // Collect all search terms (main + AND terms)
  if (!query.search_text.empty()) {
    output.all_search_terms.push_back(query.search_text);
  }
  output.all_search_terms.insert(output.all_search_terms.end(), query.and_terms.begin(), query.and_terms.end());

  const bool cross_boundary = params.cross_boundary_ngrams;
  const bool compute_term_doc_freq = query.order_by.has_value() && query.order_by->IsScoreSort() &&
                                     params.full_config != nullptr && params.full_config->bm25.enable;
  const bool boolean_path = boolean_ast != nullptr && has_boolean_syntax;
  const bool fuzzy_path = query.fuzzy_max_distance.has_value();
  const query::SynonymDictionary* expansion_synonyms = TermExpansionSynonyms(params.synonym_dict, fuzzy_path);
  const bool synonym_path = expansion_synonyms != nullptr;

  std::vector<std::string> all_boolean_terms;
  std::vector<std::string> verify_terms_for_mode;
  TermInfoLookup term_info_lookup;
  std::vector<SearchTermInfo> not_term_infos;
  std::vector<SearchTermInfo> boolean_not_fallback_infos;
  if (!boolean_path) {
    not_term_infos = GenerateTermInfoNgrams(query.not_terms, params.current_index, params.ngram_size,
                                            params.kanji_ngram_size, cross_boundary);
  }
  for (auto& not_term_info : not_term_infos) {
    not_term_info.is_not_term = true;
  }
  std::vector<SynonymTermGroup> synonym_groups;
  std::vector<SynonymTermGroup> not_synonym_groups;
  std::vector<SearchTermInfo> cache_registration_infos;

  // Prepare every term dependency without touching posting lists. The cache
  // miss must register these n-grams before estimates, document frequencies,
  // or result materialization can race an invalidating mutation.
  if (boolean_path) {
    output.path_taken =
        fuzzy_path ? PipelinePath::FUZZY : (synonym_path ? PipelinePath::SYNONYM : PipelinePath::REGULAR);
    CollectAstTerms(*boolean_ast, all_boolean_terms);
    output.all_search_terms.clear();
    CollectAstScoringTerms(*boolean_ast, output.all_search_terms);
    output.all_search_terms.insert(output.all_search_terms.end(), query.and_terms.begin(), query.and_terms.end());
    verify_terms_for_mode = all_boolean_terms;
    verify_terms_for_mode.insert(verify_terms_for_mode.end(), query.and_terms.begin(), query.and_terms.end());
    std::vector<std::string> metadata_terms = verify_terms_for_mode;
    metadata_terms.insert(metadata_terms.end(), query.not_terms.begin(), query.not_terms.end());
    term_info_lookup = GenerateUniqueTermInfoLookup(metadata_terms, params.current_index, params.ngram_size,
                                                    params.kanji_ngram_size, cross_boundary,
                                                    /*estimate_posting_sizes=*/false);
    cache_registration_infos.reserve(term_info_lookup.size() + query.not_terms.size());
    for (const auto& [term, term_info] : term_info_lookup) {
      cache_registration_infos.push_back(term_info);
    }
    boolean_not_fallback_infos = SelectTermInfos(query.not_terms, term_info_lookup);
    if (synonym_path) {
      not_synonym_groups = GenerateTermsWithSynonymsNgrams(query.not_terms, expansion_synonyms, params.current_index,
                                                           params.ngram_size, params.kanji_ngram_size, cross_boundary);
      for (const auto& group : not_synonym_groups) {
        cache_registration_infos.insert(cache_registration_infos.end(), group.variants.begin(), group.variants.end());
      }
      synonym_groups = GenerateTermsWithSynonymsNgrams(verify_terms_for_mode, expansion_synonyms, params.current_index,
                                                       params.ngram_size, params.kanji_ngram_size, cross_boundary);
      for (const auto& group : synonym_groups) {
        cache_registration_infos.insert(cache_registration_infos.end(), group.variants.begin(), group.variants.end());
      }
    }
  } else {
    output.path_taken =
        fuzzy_path ? PipelinePath::FUZZY : (synonym_path ? PipelinePath::SYNONYM : PipelinePath::REGULAR);
    output.term_infos = GenerateTermInfoNgrams(output.all_search_terms, params.current_index, params.ngram_size,
                                               params.kanji_ngram_size, cross_boundary);
    cache_registration_infos = output.term_infos;
    cache_registration_infos.insert(cache_registration_infos.end(), not_term_infos.begin(), not_term_infos.end());
    if (synonym_path) {
      synonym_groups =
          GenerateTermsWithSynonymsNgrams(output.all_search_terms, expansion_synonyms, params.current_index,
                                          params.ngram_size, params.kanji_ngram_size, cross_boundary);
      not_synonym_groups = GenerateTermsWithSynonymsNgrams(query.not_terms, expansion_synonyms, params.current_index,
                                                           params.ngram_size, params.kanji_ngram_size, cross_boundary);
      for (const auto& group : synonym_groups) {
        cache_registration_infos.insert(cache_registration_infos.end(), group.variants.begin(), group.variants.end());
      }
      for (const auto& group : not_synonym_groups) {
        cache_registration_infos.insert(cache_registration_infos.end(), group.variants.begin(), group.variants.end());
      }
    }
  }

  // These validations inspect only normalized terms and n-gram shapes, so
  // they can fail without opening a pending cache registration.
  if (boolean_path) {
    const auto boolean_term_infos_for_fallback = SelectTermInfos(verify_terms_for_mode, term_info_lookup);
    if (auto error = SubstringFallbackError(boolean_term_infos_for_fallback, params.current_doc_store)) {
      return mygram::utils::MakeUnexpected(std::move(*error));
    }
  } else if (synonym_path) {
    for (const auto& group : synonym_groups) {
      if (auto error = SubstringFallbackError(group.variants, params.current_doc_store)) {
        return mygram::utils::MakeUnexpected(std::move(*error));
      }
    }
  } else if (auto error = SubstringFallbackError(output.term_infos, params.current_doc_store)) {
    return mygram::utils::MakeUnexpected(std::move(*error));
  }
  if (auto error = NotTermsFallbackError(
          query.not_terms, expansion_synonyms, params.current_index, params.current_doc_store, params.ngram_size,
          params.kanji_ngram_size, cross_boundary, synonym_path ? &not_synonym_groups : nullptr,
          synonym_path ? nullptr : (boolean_path ? &boolean_not_fallback_infos : &not_term_infos))) {
    return mygram::utils::MakeUnexpected(std::move(*error));
  }

  const bool verify_text_required =
      params.full_config != nullptr &&
      ShouldApplyVerifyText(params.full_config->memory.verify_text, output.all_search_terms);
  const bool hybrid_exact_required = RequiresExactTextForHybridFragments(
      output.all_search_terms, params.current_index, params.ngram_size, params.kanji_ngram_size, cross_boundary);
  const bool invalidate_on_any_text_change = boolean_path || fuzzy_path || synonym_path ||
                                             RequiresSubstringFallback(cache_registration_infos) ||
                                             verify_text_required || hybrid_exact_required;

  // Query execution cost includes normalization and n-gram construction, but
  // excludes the cache's registration bookkeeping and later payload commit.
  const auto cache_admission_start = std::chrono::high_resolution_clock::now();
  auto registration_ngrams = MergeSortedTermNgramsForCache(cache_registration_infos);
  std::optional<cache::CacheManager::PendingInsert> pending_cache_insert;
  if (params.cache_manager != nullptr && params.cache_manager->IsEnabled() && !cache_registration_infos.empty()) {
    pending_cache_insert =
        params.cache_manager->BeginInsert(cache_query, registration_ngrams, params.ngram_size, params.kanji_ngram_size,
                                          cross_boundary, invalidate_on_any_text_change);
  }
  const auto cache_admission_end = std::chrono::high_resolution_clock::now();
  const double cache_admission_ms =
      std::chrono::duration<double, std::milli>(cache_admission_end - cache_admission_start).count();

  if (boolean_path) {
    for (auto& entry : term_info_lookup) {
      EstimateTermInfoPostingSize(entry.second, params.current_index);
    }
    if (compute_term_doc_freq) {
      std::unordered_set<std::string> scoring_terms(output.all_search_terms.begin(), output.all_search_terms.end());
      for (const auto& scoring_term : scoring_terms) {
        auto info_iter = term_info_lookup.find(scoring_term);
        if (info_iter != term_info_lookup.end()) {
          PopulateTermDocumentFrequency(info_iter->second, params.current_index, params.current_doc_store);
        }
      }
    }
    output.term_infos = SelectTermInfos(output.all_search_terms, term_info_lookup);
  } else if (synonym_path) {
    for (auto& group : synonym_groups) {
      EstimateSynonymGroupPostingSizes(group, params.current_index);
    }
  } else {
    EstimateTermInfoPostingSizes(output.term_infos, params.current_index);
    if (compute_term_doc_freq) {
      for (auto& term_info : output.term_infos) {
        PopulateTermDocumentFrequency(term_info, params.current_index, params.current_doc_store);
      }
    }
  }

  const auto query_cost_ms_at = [&](std::chrono::high_resolution_clock::time_point end_time) {
    return std::max(
        0.0, std::chrono::duration<double, std::milli>(end_time - query_work_start).count() - cache_admission_ms);
  };

  if (boolean_path) {
    auto pipeline_result = ExecuteWithBooleanAst(
        query, *boolean_ast, params.current_index, params.current_doc_store, params.full_config,
        synonym_path ? FlattenSynonymVariants(synonym_groups) : verify_terms_for_mode, params.ngram_size,
        params.kanji_ngram_size, cross_boundary, query.fuzzy_max_distance, expansion_synonyms, &term_info_lookup);

    if (!fuzzy_path && !synonym_path && pipeline_result.results.empty() &&
        // The boolean path always inserts with invalidation on any text change.
        ContainsEmptyPostingTerm(output.term_infos, /*invalidate_on_any_text_change=*/true)) {
      pipeline_result.empty_term_detected = true;
    }

    output.empty_term_detected = pipeline_result.empty_term_detected;
    output.total_candidates = pipeline_result.total_candidates;
    output.after_intersection = pipeline_result.after_intersection;
    output.after_not = pipeline_result.after_not;
    output.after_filters = pipeline_result.after_filters;
    if (pipeline_result.empty_term_detected) {
      output.results.clear();
    } else {
      output.results = std::move(pipeline_result.results);
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    output.query_time_ms = query_cost_ms_at(end_time);

    if (!output.empty_term_detected) {
      auto cache_term_infos = SelectTermInfos(all_boolean_terms, term_info_lookup);
      auto not_term_infos = SelectTermInfos(query.not_terms, term_info_lookup);
      for (auto& not_term_info : not_term_infos) {
        not_term_info.is_not_term = true;
      }
      cache_term_infos.insert(cache_term_infos.end(), std::make_move_iterator(not_term_infos.begin()),
                              std::make_move_iterator(not_term_infos.end()));
      if (IsCacheAdmissible(cache_term_infos, invalidate_on_any_text_change) && pending_cache_insert) {
        params.cache_manager->InsertIfPending(std::move(*pending_cache_insert), cache_query, output.results,
                                              output.query_time_ms);
      }
    }
    return output;
  }

  // Fuzzy search path (takes precedence over synonyms)
  if (query.fuzzy_max_distance.has_value()) {
    auto pipeline_result =
        ExecuteWithFuzzy(query, output.term_infos, output.all_search_terms, *query.fuzzy_max_distance,
                         params.current_index, params.current_doc_store, params.full_config, params.ngram_size,
                         params.kanji_ngram_size, cross_boundary, params.filter_threshold);

    output.empty_term_detected = pipeline_result.empty_term_detected;
    output.total_candidates = pipeline_result.total_candidates;
    output.after_intersection = pipeline_result.after_intersection;
    output.after_not = pipeline_result.after_not;
    output.after_filters = pipeline_result.after_filters;
    if (pipeline_result.empty_term_detected) {
      output.results.clear();
    } else {
      output.results = std::move(pipeline_result.results);
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    output.query_time_ms = query_cost_ms_at(end_time);

    // Do not cache early-exit (empty posting list) results: a missing posting
    // list during one query may not be missing for the next, and a cached
    // empty entry would mask future legitimate results until invalidated.
    if (!output.empty_term_detected) {
      auto cache_term_infos = output.term_infos;
      cache_term_infos.insert(cache_term_infos.end(), not_term_infos.begin(), not_term_infos.end());
      if (IsCacheAdmissible(cache_term_infos, invalidate_on_any_text_change) && pending_cache_insert) {
        params.cache_manager->InsertIfPending(std::move(*pending_cache_insert), cache_query, output.results,
                                              output.query_time_ms);
      }
    }
    return output;
  }

  // Synonym-aware search path
  if (synonym_path) {
    auto pipeline_result = ExecuteWithSynonyms(query, synonym_groups, params.current_index, params.current_doc_store,
                                               params.full_config, params.ngram_size, params.kanji_ngram_size,
                                               cross_boundary, params.filter_threshold, expansion_synonyms);

    output.empty_term_detected = pipeline_result.empty_term_detected;
    output.total_candidates = pipeline_result.total_candidates;
    output.after_intersection = pipeline_result.after_intersection;
    output.after_not = pipeline_result.after_not;
    output.after_filters = pipeline_result.after_filters;
    if (pipeline_result.empty_term_detected) {
      output.results.clear();
    } else {
      output.results = std::move(pipeline_result.results);
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    output.query_time_ms = query_cost_ms_at(end_time);

    // Skip caching for early-exit (empty posting list) -- see fuzzy path comment.
    if (!output.empty_term_detected) {
      std::vector<SearchTermInfo> all_term_infos;
      for (const auto& group : synonym_groups) {
        for (const auto& variant : group.variants) {
          all_term_infos.push_back(variant);
        }
      }
      all_term_infos.insert(all_term_infos.end(), not_term_infos.begin(), not_term_infos.end());
      if (IsCacheAdmissible(all_term_infos, invalidate_on_any_text_change) && pending_cache_insert) {
        params.cache_manager->InsertIfPending(std::move(*pending_cache_insert), cache_query, output.results,
                                              output.query_time_ms);
      }
    }
    return output;
  }

  // Standard search path: generate n-grams for each term and estimate result sizes
  // Sort terms by estimated size (smallest first for faster intersection)
  std::sort(
      output.term_infos.begin(), output.term_infos.end(),
      [](const SearchTermInfo& lhs, const SearchTermInfo& rhs) { return lhs.estimated_size < rhs.estimated_size; });

  // Execute the core search pipeline (intersection, NOT filter, filters, verify_text)
  auto pipeline_result =
      Execute(query, output.term_infos, output.all_search_terms, params.current_index, params.current_doc_store,
              params.full_config, params.ngram_size, params.kanji_ngram_size, cross_boundary, params.filter_threshold);

  output.empty_term_detected = pipeline_result.empty_term_detected;
  output.total_candidates = pipeline_result.total_candidates;
  output.after_intersection = pipeline_result.after_intersection;
  output.after_not = pipeline_result.after_not;
  output.after_filters = pipeline_result.after_filters;
  if (pipeline_result.empty_term_detected) {
    output.results.clear();
  } else {
    output.results = std::move(pipeline_result.results);
  }
  output.semantics_reproducible_by_single_term_ngram_and =
      output.all_search_terms.size() == 1 && output.term_infos.size() == 1 && query.not_terms.empty() &&
      query.filters.empty() && !verify_text_required && !hybrid_exact_required;

  // Calculate query execution time
  auto end_time = std::chrono::high_resolution_clock::now();
  output.query_time_ms = query_cost_ms_at(end_time);

  // Store in cache if enabled. Skip on early-exit (empty posting list); see
  // the fuzzy path for the rationale.
  if (!output.empty_term_detected) {
    auto cache_term_infos = output.term_infos;
    cache_term_infos.insert(cache_term_infos.end(), not_term_infos.begin(), not_term_infos.end());
    if (IsCacheAdmissible(cache_term_infos, invalidate_on_any_text_change) && pending_cache_insert) {
      params.cache_manager->InsertIfPending(std::move(*pending_cache_insert), cache_query, output.results,
                                            output.query_time_ms);
    }
  }

  return output;
}

}  // namespace

mygram::utils::Expected<FullPipelineOutput, mygram::utils::Error> ExecuteFullPipeline(
    const query::Query& query, const FullPipelineParams& params) {
  if (params.current_index == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kIndexNotFound, "Index not available"));
  }
  if (params.current_doc_store == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kIndexNotFound, "Document store not available"));
  }
  if (HasInvalidUtf8SearchTerm(query)) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidToken, "Invalid UTF-8 in query text"));
  }
  if (query.search_text.empty() && query.and_terms.empty()) {
    return ExecuteTextlessPipeline(query, params);
  }
  auto output = ExecuteTextPipeline(query, params);
  if (output) {
    output->total_matched = output->results.size();
  }
  return output;
}

mygram::utils::Expected<FacetPipelineOutput, mygram::utils::Error> ExecuteFacetPipeline(
    const query::Query& query, const FacetPipelineParams& params) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  auto* current_index = params.search.current_index;
  auto* current_doc_store = params.search.current_doc_store;
  if (current_index == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kIndexNotFound, "Index not available"));
  }
  if (current_doc_store == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kIndexNotFound, "Document store not available"));
  }

  auto resolved_column = current_doc_store->ResolveFilterColumnName(query.facet_column);
  if (!resolved_column.has_value()) {
    for (const auto& configured : params.configured_filter_columns) {
      if (mygram::utils::EqualsAsciiCaseInsensitive(configured, query.facet_column)) {
        resolved_column = configured;
        break;
      }
    }
  }
  if (!resolved_column.has_value()) {
    return MakeUnexpected(
        MakeError(ErrorCode::kIndexNotFound, "Facet column \"" + query.facet_column + "\" not found"));
  }

  const auto start_time = std::chrono::high_resolution_clock::now();
  auto filter_index = current_doc_store->GetFilterIndex();
  if (!filter_index) {
    return MakeUnexpected(MakeError(ErrorCode::kIndexNotFound, "Filter index not available"));
  }
  if (params.load_in_progress && params.load_in_progress()) {
    return MakeUnexpected(MakeError(ErrorCode::kServerLoading, "Server is loading, please try again later"));
  }

  FacetPipelineOutput output;
  const bool has_search = !query.search_text.empty() || !query.and_terms.empty();
  const bool has_not = !query.not_terms.empty();
  const bool has_filters = !query.filters.empty();

  if (has_search || has_not || has_filters) {
    auto pipeline_output = ExecuteFullPipeline(query, params.search);
    if (!pipeline_output) {
      return MakeUnexpected(pipeline_output.error());
    }
    output.matched_documents = static_cast<size_t>(pipeline_output->total_matched);
    if (pipeline_output->match_set != nullptr) {
      if (pipeline_output->total_matched > 0) {
        output.value_counts =
            filter_index->GetColumnValueCountsFiltered(*resolved_column, pipeline_output->match_set.get());
      }
    } else if (!pipeline_output->results.empty()) {
      auto result_bitmap = mygram::utils::MakeRoaringFromVector(pipeline_output->results);
      if (result_bitmap == nullptr) {
        return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Failed to allocate result bitmap"));
      }
      pipeline_output->results.clear();
      pipeline_output->results.shrink_to_fit();
      output.value_counts = filter_index->GetColumnValueCountsFiltered(*resolved_column, result_bitmap.get());
    }
  } else {
    output.matched_documents = current_doc_store->Size();
    output.value_counts = filter_index->GetColumnValueCounts(*resolved_column);
  }

  output.total_values = output.value_counts.size();
  const size_t offset = std::min(static_cast<size_t>(query.offset), output.value_counts.size());
  if (offset > 0) {
    output.value_counts.erase(output.value_counts.begin(),
                              output.value_counts.begin() + static_cast<std::ptrdiff_t>(offset));
  }
  if (output.value_counts.size() > query.limit) {
    output.value_counts.resize(query.limit);
  }

  const auto end_time = std::chrono::high_resolution_clock::now();
  output.query_time_ms = std::chrono::duration<double, std::milli>(end_time - start_time).count();
  return output;
}

FullPipelineParams BuildPipelineParamsFromContext(const TableContext& table_ctx, const config::Config* full_config,
                                                  cache::CacheManager* cache_manager, size_t filter_threshold,
                                                  bool attach_bm25_stats) {
  FullPipelineParams params;
  params.current_index = table_ctx.index.get();
  params.current_doc_store = table_ctx.doc_store.get();
  params.full_config = full_config;
  params.cache_manager = cache_manager;
  params.ngram_size = table_ctx.config.ngram_size;
  params.kanji_ngram_size = table_ctx.config.kanji_ngram_size;
  params.cross_boundary_ngrams = table_ctx.config.cross_boundary_ngrams;
  params.filter_threshold = filter_threshold;
  params.primary_key_column = table_ctx.config.primary_key;

  // BM25 stats are only relevant to the SEARCH path (used for `_score`
  // sorting). COUNT-style callers leave them null to keep params minimal and
  // surface accidental wiring at compile time.
  if (attach_bm25_stats) {
    params.bm25_stats = &table_ctx.bm25_stats;
  }

  // Skip empty synonym dictionaries: passing one would force
  // ExecuteFullPipeline down the synonym path even when there's nothing to
  // expand, costing a redundant traversal.
  if (table_ctx.synonym_dict && !table_ctx.synonym_dict->IsEmpty()) {
    params.synonym_dict = table_ctx.synonym_dict.get();
  }

  return params;
}

FacetPipelineParams BuildFacetPipelineParamsFromContext(const TableContext& table_ctx,
                                                        const config::Config* full_config,
                                                        cache::CacheManager* cache_manager, size_t filter_threshold) {
  FacetPipelineParams params;
  params.search = BuildPipelineParamsFromContext(table_ctx, full_config, cache_manager, filter_threshold,
                                                 /*attach_bm25_stats=*/true);
  for (const auto& filter : config::BuildUnifiedFilterConfigs(table_ctx.config)) {
    params.configured_filter_columns.push_back(filter.name);
  }
  return params;
}

}  // namespace mygramdb::server::search_pipeline
