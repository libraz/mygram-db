/**
 * @file search_execution.cpp
 * @brief Candidate search and text verification of the regular, synonym, fuzzy and boolean paths
 */

#include <algorithm>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "query/query_ast.h"
#include "query/substring_search.h"
#include "query/synonym_dictionary.h"
#include "server/search_pipeline.h"
#include "server/search_pipeline_internal.h"
#include "utils/constants.h"
#include "utils/edit_distance.h"
#include "utils/string_utils.h"

namespace mygramdb::server::search_pipeline {

using internal::BooleanAstMatchesExpandedText;
using internal::CollectNotTermMatches;
using internal::FlattenSynonymVariants;
using internal::RequiresExactTextForHybridFragments;
using internal::ShouldApplyVerifyText;
using internal::ShouldVerifyExclusions;
namespace internal {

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

bool ShouldApplyVerifyText(const std::string& verify_mode, const std::vector<std::string>& terms) {
  return ShouldApplyVerifyText(verify_mode, terms.begin(), terms.end());
}

}  // namespace internal

namespace {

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

}  // namespace

namespace internal {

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

}  // namespace internal

namespace {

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
                       [&](const std::string& term) { return query::ContainsBytes(text, term); });
  };
}

/// The one FUZZY text matcher: a normalized term is present exactly or within
/// max_distance edits. Every FUZZY verification, flat or boolean, decides
/// through here.
bool FuzzyTermPresent(const std::string& text, const std::string& normalized_term, uint32_t max_distance) {
  // Exact substring match first; it is cheaper than edit distance.
  return query::ContainsBytes(text, normalized_term) ||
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
                       [&](const std::string& term) { return query::ContainsBytes(text, term); });
  };
}

/// Predicate accepting a text that contains at least one term of every synonym
/// group (OR within a group, AND across groups).
auto MakeSynonymGroupsMatcher(const std::vector<SynonymTermGroup>& synonym_groups) {
  return [&synonym_groups](const std::string& text) {
    return std::all_of(synonym_groups.begin(), synonym_groups.end(), [&](const auto& group) {
      return std::any_of(group.normalized_terms.begin(), group.normalized_terms.end(),
                         [&](const std::string& term) { return query::ContainsBytes(text, term); });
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
             query::ContainsBytes(text, info_iter->second.normalized_term);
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

}  // namespace

namespace internal {

bool ShouldVerifyExclusions(const config::Config* full_config, const std::vector<std::string>& positive_terms,
                            const std::vector<std::string>& not_terms) {
  if (full_config == nullptr || not_terms.empty()) {
    return false;
  }
  std::vector<std::string> terms = positive_terms;
  terms.insert(terms.end(), not_terms.begin(), not_terms.end());
  return ShouldApplyVerifyText(full_config->memory.verify_text, terms);
}

}  // namespace internal

namespace {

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

namespace internal {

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

}  // namespace internal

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

std::vector<storage::DocId> PostFilterByText(const std::vector<storage::DocId>& candidates,
                                             const std::vector<std::string>& normalized_terms,
                                             storage::DocumentStore* doc_store) {
  return RetainCandidatesMatchingText(candidates, doc_store, [&](const std::string& text) {
    return std::all_of(normalized_terms.begin(), normalized_terms.end(),
                       [&](const std::string& term) { return query::ContainsBytes(text, term); });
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

namespace internal {

SearchPipelineResult ExecuteWithBooleanAst(const query::Query& query, const query::QueryNode& ast,
                                           index::Index* current_index, storage::DocumentStore* current_doc_store,
                                           const config::Config* full_config,
                                           const std::vector<std::string>& verify_terms_for_mode, int ngram_size,
                                           int kanji_ngram_size, bool cross_boundary,
                                           std::optional<uint32_t> fuzzy_max_distance,
                                           const query::SynonymDictionary* synonym_dict,
                                           const TermInfoLookup* precomputed_term_infos) {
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
      return allow_fuzzy ? FuzzyTermPresent(text, variant, *fuzzy_max_distance) : query::ContainsBytes(text, variant);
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

}  // namespace internal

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

}  // namespace mygramdb::server::search_pipeline
