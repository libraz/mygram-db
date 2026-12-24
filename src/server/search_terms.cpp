/**
 * @file search_terms.cpp
 * @brief Search terms of the search pipeline: normalization, n-grams, posting estimates and synonym groups
 */

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "query/substring_search.h"
#include "query/synonym_dictionary.h"
#include "server/search_pipeline.h"
#include "server/search_pipeline_internal.h"
#include "utils/string_utils.h"

namespace mygramdb::server::search_pipeline {

using internal::EstimateSynonymGroupPostingSizes;
using internal::EstimateTermInfoPostingSizes;
using internal::GenerateTermInfoNgrams;
using internal::GenerateTermsWithSynonymsNgrams;
using internal::PopulateTermDocumentFrequency;
namespace internal {

std::vector<std::string> FlattenSynonymVariants(const std::vector<SynonymTermGroup>& groups) {
  std::vector<std::string> variants;
  for (const auto& group : groups) {
    variants.insert(variants.end(), group.normalized_terms.begin(), group.normalized_terms.end());
  }
  return variants;
}

const query::SynonymDictionary* TermExpansionSynonyms(const query::SynonymDictionary* synonym_dict, bool fuzzy) {
  return fuzzy ? nullptr : synonym_dict;
}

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
        if (text != nullptr && query::ContainsBytes(*text, term_info.normalized_term)) {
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

}  // namespace internal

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

namespace internal {

TermInfoLookup GenerateUniqueTermInfoLookup(const std::vector<std::string>& terms, index::Index* current_index,
                                            int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams,
                                            bool estimate_posting_sizes) {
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

}  // namespace internal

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

}  // namespace

namespace internal {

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

}  // namespace internal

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

}  // namespace mygramdb::server::search_pipeline
