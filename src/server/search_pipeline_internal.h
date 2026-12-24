/**
 * @file search_pipeline_internal.h
 * @brief Internal declarations shared across search pipeline translation units
 */

#pragma once

#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "server/search_pipeline.h"

namespace mygramdb::server::search_pipeline::internal {

// search_terms.cpp

/// Every variant of every group. The verify_text mode and the hybrid-fragment guard are decided on
/// these wherever synonyms are expanded, whichever path executes the query.
std::vector<std::string> FlattenSynonymVariants(const std::vector<SynonymTermGroup>& groups);

/// Synonym dictionary terms are expanded with, positive and NOT alike. FUZZY
/// takes precedence over synonyms on every path.
const query::SynonymDictionary* TermExpansionSynonyms(const query::SynonymDictionary* synonym_dict, bool fuzzy);

bool HasInvalidUtf8SearchTerm(const query::Query& query);

void PopulateTermDocumentFrequency(SearchTermInfo& term_info, index::Index* current_index,
                                   const storage::DocumentStore* current_doc_store);

SearchTermInfo GenerateTermInfoNgrams(const std::string& search_term, index::Index* current_index, int ngram_size,
                                      int kanji_ngram_size, bool cross_boundary_ngrams);

std::vector<SearchTermInfo> GenerateTermInfoNgrams(const std::vector<std::string>& search_terms,
                                                   index::Index* current_index, int ngram_size, int kanji_ngram_size,
                                                   bool cross_boundary_ngrams);

void EstimateTermInfoPostingSize(SearchTermInfo& term_info, index::Index* current_index);

void EstimateTermInfoPostingSizes(std::vector<SearchTermInfo>& term_infos, index::Index* current_index);

using TermInfoLookup = std::unordered_map<std::string, SearchTermInfo>;

TermInfoLookup GenerateUniqueTermInfoLookup(const std::vector<std::string>& terms, index::Index* current_index,
                                            int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams,
                                            bool estimate_posting_sizes = true);

std::vector<SearchTermInfo> SelectTermInfos(const std::vector<std::string>& terms, const TermInfoLookup& lookup);

std::vector<SynonymTermGroup> GenerateTermsWithSynonymsNgrams(const std::vector<std::string>& search_terms,
                                                              const query::SynonymDictionary* synonym_dict,
                                                              index::Index* current_index, int ngram_size,
                                                              int kanji_ngram_size, bool cross_boundary_ngrams);

void EstimateSynonymGroupPostingSizes(SynonymTermGroup& group, index::Index* current_index);

SynonymTermGroup ExpandNormalizedTermWithSynonyms(std::string_view normalized,
                                                  const query::SynonymDictionary* synonym_dict,
                                                  index::Index* current_index, int ngram_size, int kanji_ngram_size,
                                                  bool cross_boundary_ngrams);

}  // namespace mygramdb::server::search_pipeline::internal
