/**
 * @file search_pipeline_internal.h
 * @brief Internal declarations shared across search pipeline translation units
 */

#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "query/query_ast.h"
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

// search_boolean_ast.cpp

bool ContainsBooleanSyntax(const std::string& search_text);

const std::string& SemanticSearchExpression(const query::Query& query);

void CollectAstTerms(const query::QueryNode& node, std::vector<std::string>& terms);

bool ContainsAstNot(const query::QueryNode& node);

void CollectAstScoringTerms(const query::QueryNode& node, std::vector<std::string>& terms, bool under_not = false);

/// Term callbacks of the boolean evaluators receive the term and whether it stands under a NOT.
/// FUZZY widens what a positive term matches, never what a NOT removes, so negated terms match exactly.
using AstTermMatcher = std::function<bool(const std::string& term, bool negated)>;
using AstTermSearch = std::function<std::vector<storage::DocId>(const std::string& term, bool negated)>;

bool BooleanAstMatchesExpandedText(const query::QueryNode& node, const AstTermMatcher& term_matches,
                                   bool negated = false);

std::vector<storage::DocId> UnionSortedDocuments(std::vector<storage::DocId> lhs, std::vector<storage::DocId> rhs);

std::vector<storage::DocId> SubtractSortedDocuments(const std::vector<storage::DocId>& lhs,
                                                    const std::vector<storage::DocId>& rhs);

std::vector<storage::DocId> IntersectSortedDocuments(const std::vector<storage::DocId>& lhs,
                                                     const std::vector<storage::DocId>& rhs);

/// Narrows an exclusion set to the documents whose stored text really satisfies
/// the negated subexpression. Empty when the verification policy is off.
using ExclusionVerifier =
    std::function<std::vector<storage::DocId>(const std::vector<storage::DocId>&, const query::QueryNode&)>;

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

/// Whether answering a query requires enumerating the table at all.
bool AstNeedsCorpus(const query::QueryNode& node);

AstDocumentSet EvaluateBooleanAstExpanded(const query::QueryNode& node, const AstTermSearch& search_term,
                                          const CorpusProvider& corpus,
                                          const ExclusionVerifier& verify_exclusion = nullptr, bool negated = false);

/// Resolve a subexpression result to the documents it selects.
std::vector<storage::DocId> MaterializeAstDocumentSet(AstDocumentSet evaluated, const CorpusProvider& corpus);

// search_execution.cpp

/// Whether matches are verified against the text: always in mode "all", for ASCII terms only in "ascii".
bool ShouldApplyVerifyText(const std::string& verify_mode, const std::vector<std::string>& terms);

bool RequiresExactTextForHybridFragments(const std::vector<std::string>& terms, index::Index* current_index,
                                         int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams);

/// Decide whether NOT terms must be confirmed against stored text, using the
/// same verification policy the positive terms of the path are judged by.
bool ShouldVerifyExclusions(const config::Config* full_config, const std::vector<std::string>& positive_terms,
                            const std::vector<std::string>& not_terms);

/// Sorted DocIDs matching any NOT term, under the same expansion and verification ApplyNotFilter uses.
std::vector<storage::DocId> CollectNotTermMatches(
    const std::vector<std::string>& not_terms, index::Index* current_index, storage::DocumentStore* current_doc_store,
    int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams, const query::SynonymDictionary* synonym_dict,
    const std::unordered_map<std::string, SearchTermInfo>* precomputed_infos, bool verify_exclusions);

SearchPipelineResult ExecuteWithBooleanAst(const query::Query& query, const query::QueryNode& ast,
                                           index::Index* current_index, storage::DocumentStore* current_doc_store,
                                           const config::Config* full_config,
                                           const std::vector<std::string>& verify_terms_for_mode, int ngram_size,
                                           int kanji_ngram_size, bool cross_boundary,
                                           std::optional<uint32_t> fuzzy_max_distance = std::nullopt,
                                           const query::SynonymDictionary* synonym_dict = nullptr,
                                           const TermInfoLookup* precomputed_term_infos = nullptr);

}  // namespace mygramdb::server::search_pipeline::internal
