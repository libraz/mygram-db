/**
 * @file index.cpp
 * @brief N-gram inverted index implementation (core operations)
 */

#include "index/index.h"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <mutex>
#include <new>
#include <queue>
#include <tuple>
#include <unordered_set>

#include "utils/grow_or_terminate.h"
#include "utils/ngram_sets.h"
#include "utils/roaring_bitmap_ptr.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::index {

namespace {

// Query optimization thresholds for streaming vs standard intersection
constexpr double kSelectivityThreshold = 0.5;  // 50% threshold
constexpr size_t kMinSizeThreshold = 10000;    // Don't optimize for tiny lists

/// Posting list of @p term, created when missing. The caller cannot tell whether searches already read
/// @p postings, so a failed growth ends the process for an index that is still being built too.
template <typename PostingMap>
PostingList& FindOrCreatePosting(PostingMap& postings, std::string_view term, double roaring_threshold) {
  std::string key(term);
  auto posting = std::make_shared<PostingList>(roaring_threshold);
  const auto entry =
      mygram::utils::GrowOrTerminate([&] { return postings.try_emplace(std::move(key), std::move(posting)).first; });
  return *entry->second;
}

std::vector<DocId> UnionPostingSnapshots(const std::vector<std::shared_ptr<PostingList>>& snapshots) {
  if (snapshots.empty()) {
    return {};
  }
  if (snapshots.size() == 1) {
    return snapshots.front() != nullptr ? snapshots.front()->GetAll() : std::vector<DocId>{};
  }

  std::vector<std::shared_ptr<PostingList>> unique_snapshots;
  unique_snapshots.reserve(snapshots.size());
  std::unordered_set<const PostingList*> seen;
  seen.reserve(snapshots.size());
  for (const auto& snapshot : snapshots) {
    if (snapshot != nullptr && seen.insert(snapshot.get()).second) {
      unique_snapshots.push_back(snapshot);
    }
  }

  if (unique_snapshots.empty()) {
    return {};
  }
  if (unique_snapshots.size() == 1) {
    return unique_snapshots.front()->GetAll();
  }

  const bool all_roaring = std::all_of(unique_snapshots.begin(), unique_snapshots.end(), [](const auto& snapshot) {
    return snapshot->GetStrategy() == PostingStrategy::kRoaringBitmap;
  });
  if (all_roaring) {
    // Union returns a fresh PostingList, so immutable search snapshots remain
    // untouched while Roaring performs the OR without materializing each side.
    auto united = unique_snapshots[0]->Union(*unique_snapshots[1]);
    for (size_t i = 2; i < unique_snapshots.size() && united->GetStrategy() == PostingStrategy::kRoaringBitmap; ++i) {
      united = united->Union(*unique_snapshots[i]);
    }
    if (united->GetStrategy() == PostingStrategy::kRoaringBitmap) {
      return united->GetAll();
    }
    // PostingList::Union falls back to delta storage if Roaring allocation
    // fails. Re-run the established sorted-vector path over the snapshots.
  }

  std::vector<DocId> result;
  std::vector<DocId> temp;
  for (const auto& snapshot : unique_snapshots) {
    auto term_docs = snapshot->GetAll();
    temp.clear();
    temp.reserve(result.size() + term_docs.size());
    std::set_union(result.begin(), result.end(), term_docs.begin(), term_docs.end(), std::back_inserter(temp));
    result.swap(temp);
  }
  return result;
}

}  // namespace

Index::Index(int ngram_size, int kanji_ngram_size, double roaring_threshold, bool cross_boundary_ngrams,
             bool normalize_nfkc, const std::string& normalize_width, bool normalize_lower)
    : ngram_size_(ngram_size),
      kanji_ngram_size_(kanji_ngram_size > 0 ? kanji_ngram_size : ngram_size),
      roaring_threshold_(roaring_threshold),
      cross_boundary_ngrams_(cross_boundary_ngrams),
      normalize_nfkc_(normalize_nfkc),
      normalize_width_(normalize_width),
      normalize_lower_(normalize_lower) {}

bool Index::AddDocument(DocId doc_id, std::string_view text) {
  // Generate n-grams using hybrid mode (no lock needed for this CPU-intensive operation)
  const std::vector<std::string> ngrams =
      mygram::utils::DistinctNgrams(text, {ngram_size_, kanji_ngram_size_, cross_boundary_ngrams_});

  // Warn when empty text produces no index entries (document will exist in
  // DocumentStore but will never appear in search results)
  if (ngrams.empty()) {
    mygram::utils::StructuredLog()
        .Event("empty_document_skipped")
        .Field("doc_id", static_cast<uint64_t>(doc_id))
        .Field("text_length", static_cast<uint64_t>(text.size()))
        .Message("Document has no indexable n-grams; it will not appear in search results")
        .Warn();
    return false;
  }

  MarkIndexed({doc_id});

  // Add document to posting list for each unique n-gram
  for (const auto& ngram : ngrams) {
    AddToPostingList(ngram, doc_id);
  }

  const char* mode = (ngram_size_ == 0) ? "hybrid" : "regular";
  mygram::utils::StructuredLog()
      .Event("document_added")
      .Field("doc_id", static_cast<uint64_t>(doc_id))
      .Field("text_length", static_cast<uint64_t>(text.size()))
      .Field("unique_ngrams", static_cast<uint64_t>(ngrams.size()))
      .Field("ngram_size", static_cast<int64_t>(ngram_size_))
      .Field("mode", mode)
      .Debug();
  return true;
}

void Index::AddDocumentBatch(const std::vector<DocumentItem>& documents) {
  if (documents.empty()) {
    return;
  }

  // Groups by whatever ngrams_of returns, so that a packed n-gram becomes a string once per batch.
  const auto add_grouped = [&](auto ngrams_of, auto text_of) {
    using Ngram = typename decltype(ngrams_of(std::string_view{}))::value_type;

    // Step 1: Generate n-grams for all documents (no locking, CPU-intensive)
    absl::flat_hash_map<Ngram, std::vector<DocId>> term_to_docs;
    std::vector<DocId> indexed_doc_ids;
    for (const auto& doc : documents) {
      auto ngrams = ngrams_of(doc.text);
      if (ngrams.empty()) {
        mygram::utils::StructuredLog()
            .Event("empty_document_skipped")
            .Field("doc_id", static_cast<uint64_t>(doc.doc_id))
            .Field("text_length", static_cast<uint64_t>(doc.text.size()))
            .Message("Document has no indexable n-grams; it will not appear in search results")
            .Warn();
        continue;
      }
      for (auto& ngram : ngrams) {
        // Moved in: a key copy that throws inside a slot leaves the table unusable
        auto& doc_ids = term_to_docs[std::move(ngram)];
        // Drops the repeats within a text; a posting list holds each document once whatever it is given
        if (doc_ids.empty() || doc_ids.back() != doc.doc_id) {
          doc_ids.push_back(doc.doc_id);
        }
      }
      indexed_doc_ids.push_back(doc.doc_id);
    }

    MarkIndexed(indexed_doc_ids);

    // Step 2: Sort doc_ids for each term (enables batch insertion optimization)
    for (auto& [term, doc_ids] : term_to_docs) {
      std::sort(doc_ids.begin(), doc_ids.end());
    }

    // Step 3: Existing terms take only the shared map lock and serialize at the
    // individual posting list.
    for (const auto& [term, doc_ids] : term_to_docs) {
      AddBatchToPostingList(text_of(term), doc_ids);
    }
  };

  const mygram::utils::NgramRule rule{ngram_size_, kanji_ngram_size_, cross_boundary_ngrams_};
  if (mygram::utils::PacksNgrams(rule)) {
    add_grouped([&](std::string_view text) { return mygram::utils::PackedNgramsOf(text, rule); },
                mygram::utils::UnpackNgram);
  } else {
    add_grouped([&](std::string_view text) { return mygram::utils::DistinctNgrams(text, rule); },
                [](const std::string& term) -> const std::string& { return term; });
  }
}

void Index::UpdateDocument(DocId doc_id, std::string_view old_text, std::string_view new_text) {
  // No lock needed for this CPU-intensive operation
  const auto diff =
      mygram::utils::DiffNgrams(old_text, new_text, {ngram_size_, kanji_ngram_size_, cross_boundary_ngrams_});

  // Keep UPDATE observability consistent with INSERT and batch loading. A
  // document whose replacement text produces no n-grams remains in the
  // DocumentStore but cannot be found by n-gram search, so operators need a
  // warning rather than a silent disappearance from search results.
  if (!diff.new_has_ngrams) {
    mygram::utils::StructuredLog()
        .Event("empty_document_skipped")
        .Field("doc_id", static_cast<uint64_t>(doc_id))
        .Field("text_length", static_cast<uint64_t>(new_text.size()))
        .Message("Updated document has no indexable n-grams; it will not appear in search results")
        .Warn();
  }

  // Remove doc from n-grams that are no longer present
  size_t empty_lists_removed = 0;
  for (const auto& ngram : diff.removed) {
    if (RemoveFromPostingList(ngram, doc_id)) {
      empty_lists_removed++;
    }
  }

  if (!diff.new_has_ngrams) {
    UnmarkIndexed(doc_id);
  }

  // Add doc to new n-grams
  if (!diff.added.empty()) {
    MarkIndexed({doc_id});
  }
  for (const auto& ngram : diff.added) {
    AddToPostingList(ngram, doc_id);
  }

  mygram::utils::StructuredLog()
      .Event("document_updated")
      .Field("doc_id", static_cast<uint64_t>(doc_id))
      .Field("ngrams_removed", static_cast<uint64_t>(diff.removed.size()))
      .Field("ngrams_added", static_cast<uint64_t>(diff.added.size()))
      .Field("empty_lists_removed", static_cast<uint64_t>(empty_lists_removed))
      .Debug();
}

void Index::RemoveDocument(DocId doc_id, std::string_view text) {
  // Generate n-grams (no lock needed for CPU-intensive operation)
  const std::vector<std::string> ngrams =
      mygram::utils::DistinctNgrams(text, {ngram_size_, kanji_ngram_size_, cross_boundary_ngrams_});

  // Remove document from posting list for each n-gram
  size_t empty_lists_removed = 0;
  for (const auto& ngram : ngrams) {
    if (RemoveFromPostingList(ngram, doc_id)) {
      empty_lists_removed++;
    }
  }
  UnmarkIndexed(doc_id);

  mygram::utils::StructuredLog()
      .Event("document_removed")
      .Field("doc_id", static_cast<uint64_t>(doc_id))
      .Field("ngrams_removed", static_cast<uint64_t>(ngrams.size()))
      .Field("empty_lists_removed", static_cast<uint64_t>(empty_lists_removed))
      .Debug();
}

void Index::PurgeDocument(DocId doc_id) {
  std::vector<std::string> terms;
  {
    std::shared_lock<std::shared_mutex> lock(postings_mutex_);
    {
      std::lock_guard<std::mutex> docs_lock(indexed_docs_mutex_);
      if (EnsureIndexedDocsLocked() && !roaring_bitmap_contains(indexed_docs_.get(), doc_id)) {
        return;
      }
    }
#ifdef MYGRAMDB_INDEX_TEST_HOOKS
    purge_scan_count_.fetch_add(1, std::memory_order_relaxed);
#endif
    for (const auto& [term, posting] : term_postings_) {
      if (posting->Contains(doc_id)) {
        terms.push_back(term);
      }
    }
  }

  size_t empty_lists_removed = 0;
  for (const auto& term : terms) {
    if (RemoveFromPostingList(term, doc_id)) {
      empty_lists_removed++;
    }
  }

  UnmarkIndexed(doc_id);

  mygram::utils::StructuredLog()
      .Event("document_purged")
      .Field("doc_id", static_cast<uint64_t>(doc_id))
      .Field("ngrams_removed", static_cast<uint64_t>(terms.size()))
      .Field("empty_lists_removed", static_cast<uint64_t>(empty_lists_removed))
      .Debug();
}

std::vector<DocId> Index::SearchAnd(const std::vector<std::string>& terms, size_t limit, bool reverse) const {
  // RCU pattern: Take snapshot of posting lists under short lock, then search without lock
  // This reduces lock contention under high concurrency

  if (terms.empty()) {
    return {};
  }

  // Take snapshot of all posting lists (short lock)
  auto snapshots = TakePostingSnapshots(terms);

  // Check if any term is missing
  for (const auto& snapshot : snapshots) {
    if (snapshot == nullptr) {
      return {};  // No documents if any term is missing
    }
  }

  // From here, no lock is held - search operates on immutable snapshots

  // Optimization: Single term with limit and reverse
  // This is common for "ORDER BY primary_key DESC LIMIT N" queries
  if (terms.size() == 1 && limit > 0 && reverse) {
    return snapshots[0]->GetTopN(limit, true);
  }

  // Roaring posting lists can be intersected without materializing each list
  // as a vector. This is the normal search path too (limit == 0), so do not
  // restrict the bitmap-native operation to the top-N query planner below.
  if (terms.size() > 1 && std::all_of(snapshots.begin(), snapshots.end(), [](const auto& snapshot) {
        return snapshot->GetStrategy() == PostingStrategy::kRoaringBitmap;
      })) {
    // Capture each size before sorting. SizeApprox() reads an atomic that
    // concurrent binlog apply keeps moving, so a comparator that re-read it
    // could answer differently for the same pair and stop being a strict weak
    // ordering part-way through the sort.
    std::vector<std::pair<size_t, const PostingList*>> sized_snapshots;
    sized_snapshots.reserve(snapshots.size());
    for (const auto& snapshot : snapshots) {
      sized_snapshots.emplace_back(snapshot->SizeApprox(), snapshot.get());
    }
    std::sort(sized_snapshots.begin(), sized_snapshots.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

    std::unique_ptr<PostingList> intersected = sized_snapshots[0].second->Intersect(*sized_snapshots[1].second);
    for (size_t i = 2; i < sized_snapshots.size() && intersected->SizeApprox() != 0; ++i) {
      intersected = intersected->Intersect(*sized_snapshots[i].second);
    }
    return intersected->GetTopN(limit, reverse);
  }

  // NEW Optimization: Multi-term with limit and reverse (for multi-ngram queries)
  // Query planning: Use statistics to choose the best execution strategy
  if (terms.size() > 1 && limit > 0 && reverse) {
    // Step 1: Gather statistics (cheap: O(N) where N = number of terms)
    std::vector<std::pair<size_t, const PostingList*>> term_info;
    term_info.reserve(terms.size());

    for (const auto& snapshot : snapshots) {
      // Use SizeApprox() to avoid acquiring per-PostingList mutex on each
      // snapshot. After TakePostingSnapshots(), the shared_ptrs keep the
      // PostingLists alive and the atomic doc_count_ is sufficient for
      // query planning decisions.
      term_info.emplace_back(snapshot->SizeApprox(), snapshot.get());
    }

    // Find min and max sizes for selectivity estimation
    auto min_it = std::min_element(term_info.begin(), term_info.end(),
                                   [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
    auto max_it = std::max_element(term_info.begin(), term_info.end(),
                                   [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

    size_t min_size = min_it->first;
    size_t max_size = max_it->first;

    // Step 2: Estimate intersection selectivity
    // selectivity = min_size / max_size
    // High selectivity (close to 1.0) means terms are highly correlated (e.g., CJK bigrams)
    // Low selectivity (close to 0.0) means terms are independent
    double selectivity = (max_size > 0) ? static_cast<double>(min_size) / static_cast<double>(max_size) : 0.0;

    // Step 3: Query planning - choose execution strategy
    // Strategy 1: Streaming intersection (when selectivity is high)
    //   - Pros: Avoids materializing large result sets, early termination
    //   - Cons: Contains() lookups can be expensive
    //   - Best for: High selectivity (>50%), need only top-N results
    //
    // Strategy 2: Standard intersection (when selectivity is low)
    //   - Pros: Efficient set intersection, no redundant lookups
    //   - Cons: Materializes entire intersection result
    //   - Best for: Low selectivity (<50%), or when result set is small anyway

    bool use_streaming = (selectivity >= kSelectivityThreshold) && (min_size >= kMinSizeThreshold);

    if (use_streaming) {
      // Optimized intersection using PostingList::Intersect() chain
      // This avoids materializing all documents by:
      // 1. Using Roaring bitmap's native AND operation (memory efficient)
      // 2. Only materializing the top N results at the end via GetTopN()
      //
      // Previous implementation called GetAll() on all posting lists,
      // which would allocate 100MB+ per query for large datasets.

      // Start with the smallest posting list and chain intersections
      // Sort by size (smallest first) for optimal intersection order
      std::vector<std::pair<size_t, const PostingList*>> sorted_info = term_info;
      std::sort(sorted_info.begin(), sorted_info.end(),
                [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

      // Chain intersections: result = P1 ∩ P2 ∩ P3 ∩ ...
      std::unique_ptr<PostingList> intersected = sorted_info[0].second->Intersect(*sorted_info[1].second);

      for (size_t i = 2; i < sorted_info.size(); ++i) {
        intersected = intersected->Intersect(*sorted_info[i].second);
        // Early termination if intersection becomes empty
        if (intersected->SizeApprox() == 0) {
          break;
        }
      }

      // Get only the top N results (reverse order for DESC)
      auto result = intersected->GetTopN(limit, true);

      mygram::utils::StructuredLog()
          .Event("intersect_chain_search")
          .Field("terms", static_cast<uint64_t>(terms.size()))
          .Field("selectivity", selectivity)
          .Field("min_size", static_cast<uint64_t>(min_size))
          .Field("max_size", static_cast<uint64_t>(max_size))
          .Field("intersected_size", intersected->SizeApprox())
          .Field("found", static_cast<uint64_t>(result.size()))
          .Debug();
      return result;
    }
    mygram::utils::StructuredLog()
        .Event("standard_intersection_search")
        .Field("selectivity", selectivity)
        .Field("min_size", static_cast<uint64_t>(min_size))
        .Field("max_size", static_cast<uint64_t>(max_size))
        .Debug();
    // Fall through to standard path
  }

  // Standard path: materialize the smallest list and narrow it against the
  // rest, so neither the copy nor the work scales with the largest list.
  // Sizes are captured once for the same reason as in the Roaring path above.
  std::vector<std::pair<size_t, const PostingList*>> by_size;
  by_size.reserve(snapshots.size());
  for (const auto& snapshot : snapshots) {
    by_size.emplace_back(snapshot->SizeApprox(), snapshot.get());
  }
  std::sort(by_size.begin(), by_size.end(), [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

  auto result = by_size[0].second->GetAll();
  for (size_t i = 1; i < by_size.size() && !result.empty(); ++i) {
    result = by_size[i].second->RetainPresent(result);
  }

  // Apply limit if specified (optimization: avoid returning more results than needed)
  // Note: offset is applied by ResultSorter, but limit can be applied here to reduce
  // the amount of data passed to the sorting layer.
  if (limit > 0 && result.size() > limit) {
    if (reverse) {
      // Take the last `limit` elements (highest DocIDs)
      result.erase(result.begin(), result.begin() + static_cast<std::ptrdiff_t>(result.size() - limit));
      std::reverse(result.begin(), result.end());
    } else {
      result.resize(limit);
    }
  } else if (reverse) {
    std::reverse(result.begin(), result.end());
  }
  return result;
}

std::vector<DocId> Index::FilterByNgrams(const std::vector<DocId>& candidates,
                                         const std::vector<std::string>& terms) const {
  if (candidates.empty()) {
    return {};
  }

  // Take snapshots of posting lists (RCU pattern, same as SearchAnd)
  auto snapshots = TakePostingSnapshots(terms);
  if (snapshots.empty()) {
    return candidates;  // No terms to filter by
  }
  for (const auto& snapshot : snapshots) {
    if (!snapshot) {
      return {};  // An unknown term matches nothing
    }
  }

  // Walk each posting list once against the candidate list instead of probing
  // it per candidate, which would take a lock and rescan the encoded array for
  // every (candidate, term) pair.
  const bool ascending = std::is_sorted(candidates.begin(), candidates.end());
  std::vector<DocId> sorted_candidates;
  if (!ascending) {
    sorted_candidates = candidates;
    std::sort(sorted_candidates.begin(), sorted_candidates.end());
  }

  std::vector<DocId> retained = snapshots[0]->RetainPresent(ascending ? candidates : sorted_candidates);
  for (size_t i = 1; i < snapshots.size() && !retained.empty(); ++i) {
    retained = snapshots[i]->RetainPresent(retained);
  }

  if (ascending || retained.empty()) {
    return retained;
  }

  // Restore the caller's original ordering, including any repeated candidates.
  const std::unordered_set<DocId> kept(retained.begin(), retained.end());
  std::vector<DocId> ordered;
  ordered.reserve(retained.size());
  for (const DocId doc_id : candidates) {
    if (kept.find(doc_id) != kept.end()) {
      ordered.push_back(doc_id);
    }
  }
  return ordered;
}

std::vector<DocId> Index::SearchOr(const std::vector<std::string>& terms) const {
  // RCU pattern: Take snapshot of posting lists under short lock, then search without lock
  if (terms.empty()) {
    return {};
  }

  // Take snapshot of all posting lists (short lock)
  auto snapshots = TakePostingSnapshots(terms);

  // From here, no lock is held - search operates on immutable snapshots.
  return UnionPostingSnapshots(snapshots);
}

std::vector<DocId> Index::SearchNot(const std::vector<DocId>& all_docs, const std::vector<std::string>& terms) const {
  if (terms.empty()) {
    return all_docs;
  }

  // RCU pattern: Take snapshot of posting lists under short lock, then search without lock
  auto snapshots = TakePostingSnapshots(terms);

  // From here, no lock is held - search operates on immutable snapshots.
  const std::vector<DocId> excluded_docs = UnionPostingSnapshots(snapshots);

  // Return set difference: all_docs - excluded_docs
  std::vector<DocId> result;
  std::set_difference(all_docs.begin(), all_docs.end(), excluded_docs.begin(), excluded_docs.end(),
                      std::back_inserter(result));

  return result;
}

std::vector<DocId> Index::SearchByThreshold(const std::vector<std::string>& terms, size_t threshold) const {
  if (terms.empty() || threshold == 0) {
    return {};
  }

  // A query term is a membership criterion, not a multiplicity. Repeated
  // terms must not make one posting list contribute several matches toward a
  // threshold. Deduplicate before both the fast path and snapshotting.
  std::vector<std::string> unique_terms = terms;
  mygram::utils::DeduplicateSorted(unique_terms);

  if (threshold > unique_terms.size()) {
    return {};
  }

  // Delegate to SearchAnd when every distinct term is required.
  if (threshold == unique_terms.size()) {
    return SearchAnd(unique_terms);
  }

  // RCU pattern: Take snapshot of posting lists under short lock
  auto snapshots = TakePostingSnapshots(unique_terms);

  // Collect non-null snapshots (missing n-grams don't count toward threshold)
  std::vector<std::shared_ptr<PostingList>> valid_snapshots;
  valid_snapshots.reserve(snapshots.size());
  for (auto& snapshot : snapshots) {
    if (snapshot != nullptr) {
      valid_snapshots.push_back(std::move(snapshot));
    }
  }

  // If fewer valid posting lists than threshold, no document can meet it
  if (valid_snapshots.size() < threshold) {
    return {};
  }

  // Count occurrences across the lists as a ladder of bitmaps: levels[j] holds
  // the documents seen in at least j+1 lists. Folding one list in at a time
  // keeps a single posting list resident, so a request costs the longest list
  // rather than the sum of every candidate list, and the ladder itself stays
  // compressed no matter how large the corpus is.
  //
  // An unallocatable bitmap is reported the way the vectors this replaced
  // reported it. Returning an empty answer instead would turn exhaustion into a
  // silently wrong result set.
  std::vector<utils::RoaringBitmapPtr> levels;
  levels.reserve(threshold);
  for (size_t level = 0; level < threshold; ++level) {
    levels.push_back(utils::MakeEmptyRoaring());
    if (levels.back() == nullptr) {
      throw std::bad_alloc();
    }
  }

  const size_t list_count = valid_snapshots.size();
  size_t lowest_live_level = 0;
  for (size_t i = 0; i < list_count; ++i) {
    {
      std::vector<DocId> docs = valid_snapshots[i]->GetAll();
      utils::RoaringBitmapPtr current = utils::MakeRoaringFromVector(docs);
      if (current == nullptr) {
        throw std::bad_alloc();
      }
      // The decoded list is not needed once the bitmap holds it; releasing it
      // here is what keeps only one list resident at a time.
      docs.clear();
      docs.shrink_to_fit();

      // Promote from the top down so a document is not counted twice for this
      // list: level j takes from level j-1 before level j-1 sees the list.
      for (size_t level = threshold - 1; level >= 1; --level) {
        if (level - 1 < lowest_live_level) {
          break;
        }
        utils::RoaringBitmapPtr promoted(roaring_bitmap_and(levels[level - 1].get(), current.get()));
        if (promoted == nullptr) {
          throw std::bad_alloc();
        }
        roaring_bitmap_or_inplace(levels[level].get(), promoted.get());
      }
      if (lowest_live_level == 0) {
        roaring_bitmap_or_inplace(levels[0].get(), current.get());
      }
    }

    // A document counted c times needs threshold - c more lists to qualify.
    // Once no such list remains, the levels below that count can never
    // contribute and their memory is released.
    const size_t remaining_lists = list_count - 1 - i;
    const size_t min_viable_count = threshold > remaining_lists ? threshold - remaining_lists : 1;
    while (lowest_live_level + 1 < min_viable_count) {
      roaring_bitmap_clear(levels[lowest_live_level].get());
      ++lowest_live_level;
    }
  }

  const roaring_bitmap_t* qualified = levels[threshold - 1].get();
  std::vector<DocId> result(roaring_bitmap_get_cardinality(qualified));
  if (!result.empty()) {
    roaring_bitmap_to_uint32_array(qualified, result.data());
  }
  return result;  // Already sorted (roaring guarantees sorted order)
}

bool Index::MayHavePostings(DocId doc_id) const {
  std::shared_lock<std::shared_mutex> lock(postings_mutex_);
  std::lock_guard<std::mutex> docs_lock(indexed_docs_mutex_);
  return !EnsureIndexedDocsLocked() || roaring_bitmap_contains(indexed_docs_.get(), doc_id);
}

bool Index::EnsureIndexedDocsLocked() const {
  const uint64_t generation = load_generation_.load(std::memory_order_acquire);
  if (indexed_docs_ != nullptr && indexed_docs_generation_ == generation) {
    return true;
  }
  mygramdb::utils::RoaringBitmapPtr rebuilt = mygramdb::utils::MakeEmptyRoaring();
  if (rebuilt == nullptr) {
    return false;
  }
  for (const auto& [term, posting] : term_postings_) {
    const std::vector<DocId> doc_ids = posting->GetAll();
    roaring_bitmap_add_many(rebuilt.get(), doc_ids.size(), doc_ids.data());
  }
  indexed_docs_ = std::move(rebuilt);
  indexed_docs_generation_ = generation;
  return true;
}

void Index::MarkIndexed(const std::vector<DocId>& doc_ids) {
  if (doc_ids.empty()) {
    return;
  }
  std::shared_lock<std::shared_mutex> lock(postings_mutex_);
  std::lock_guard<std::mutex> docs_lock(indexed_docs_mutex_);
  // An unallocatable bitmap stays invalid, which keeps every purge on the full scan.
  if (EnsureIndexedDocsLocked()) {
    roaring_bitmap_add_many(indexed_docs_.get(), doc_ids.size(), doc_ids.data());
  }
}

void Index::UnmarkIndexed(DocId doc_id) {
  std::shared_lock<std::shared_mutex> lock(postings_mutex_);
  std::lock_guard<std::mutex> docs_lock(indexed_docs_mutex_);
  if (EnsureIndexedDocsLocked()) {
    roaring_bitmap_remove(indexed_docs_.get(), doc_id);
  }
}

size_t Index::IndexedDocsMemoryUsageLocked() const {
  std::lock_guard<std::mutex> docs_lock(indexed_docs_mutex_);
  if (indexed_docs_ == nullptr) {
    return 0;
  }
  return roaring_bitmap_portable_size_in_bytes(indexed_docs_.get());
}

uint64_t Index::PostingSize(std::string_view term) const {
  // RCU pattern: Take snapshot under short lock, then access without lock
  auto snapshot = TakePostingSnapshot(term);
  return (snapshot != nullptr) ? snapshot->Size() : 0;
}

uint64_t Index::Count(std::string_view term) const {
  return PostingSize(term);
}

size_t Index::PostingMapMemoryUsage(size_t capacity) {
  constexpr size_t kControlByteSize = 1;
  return capacity * (sizeof(std::pair<std::string, std::shared_ptr<PostingList>>) + kControlByteSize);
}

size_t Index::PostingMapMemoryUsageLocked() const {
  return PostingMapMemoryUsage(term_postings_.capacity());
}

size_t Index::PostingMemoryUsageLocked(const std::string& term, const PostingList& posting) const {
  // make_shared co-allocates each PostingList and its control block. The map
  // slot below already includes the shared_ptr object, so count only the
  // control block's vptr and reference counters here.
  constexpr size_t kSharedControlBlockBytes = sizeof(void*) + 2 * sizeof(size_t);
  constexpr size_t kDeltaVectorObjectBytes = sizeof(std::vector<uint32_t>);
  static const size_t kSmallStringCapacity = std::string{}.capacity();

  size_t total = sizeof(PostingList) + kSharedControlBlockBytes;

  // The flat-map slot already includes the string object. Count only heap
  // storage when the term exceeds this implementation's inline capacity.
  if (term.capacity() > kSmallStringCapacity) {
    total += term.capacity();
  }

  // Delta lists cache the vector's inline object size as well as its heap
  // capacity. sizeof(PostingList) already includes that member, so retain
  // only the separately allocated vector storage here.
  size_t posting_bytes = posting.MemoryUsageApprox();
  if (posting.GetStrategy() == PostingStrategy::kFixedWidthDelta) {
    posting_bytes = posting_bytes >= kDeltaVectorObjectBytes ? posting_bytes - kDeltaVectorObjectBytes : 0;
  }
  total += posting_bytes;
  return total;
}

size_t Index::MemoryUsage() const {
  std::shared_lock<std::shared_mutex> lock(postings_mutex_);
  size_t total = PostingMapMemoryUsageLocked() + IndexedDocsMemoryUsageLocked();
  for (const auto& [term, posting] : term_postings_) {
    total += PostingMemoryUsageLocked(term, *posting);
  }
  return total;
}

Index::IndexStatistics Index::GetStatistics() const {
  std::shared_lock<std::shared_mutex> lock(postings_mutex_);
  IndexStatistics stats;
  stats.total_terms = term_postings_.size();
  stats.total_postings = 0;
  stats.delta_encoded_lists = 0;
  stats.roaring_bitmap_lists = 0;
  stats.memory_usage_bytes = PostingMapMemoryUsageLocked() + IndexedDocsMemoryUsageLocked();

  for (const auto& [term, posting] : term_postings_) {
    // Count postings (no inner lock — outer shared lock is sufficient)
    stats.total_postings += posting->SizeApprox();

    // Count strategy types
    if (posting->GetStrategy() == PostingStrategy::kFixedWidthDelta) {
      stats.delta_encoded_lists++;
    } else if (posting->GetStrategy() == PostingStrategy::kRoaringBitmap) {
      stats.roaring_bitmap_lists++;
    }

    stats.memory_usage_bytes += PostingMemoryUsageLocked(term, *posting);
  }

  return stats;
}

void Index::Clear() {
  // Acquire exclusive lock for modifying posting lists
  std::unique_lock<std::shared_mutex> lock(postings_mutex_);
  term_postings_.clear();
  load_generation_.fetch_add(1, std::memory_order_acq_rel);
  indexed_docs_.reset();
  mygram::utils::StructuredLog().Event("index_cleared").Info();
}

void Index::ReplaceWithLoaded(Index& loaded) {
  if (this == &loaded) {
    return;
  }

  std::unique_lock<std::shared_mutex> target_lock(postings_mutex_, std::defer_lock);
  std::unique_lock<std::shared_mutex> loaded_lock(loaded.postings_mutex_, std::defer_lock);
  std::lock(target_lock, loaded_lock);
  // Swap rather than move-assign so callers can roll back a multi-component
  // commit (Index + DocumentStore + replication restart) if a later step
  // fails. The loaded object retains the previous live postings until the
  // transaction is known to be durable.
  const bool target_docs_valid = indexed_docs_generation_ == load_generation_.load(std::memory_order_acquire);
  const bool loaded_docs_valid =
      loaded.indexed_docs_generation_ == loaded.load_generation_.load(std::memory_order_acquire);
  term_postings_.swap(loaded.term_postings_);
  indexed_docs_.swap(loaded.indexed_docs_);
  load_generation_.fetch_add(1, std::memory_order_acq_rel);
  indexed_docs_generation_ = loaded_docs_valid ? load_generation_.load(std::memory_order_acquire) : kIndexedDocsInvalid;
  loaded.indexed_docs_generation_ =
      target_docs_valid ? loaded.load_generation_.load(std::memory_order_acquire) : kIndexedDocsInvalid;
}

void Index::AddToPostingList(std::string_view term, DocId doc_id) {
  {
    std::shared_lock<std::shared_mutex> lock(postings_mutex_);
    auto iterator = term_postings_.find(term);
    if (iterator != term_postings_.end()) {
      iterator->second->Add(doc_id);
      return;
    }
  }

  std::unique_lock<std::shared_mutex> lock(postings_mutex_);
  FindOrCreatePosting(term_postings_, term, roaring_threshold_).Add(doc_id);
}

void Index::AddBatchToPostingList(std::string_view term, const std::vector<DocId>& doc_ids) {
  {
    std::shared_lock<std::shared_mutex> lock(postings_mutex_);
    auto iterator = term_postings_.find(term);
    if (iterator != term_postings_.end()) {
      iterator->second->AddBatch(doc_ids);
      return;
    }
  }

  std::unique_lock<std::shared_mutex> lock(postings_mutex_);
  FindOrCreatePosting(term_postings_, term, roaring_threshold_).AddBatch(doc_ids);
}

bool Index::RemoveFromPostingList(std::string_view term, DocId doc_id) {
  {
    // Holding the shared map lock through the per-list mutation prevents an
    // empty-list cleanup from orphaning a concurrent Add on the same object.
    std::shared_lock<std::shared_mutex> lock(postings_mutex_);
    auto iterator = term_postings_.find(term);
    if (iterator == term_postings_.end()) {
      return false;
    }
    const auto& posting = iterator->second;
    posting->Remove(doc_id);
    if (posting->SizeApprox() != 0) {
      return false;
    }
  }

  if (before_emptied_term_erase_hook_for_test_) {
    before_emptied_term_erase_hook_for_test_();
  }

  std::unique_lock<std::shared_mutex> lock(postings_mutex_);
  auto iterator = term_postings_.find(term);
  // OPTIMIZE may have put another list in place meanwhile; an empty one goes all the same.
  if (iterator != term_postings_.end() && iterator->second->SizeApprox() == 0) {
    term_postings_.erase(iterator);
    return true;
  }
  return false;
}

const PostingList* Index::GetPostingList(std::string_view term) const {
  // NOTE: This method assumes postings_mutex_ is already locked by the caller

  // Heterogeneous lookup via absl::flat_hash_map with TransparentStringHash —
  // no std::string allocation required.
  auto iterator = term_postings_.find(term);
  return iterator != term_postings_.end() ? iterator->second.get() : nullptr;
}

std::vector<std::shared_ptr<PostingList>> Index::TakePostingSnapshots(const std::vector<std::string>& terms) const {
  // RCU pattern: Take short lock to copy shared_ptrs, then release
  // This allows search to proceed without holding any lock
  std::vector<std::shared_ptr<PostingList>> snapshots;
  snapshots.reserve(terms.size());

  {
    std::shared_lock<std::shared_mutex> lock(postings_mutex_);
    for (const auto& term : terms) {
      auto iter = term_postings_.find(term);
      if (iter != term_postings_.end()) {
        snapshots.push_back(iter->second);  // Copy shared_ptr (ref count increment)
      } else {
        snapshots.push_back(nullptr);  // Term not found
      }
    }
  }  // Lock released here

  return snapshots;
}

std::shared_ptr<PostingList> Index::TakePostingSnapshot(std::string_view term) const {
  // RCU pattern: Take short lock to copy shared_ptr, then release
  std::shared_lock<std::shared_mutex> lock(postings_mutex_);
  auto iter = term_postings_.find(term);
  return (iter != term_postings_.end()) ? iter->second : nullptr;
}

uint64_t Index::EstimatePostingSize(std::string_view term) const {
  auto snapshot = TakePostingSnapshot(term);
  return snapshot ? snapshot->Size() : 0;
}

}  // namespace mygramdb::index
