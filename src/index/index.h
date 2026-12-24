/**
 * @file index.h
 * @brief N-gram inverted index
 */

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "index/posting_list.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/hash_utils.h"
#include "utils/roaring_bitmap_ptr.h"
#include "utils/string_utils.h"

namespace mygramdb::storage {
struct DumpLoadAccess;
}  // namespace mygramdb::storage

namespace mygramdb::index {

// Import transparent hash utilities from common header
using mygram::utils::TransparentStringEqual;
using mygram::utils::TransparentStringHash;

// Default n-gram sizes for different character types
constexpr int kDefaultNgramSize = 2;       // Bigrams for ASCII/alphanumeric
constexpr int kDefaultKanjiNgramSize = 1;  // Unigrams for CJK characters

// Default batch size for posting list optimization
constexpr size_t kDefaultOptimizeBatchSize = 10000;

/**
 * @brief N-gram inverted index
 *
 * Maintains posting lists for each n-gram term
 */
class Index {
 public:
  /**
   * @brief Construct index
   * @param ngram_size N-gram size for ASCII/alphanumeric characters (typically 2 for bigrams)
   * @param kanji_ngram_size N-gram size for CJK characters (0 = use ngram_size)
   * @param roaring_threshold Density threshold for Roaring bitmaps
   * @param cross_boundary_ngrams Generate N-grams spanning CJK/non-CJK boundaries
   */
  explicit Index(int ngram_size = kDefaultNgramSize, int kanji_ngram_size = kDefaultKanjiNgramSize,
                 double roaring_threshold = kDefaultRoaringThreshold, bool cross_boundary_ngrams = true,
                 bool normalize_nfkc = true, const std::string& normalize_width = "keep", bool normalize_lower = true);

  ~Index() = default;

  // Delete copy constructor and assignment (contains unique_ptr)
  Index(const Index&) = delete;
  Index& operator=(const Index&) = delete;

  // Delete move constructor and assignment (contains mutex)
  Index(Index&&) = delete;
  Index& operator=(Index&&) = delete;

  /**
   * @brief Document item for batch processing
   */
  struct DocumentItem {
    DocId doc_id;
    std::string text;  // Normalized text content
  };

  /**
   * @brief Add document to index
   *
   * @param doc_id Document ID
   * @param text Normalized text content
   * @return true if document produced N-grams and was indexed, false if text
   *         was too short
   */
  bool AddDocument(DocId doc_id, std::string_view text);

  /**
   * @brief Add multiple documents to index (batch operation, thread-safe)
   *
   * This method is optimized for bulk insertions during snapshot builds.
   * It processes documents in batches to reduce lock contention and improve
   * cache locality.
   *
   * @param documents Vector of documents to add
   * @note This method is thread-safe and can be called from multiple threads
   */
  void AddDocumentBatch(const std::vector<DocumentItem>& documents);

  /**
   * @brief Update document in index
   *
   * @param doc_id Document ID
   * @param old_text Old text content
   * @param new_text New text content
   */
  void UpdateDocument(DocId doc_id, std::string_view old_text, std::string_view new_text);

  /**
   * @brief Remove document from index
   *
   * @param doc_id Document ID
   * @param text Text content
   */
  void RemoveDocument(DocId doc_id, std::string_view text);

  /**
   * @brief Remove a document from every posting list that holds it
   *
   * For a document whose indexed text is not known, such as one restored from
   * a dump written without text. Visits every term unless the document never
   * had postings, so prefer RemoveDocument whenever the text is available.
   *
   * @param doc_id Document ID
   */
  void PurgeDocument(DocId doc_id);

  /**
   * @brief Whether a document may hold postings in this index
   *
   * False means the document holds none, so its indexed text is empty for
   * removal and cache invalidation even when the text itself is not known.
   * True may be stale after postings were removed term by term.
   *
   * @param doc_id Document ID
   */
  [[nodiscard]] bool MayHavePostings(DocId doc_id) const;

  /**
   * @brief Search for documents containing all terms (AND)
   *
   * @param terms Search terms
   * @param limit Maximum number of results (0 = unlimited)
   * @param reverse Return results in reverse order (highest DocIds first)
   * @return Vector of document IDs
   */
  [[nodiscard]] std::vector<DocId> SearchAnd(const std::vector<std::string>& terms, size_t limit = 0,
                                             bool reverse = false) const;

  /**
   * @brief Filter candidate documents by checking membership in posting lists
   *
   * More efficient than full intersection when candidates set is small.
   * @param candidates Candidate document IDs to check
   * @param terms N-gram terms that candidates must match
   * @return Filtered vector of document IDs matching all terms
   */
  [[nodiscard]] std::vector<DocId> FilterByNgrams(const std::vector<DocId>& candidates,
                                                  const std::vector<std::string>& terms) const;

  /**
   * @brief Search for documents containing any term (OR)
   *
   * @param terms Search terms
   * @return Vector of document IDs
   */
  [[nodiscard]] std::vector<DocId> SearchOr(const std::vector<std::string>& terms) const;

  /**
   * @brief Search excluding documents containing any term (NOT)
   *
   * @param all_docs All document IDs in the collection
   * @param terms Terms to exclude
   * @return Vector of document IDs not containing any of the terms
   */
  [[nodiscard]] std::vector<DocId> SearchNot(const std::vector<DocId>& all_docs,
                                             const std::vector<std::string>& terms) const;

  /**
   * @brief Search for documents appearing in at least threshold posting lists
   *
   * Relaxed version of SearchAnd: instead of requiring ALL n-gram posting lists
   * to contain a document, requires at least `threshold` of them.
   * When threshold == terms.size(), equivalent to SearchAnd.
   *
   * Uses k-way sorted merge with counting for efficient threshold matching.
   *
   * @param terms N-gram terms to search
   * @param threshold Minimum number of posting lists a document must appear in
   * @return Sorted vector of document IDs appearing in >= threshold posting lists
   */
  [[nodiscard]] std::vector<DocId> SearchByThreshold(const std::vector<std::string>& terms, size_t threshold) const;

  /**
   * @brief Return the posting-list cardinality for a normalized n-gram term
   *
   * This is a term-level API: it does not parse a search query and does not
   * count full query results.
   *
   * @param term Normalized n-gram term
   * @return Number of documents in the term posting list
   */
  [[nodiscard]] uint64_t PostingSize(std::string_view term) const;

  /**
   * @brief Compatibility alias for PostingSize(term)
   */
  [[nodiscard]] uint64_t Count(std::string_view term) const;

  /**
   * @brief Get total number of unique terms
   */
  [[nodiscard]] size_t TermCount() const {
    std::shared_lock<std::shared_mutex> lock(postings_mutex_);
    return term_postings_.size();
  }

  /**
   * @brief Get total memory usage
   */
  [[nodiscard]] size_t MemoryUsage() const;

  /**
   * @brief Index statistics
   */
  struct IndexStatistics {
    size_t total_terms = 0;
    size_t total_postings = 0;
    size_t delta_encoded_lists = 0;
    size_t roaring_bitmap_lists = 0;
    size_t memory_usage_bytes = 0;
  };

  /**
   * @brief Get index statistics
   * @return Index statistics structure
   */
  [[nodiscard]] IndexStatistics GetStatistics() const;

  /**
   * @brief Optimize all posting lists
   * @param total_docs Total document count
   */
  void Optimize(uint64_t total_docs);

  /**
   * @brief Optimize posting lists in batches (thread-safe, minimal memory overhead)
   * @param total_docs Total document count
   * @param batch_size Number of terms to optimize per batch
   * @param cancelled Optional callback, asked before each batch, that ends the run there. Every term stays
   *                  searchable: the published batches are optimized, the others are untouched.
   * @return false if an optimization is already in progress or @p cancelled ended this one
   */
  bool OptimizeInBatches(uint64_t total_docs, size_t batch_size = kDefaultOptimizeBatchSize,
                         const std::function<bool()>& cancelled = {});

  /**
   * @brief Check if optimization is currently running
   */
  bool IsOptimizing() const { return is_optimizing_.load(); }

  /**
   * @brief Clear all data from index
   */
  void Clear();

  /**
   * @brief Replace postings with data from a validated loaded index.
   *
   * Used by dump/SYNC loading to commit pre-validated table data without
   * deserializing again during the apply phase. The previous live state is
   * retained in @p loaded so a multi-component commit can be rolled back.
   */
  void ReplaceWithLoaded(Index& loaded);

  /**
   * @brief Serialize index to file
   * @param filepath Output file path
   * @return Success or error with context
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> SaveToFile(const std::string& filepath) const;

  /**
   * @brief Serialize index to output stream
   * @param output_stream Output stream
   * @return Success or error with context
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> SaveToStream(std::ostream& output_stream) const;

  /**
   * @brief Deserialize index from file
   * @param filepath Input file path
   * @return Success or error with context
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> LoadFromFile(const std::string& filepath);

  /**
   * @brief Deserialize index from input stream
   * @param input_stream Input stream
   * @param memory_budget_bytes Give up with kStorageDumpReadError once the terms read need more than this many bytes
   * @return Success or error with context
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> LoadFromStream(
      std::istream& input_stream, uint64_t memory_budget_bytes = std::numeric_limits<uint64_t>::max());

  /**
   * @brief Estimate posting list size for a term (thread-safe)
   * @param term Search term
   * @return Estimated size of the posting list, or 0 if term not found
   */
  [[nodiscard]] uint64_t EstimatePostingSize(std::string_view term) const;

  /**
   * @brief Get n-gram size for regular text
   * @return N-gram size (0 for hybrid mode)
   */
  [[nodiscard]] int GetNgramSize() const { return ngram_size_; }

  /**
   * @brief Get n-gram size for Kanji characters
   * @return Kanji n-gram size
   */
  [[nodiscard]] int GetKanjiNgramSize() const { return kanji_ngram_size_; }

  /**
   * @brief Get cross-boundary N-gram generation setting
   * @return true if cross-boundary N-grams are generated
   */
  [[nodiscard]] bool GetCrossBoundaryNgrams() const { return cross_boundary_ngrams_; }

  /**
   * @brief Get configured Roaring bitmap density threshold.
   */
  [[nodiscard]] double GetRoaringThreshold() const { return roaring_threshold_; }

  /** @brief Get NFKC normalization setting */
  [[nodiscard]] bool GetNormalizeNfkc() const { return normalize_nfkc_; }

  /** @brief Get width normalization setting */
  [[nodiscard]] const std::string& GetNormalizeWidth() const { return normalize_width_; }

  /** @brief Get lowercase normalization setting */
  [[nodiscard]] bool GetNormalizeLower() const { return normalize_lower_; }

  /** @brief Normalize text using this index's normalization settings */
  [[nodiscard]] std::string NormalizeText(std::string_view text) const {
    return mygram::utils::NormalizeText(text, normalize_nfkc_, normalize_width_, normalize_lower_);
  }

#ifdef MYGRAMDB_INDEX_TEST_HOOKS
  [[nodiscard]] uint64_t LoadGenerationForTesting() const { return load_generation_.load(std::memory_order_acquire); }
  [[nodiscard]] uint64_t PurgeScanCountForTesting() const { return purge_scan_count_.load(std::memory_order_relaxed); }
#endif

 private:
  // Grants the deterministic ABA regression test access to the private hook
  // below without exposing it in the production API.
  friend class OptimizeConcurrencyTest;
  friend struct mygramdb::storage::DumpLoadAccess;

  int ngram_size_;
  int kanji_ngram_size_;
  double roaring_threshold_;
  bool cross_boundary_ngrams_;
  bool normalize_nfkc_;
  std::string normalize_width_;
  bool normalize_lower_;

  // Term -> Posting list mapping
  // Note: Using shared_ptr instead of unique_ptr to safely handle concurrent access
  // during optimization (Optimize() creates snapshots that need reference counting)
  // Using absl::flat_hash_map with TransparentStringHash for heterogeneous lookup
  // to avoid std::string allocation on every lookup (C++17 compatible)
  absl::flat_hash_map<std::string, std::shared_ptr<PostingList>, TransparentStringHash, TransparentStringEqual>
      term_postings_;

  // Shared mutex for read/write protection
  // - Readers (Search): shared_lock (multiple concurrent readers allowed)
  // - Existing-list mutations: shared_lock plus the PostingList's exclusive lock
  // - Map insert/erase/Optimize: unique_lock
  // Lock ordering (acquire in this order to prevent deadlock):
  //   postings_mutex_ → PostingList::mutex_
  // When postings_mutex_ is held (shared or exclusive), it is safe to call
  // PostingList's lock-free accessors (SizeApprox, MemoryUsageApprox).
  mutable std::shared_mutex postings_mutex_;

  // Flag to prevent concurrent optimization
  std::atomic<bool> is_optimizing_{false};

  // Test-only synchronization point between a batch snapshot and its publish.
  // It stays private so callers cannot alter optimization behavior.
  std::function<void()> before_batch_optimization_publish_hook_for_test_;

  // Test-only point between the removal of a term's last document and the erasure of the term.
  std::function<void()> before_emptied_term_erase_hook_for_test_;

  // Generation counter incremented by LoadFromStream.
  // Optimize checks this before applying results to detect stale data.
  std::atomic<uint64_t> load_generation_{0};

  static constexpr uint64_t kIndexedDocsInvalid = UINT64_MAX;

  // Doc ids that have had postings added. Bits clear only when every posting
  // of the document is removed, so a clear bit means it holds none. Valid while
  // indexed_docs_generation_ equals load_generation_, otherwise rebuilt from
  // the postings on first use. Accessed under postings_mutex_ exclusive, or
  // shared plus indexed_docs_mutex_ (postings_mutex_ → indexed_docs_mutex_ →
  // PostingList::mutex_).
  mutable std::mutex indexed_docs_mutex_;
  mutable mygramdb::utils::RoaringBitmapPtr indexed_docs_;
  mutable uint64_t indexed_docs_generation_ = 0;

#ifdef MYGRAMDB_INDEX_TEST_HOOKS
  std::atomic<uint64_t> purge_scan_count_{0};
#endif

  /**
   * @brief Rebuild indexed_docs_ from the postings unless it is current
   * @return false if the bitmap could not be allocated
   * @pre Caller holds postings_mutex_ exclusive, or shared plus indexed_docs_mutex_
   */
  bool EnsureIndexedDocsLocked() const;

  /**
   * @brief Record that documents are about to gain postings
   * @param doc_ids Document IDs
   */
  void MarkIndexed(const std::vector<DocId>& doc_ids);

  /**
   * @brief Record that a document no longer holds postings
   * @param doc_id Document ID
   */
  void UnmarkIndexed(DocId doc_id);

  /**
   * @brief Estimate indexed_docs_ storage
   * @pre Caller holds postings_mutex_ (shared or exclusive)
   */
  [[nodiscard]] size_t IndexedDocsMemoryUsageLocked() const;

  /**
   * @brief Estimate memory for one posting while postings_mutex_ is held
   * @pre Caller holds postings_mutex_ (shared or exclusive), or @p posting is not published yet
   */
  [[nodiscard]] size_t PostingMemoryUsageLocked(const std::string& term, const PostingList& posting) const;

  /// Flat-map storage of a posting map with @p capacity slots
  [[nodiscard]] static size_t PostingMapMemoryUsage(size_t capacity);

  /**
   * @brief Estimate flat-map storage while postings_mutex_ is held
   * @pre Caller holds postings_mutex_ (shared or exclusive)
   */
  [[nodiscard]] size_t PostingMapMemoryUsageLocked() const;

  /**
   * @brief Get posting list for term (read-only)
   * @param term Search term
   * @return Pointer to posting list, or nullptr if not found
   * @pre Caller must hold postings_mutex_ (shared or exclusive)
   */
  [[nodiscard]] const PostingList* GetPostingList(std::string_view term) const;

  /**
   * @brief Deserialize index from pre-loaded data buffer
   *
   * Core deserialization logic shared by LoadFromFile and LoadFromStream.
   * Takes ownership of the data string to avoid extra copies.
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> LoadFromData(
      std::string data, uint64_t memory_budget_bytes = std::numeric_limits<uint64_t>::max());

  void AddToPostingList(std::string_view term, DocId doc_id);
  void AddBatchToPostingList(std::string_view term, const std::vector<DocId>& doc_ids);
  [[nodiscard]] bool RemoveFromPostingList(std::string_view term, DocId doc_id);

  /**
   * @brief RCU snapshot helpers for lock-free search
   *
   * These methods take a short lock to copy shared_ptrs, then release the lock.
   * The actual search operations can then proceed without holding any lock.
   */

  /**
   * @brief Take snapshot of posting lists for given terms (RCU pattern)
   * @param terms Search terms
   * @return Vector of shared_ptr to posting lists (empty ptr if term not found)
   */
  [[nodiscard]] std::vector<std::shared_ptr<PostingList>> TakePostingSnapshots(
      const std::vector<std::string>& terms) const;

  /**
   * @brief Take snapshot of a single posting list (RCU pattern)
   * @param term Search term
   * @return shared_ptr to posting list (nullptr if term not found)
   */
  [[nodiscard]] std::shared_ptr<PostingList> TakePostingSnapshot(std::string_view term) const;
};

}  // namespace mygramdb::index
