/**
 * @file substring_search.h
 * @brief Shared normalized-text substring fallback
 */

#pragma once

#include <cstddef>
#include <cstring>
#include <string_view>
#include <vector>

#include "storage/document_store.h"
#include "types/doc_id.h"
#include "utils/constants.h"

namespace mygramdb::query {

// Documents read per shared lock. With 400k documents and a scan running, p99 writer wait was
// 0.30-0.40 ms at 1024 and 0.11-0.20 ms at 128, where the scan took up to twice as long: a
// smaller chunk trades scan time for a wait that is already below a millisecond.
inline constexpr size_t kNormalizedSubstringChunkSize = 1024;

/**
 * @brief Whether @p text contains @p term, compared by bytes
 *
 * A term that starts outside ASCII is searched for by its last byte: kana share
 * their lead byte, so a search for the first one stops at almost every character.
 * Between valid UTF-8 strings a byte match always falls on character boundaries.
 */
inline bool ContainsBytes(std::string_view text, std::string_view term) {
  if (term.empty()) {
    return true;
  }
  // Verifying 100k documents by the last byte took a fifth to two fifths of find's time for kana
  // and kanji terms; for English terms it ranged from under half to over one and a half times.
  if (static_cast<unsigned char>(term.front()) < mygram::constants::kFirstNonAsciiByte) {
    return text.find(term) != std::string_view::npos;
  }
  if (term.size() > text.size()) {
    return false;
  }
  const size_t prefix_size = term.size() - 1;
  const char* const end = text.data() + text.size();
  const char* candidate = text.data() + prefix_size;
  while (candidate != end) {
    candidate = static_cast<const char*>(std::memchr(candidate, term.back(), static_cast<size_t>(end - candidate)));
    if (candidate == nullptr) {
      return false;
    }
    if (std::memcmp(candidate - prefix_size, term.data(), prefix_size) == 0) {
      return true;
    }
    ++candidate;
  }
  return false;
}

/**
 * @brief Find documents containing a normalized term, reading the stored texts in place
 *
 * Results are returned in ascending DocID order.
 */
inline std::vector<storage::DocId> SearchNormalizedSubstring(std::string_view normalized_term,
                                                             const storage::DocumentStore& doc_store,
                                                             size_t chunk_size = kNormalizedSubstringChunkSize) {
  if (normalized_term.empty() || chunk_size == 0) {
    return {};
  }

  std::vector<storage::DocId> matches;
  doc_store.VisitNormalizedTextChunks(chunk_size,
                                      [&](const std::vector<storage::DocumentStore::NormalizedTextView>& chunk) {
                                        for (const auto& entry : chunk) {
                                          if (ContainsBytes(entry.text, normalized_term)) {
                                            matches.push_back(entry.doc_id);
                                          }
                                        }
                                        return true;
                                      });
  return matches;
}

}  // namespace mygramdb::query
