/**
 * @file dump_load_access.h
 * @brief Shared atomic table replacement helpers for dump load paths
 */

#pragma once

#include <algorithm>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <vector>

#include "index/index.h"
#include "storage/document_store.h"

namespace mygramdb::storage {

struct DumpLoadAccess {
  struct LoadedTableReplacement {
    std::string table_name;
    index::Index* target_index = nullptr;
    index::Index* loaded_index = nullptr;
    DocumentStore* target_doc_store = nullptr;
    DocumentStore* loaded_doc_store = nullptr;
  };

  /// Whether @p predicate holds for any term of @p index.
  template <typename Predicate>
  [[nodiscard]] static bool AnyTerm(const index::Index& index, const Predicate& predicate) {
    std::shared_lock lock(index.postings_mutex_);
    return std::any_of(index.term_postings_.begin(), index.term_postings_.end(),
                       [&predicate](const auto& entry) { return predicate(entry.first); });
  }

  [[nodiscard]] static bool ReplaceLoadedTables(std::vector<LoadedTableReplacement> replacements) {
    std::sort(replacements.begin(), replacements.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.table_name < rhs.table_name; });

    for (size_t i = 0; i < replacements.size(); ++i) {
      const auto& replacement = replacements[i];
      if (replacement.target_index == nullptr || replacement.loaded_index == nullptr ||
          replacement.target_doc_store == nullptr || replacement.loaded_doc_store == nullptr) {
        return false;
      }
      if (i > 0 && (replacement.table_name == replacements[i - 1].table_name ||
                    replacement.target_index == replacements[i - 1].target_index ||
                    replacement.target_doc_store == replacements[i - 1].target_doc_store)) {
        return false;
      }
    }

    std::vector<std::unique_lock<std::shared_mutex>> target_locks;
    target_locks.reserve(replacements.size() * 2);
    for (const auto& replacement : replacements) {
      target_locks.emplace_back(replacement.target_index->postings_mutex_);
      target_locks.push_back(replacement.target_doc_store->LockForWrite());
    }

    for (const auto& replacement : replacements) {
      replacement.target_index->term_postings_ = std::move(replacement.loaded_index->term_postings_);
      replacement.target_index->load_generation_.fetch_add(1, std::memory_order_acq_rel);

      replacement.target_doc_store->doc_id_to_pk_ = std::move(replacement.loaded_doc_store->doc_id_to_pk_);
      replacement.target_doc_store->pk_to_doc_id_ = std::move(replacement.loaded_doc_store->pk_to_doc_id_);
      // The interned ids only mean anything alongside the name table that
      // assigned them, so both move together.
      replacement.target_doc_store->doc_filters_ = std::move(replacement.loaded_doc_store->doc_filters_);
      replacement.target_doc_store->filter_column_names_ =
          std::move(replacement.loaded_doc_store->filter_column_names_);
      replacement.target_doc_store->filter_column_ids_ = std::move(replacement.loaded_doc_store->filter_column_ids_);
      replacement.target_doc_store->doc_texts_ = std::move(replacement.loaded_doc_store->doc_texts_);
      replacement.target_doc_store->original_texts_ = std::move(replacement.loaded_doc_store->original_texts_);
      replacement.target_doc_store->filter_index_ = std::move(replacement.loaded_doc_store->filter_index_);
      replacement.target_doc_store->next_doc_id_ = replacement.loaded_doc_store->next_doc_id_;
      // Swapped rather than moved so both stores keep valid (non-null) bitmaps.
      replacement.target_doc_store->live_docs_.swap(replacement.loaded_doc_store->live_docs_);
      replacement.target_doc_store->pk_order_exceptions_.swap(replacement.loaded_doc_store->pk_order_exceptions_);
      replacement.target_doc_store->max_ordered_pk_.swap(replacement.loaded_doc_store->max_ordered_pk_);
      replacement.target_doc_store->pk_order_exception_warning_logged_ =
          replacement.loaded_doc_store->pk_order_exception_warning_logged_;
    }
    return true;
  }
};

}  // namespace mygramdb::storage
