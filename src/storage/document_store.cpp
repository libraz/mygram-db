/**
 * @file document_store.cpp
 * @brief Document store implementation - mutation operations
 */

#include "storage/document_store.h"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <cassert>
#include <charconv>
#include <cmath>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>

#include "storage/document_field_validation.h"
#include "storage/filter_index.h"
#include "utils/fd_guard.h"
#include "utils/structured_log.h"

namespace mygramdb::storage {

using mygram::utils::ErrorCode;

namespace {

std::optional<uint64_t> ParseUnsignedPrimaryKey(std::string_view primary_key) {
  if (primary_key.empty()) {
    return std::nullopt;
  }
  uint64_t value = 0;
  const char* begin = primary_key.data();
  const char* end = begin + primary_key.size();
  auto [ptr, ec] = std::from_chars(begin, end, value);
  if (ec != std::errc{} || ptr != end) {
    return std::nullopt;
  }
  return value;
}

template <typename TextMap>
class StagedTextUpdate {
 public:
  StagedTextUpdate(TextMap& text_map, DocId doc_id, std::string_view text)
      : text_map_(text_map), doc_id_(doc_id), clear_on_commit_(text.empty()) {
    if (clear_on_commit_) {
      return;
    }

    std::string replacement(text);
    const auto existing = text_map_.find(doc_id_);
    if (existing != text_map_.end()) {
      existed_ = true;
      previous_.swap(existing->second);
      existing->second.swap(replacement);
      return;
    }

    text_map_.emplace(doc_id_, std::move(replacement));
    inserted_ = true;
  }

  StagedTextUpdate(const StagedTextUpdate&) = delete;
  StagedTextUpdate& operator=(const StagedTextUpdate&) = delete;
  ~StagedTextUpdate() noexcept { Rollback(); }

  void Commit() noexcept {
    if (clear_on_commit_) {
      text_map_.erase(doc_id_);
    }
    committed_ = true;
  }

 private:
  void Rollback() noexcept {
    if (committed_) {
      return;
    }
    if (inserted_) {
      text_map_.erase(doc_id_);
      return;
    }
    if (existed_) {
      const auto existing = text_map_.find(doc_id_);
      if (existing != text_map_.end()) {
        existing->second.swap(previous_);
      }
    }
  }

  TextMap& text_map_;
  DocId doc_id_;
  std::string previous_;
  bool clear_on_commit_ = false;
  bool existed_ = false;
  bool inserted_ = false;
  bool committed_ = false;
};

}  // namespace

FilterColumnId DocumentStore::InternFilterColumnLocked(std::string_view column_name) {
  const auto existing = filter_column_ids_.find(column_name);
  if (existing != filter_column_ids_.end()) {
    return existing->second;
  }
  const auto column_id = static_cast<FilterColumnId>(filter_column_names_.size());
  filter_column_names_.emplace_back(column_name);
  filter_column_ids_.emplace(filter_column_names_.back(), column_id);
  return column_id;
}

std::optional<FilterColumnId> DocumentStore::FindFilterColumnLocked(std::string_view column_name) const {
  const auto existing = filter_column_ids_.find(column_name);
  if (existing == filter_column_ids_.end()) {
    return std::nullopt;
  }
  return existing->second;
}

DocumentFilterValues DocumentStore::InternFilterMapLocked(const FilterMap& filters) {
  DocumentFilterValues values;
  values.entries.reserve(filters.size());
  for (const auto& [column_name, value] : filters) {
    values.entries.emplace_back(InternFilterColumnLocked(column_name), value);
  }
  std::sort(values.entries.begin(), values.entries.end(),
            [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
  return values;
}

FilterMap DocumentStore::MaterializeFiltersLocked(const DocumentFilterValues& values) const {
  FilterMap filters;
  filters.reserve(values.entries.size());
  for (const auto& [column_id, value] : values.entries) {
    if (column_id < filter_column_names_.size()) {
      filters.emplace(filter_column_names_[column_id], value);
    }
  }
  return filters;
}

DocumentStore::DocumentStore()
    : live_docs_(mygram::utils::MakeEmptyRoaring()),
      pk_order_exceptions_(mygram::utils::MakeEmptyRoaring()),
      filter_index_(std::make_shared<FilterIndex>()) {
  if (live_docs_ == nullptr || pk_order_exceptions_ == nullptr) {
    throw std::bad_alloc();
  }
}

DocumentStore::~DocumentStore() = default;

Expected<DocId, Error> DocumentStore::AddDocument(std::string_view primary_key, const FilterMap& filters,
                                                  std::string_view normalized_text, std::string_view original_text) {
  std::unique_lock lock(mutex_);

  // Check if primary key already exists (heterogeneous lookup via TransparentStringHash)
  auto iterator = pk_to_doc_id_.find(primary_key);
  if (iterator != pk_to_doc_id_.end()) {
    mygram::utils::StructuredLog()
        .Event("storage_warning")
        .Field("type", "duplicate_primary_key")
        .Field("primary_key", primary_key)
        .Field("existing_doc_id", static_cast<uint64_t>(iterator->second))
        .Debug();
    return iterator->second;
  }

  if (auto valid = ValidateIncomingDocumentFields(primary_key, filters, normalized_text, original_text); !valid) {
    return MakeUnexpected(std::move(valid).error());
  }

  // Check for DocID exhaustion: 0 is reserved or already wrapped
  if (next_doc_id_ == 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDocIdExhausted, "DocID space exhausted (4 billion limit reached)", ""));
  }

  // Assign current DocID
  DocId doc_id = next_doc_id_;

  // Allocate the listing-set edits before anything changes; they commit last.
  ListingAddition listing_addition;
  if (auto prepared = PrepareListingAdditionLocked(doc_id, primary_key, listing_addition); !prepared) {
    return MakeUnexpected(std::move(prepared).error());
  }

  // Increment for next allocation, handling wraparound explicitly
  if (next_doc_id_ == UINT32_MAX) {
    // Last valid ID used, set to 0 to trigger error on next call
    next_doc_id_ = 0;
  } else {
    next_doc_id_++;
  }

  // Store mappings - allocate string only on the insert path
  std::string primary_key_str(primary_key);
  doc_id_to_pk_[doc_id] = primary_key_str;
  pk_to_doc_id_[std::move(primary_key_str)] = doc_id;

  // Store filters (index first so failure doesn't leave stale doc_filters_ entry)
  if (!filters.empty()) {
    try {
      auto indexed = filter_index_->AddDocument(doc_id, filters);
      if (!indexed) {
        // Rollback: remove document from maps to maintain consistency
        auto pk_copy = doc_id_to_pk_[doc_id];
        doc_id_to_pk_.erase(doc_id);
        pk_to_doc_id_.erase(pk_copy);
        mygram::utils::StructuredLog()
            .Event("storage_error")
            .Field("type", "filter_index_failed")
            .Field("doc_id", static_cast<uint64_t>(doc_id))
            .Field("error", indexed.error().message())
            .Error();
        return MakeUnexpected(std::move(indexed).error());
      }
      doc_filters_[doc_id] = InternFilterMapLocked(filters);
    } catch (const std::exception& e) {
      // Rollback: remove document from maps to maintain consistency
      auto pk_copy = doc_id_to_pk_[doc_id];
      doc_id_to_pk_.erase(doc_id);
      pk_to_doc_id_.erase(pk_copy);
      mygram::utils::StructuredLog()
          .Event("storage_error")
          .Field("type", "filter_index_failed")
          .Field("doc_id", static_cast<uint64_t>(doc_id))
          .Field("error", e.what())
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageWriteError, "Failed to add document filters", e.what()));
    }
  }

  // Store normalized text for n-gram post-filter verification
  if (store_texts_.load(std::memory_order_relaxed) && !normalized_text.empty()) {
    doc_texts_[doc_id] = std::string(normalized_text);
  }
  if (store_texts_.load(std::memory_order_relaxed) && !original_text.empty()) {
    original_texts_[doc_id] = std::string(original_text);
  }

  CommitListingAdditionLocked(listing_addition);
  if (!listing_addition.ordered_key.has_value()) {
    WarnOnPrimaryKeyOrderExceptionsLocked();
  }

  mygram::utils::StructuredLog()
      .Event("document_added")
      .Field("doc_id", static_cast<uint64_t>(doc_id))
      .Field("primary_key", primary_key)
      .Field("filters", static_cast<uint64_t>(filters.size()))
      .Debug();

  return doc_id;
}

Expected<std::vector<DocId>, Error> DocumentStore::AddDocumentBatch(const std::vector<DocumentItem>& documents,
                                                                    std::unordered_set<DocId>* existing_doc_ids_out) {
  std::vector<DocId> doc_ids;
  doc_ids.reserve(documents.size());

  if (documents.empty()) {
    return doc_ids;
  }

  // Single lock for entire batch
  std::unique_lock lock(mutex_);

  // Validate every distinct new key before changing the store or the caller's
  // duplicate set. Payloads for keys already present (or repeated later in
  // this batch) retain insert-or-ignore semantics and are deliberately skipped.
  std::unordered_set<std::string_view> new_primary_keys;
  new_primary_keys.reserve(documents.size());
  uint64_t new_document_count = 0;
  for (const auto& doc : documents) {
    if (pk_to_doc_id_.find(doc.primary_key) != pk_to_doc_id_.end()) {
      continue;
    }
    if (auto valid = ValidateDocumentPrimaryKey(doc.primary_key); !valid) {
      return MakeUnexpected(std::move(valid).error());
    }
    const auto [unused, inserted] = new_primary_keys.insert(doc.primary_key);
    (void)unused;
    if (!inserted) {
      continue;
    }
    if (auto valid =
            ValidateIncomingDocumentFields(doc.primary_key, doc.filters, doc.normalized_text, doc.original_text);
        !valid) {
      return MakeUnexpected(std::move(valid).error());
    }
    ++new_document_count;
  }

  const uint64_t available_doc_ids = next_doc_id_ == 0 ? 0 : static_cast<uint64_t>(UINT32_MAX) - next_doc_id_ + 1;
  if (new_document_count > available_doc_ids) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDocIdExhausted,
                                    "DocID space exhausted (4 billion limit reached) during batch add", ""));
  }

  bool staged_exception = false;
  for (const auto& doc : documents) {
    // Check if primary key already exists
    auto iterator = pk_to_doc_id_.find(doc.primary_key);
    if (iterator != pk_to_doc_id_.end()) {
      mygram::utils::StructuredLog()
          .Event("storage_warning")
          .Field("type", "duplicate_primary_key_batch")
          .Field("primary_key", doc.primary_key)
          .Field("existing_doc_id", static_cast<uint64_t>(iterator->second))
          .Warn();
      if (existing_doc_ids_out != nullptr && new_primary_keys.find(doc.primary_key) == new_primary_keys.end()) {
        existing_doc_ids_out->insert(iterator->second);
      }
      doc_ids.push_back(iterator->second);
      continue;
    }

    // Check for DocID overflow (uint32_t wraparound to 0)
    if (next_doc_id_ == 0) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDocIdExhausted,
                                      "DocID space exhausted (4 billion limit reached) during batch add", ""));
    }

    // Assign current DocID
    DocId doc_id = next_doc_id_;

    ListingAddition listing_addition;
    if (auto prepared = PrepareListingAdditionLocked(doc_id, doc.primary_key, listing_addition); !prepared) {
      return MakeUnexpected(std::move(prepared).error());
    }

    // Increment for next allocation, handling wraparound explicitly
    if (next_doc_id_ == UINT32_MAX) {
      // Last valid ID used, set to 0 to trigger error on next call
      next_doc_id_ = 0;
    } else {
      next_doc_id_++;
    }

    // Store mappings
    doc_id_to_pk_[doc_id] = doc.primary_key;
    pk_to_doc_id_[doc.primary_key] = doc_id;

    // Store filters (index first so failure doesn't leave stale doc_filters_ entry)
    if (!doc.filters.empty()) {
      try {
        auto indexed = filter_index_->AddDocument(doc_id, doc.filters);
        if (!indexed) {
          // Rollback: remove document from maps to maintain consistency
          auto pk_copy = doc_id_to_pk_[doc_id];
          doc_id_to_pk_.erase(doc_id);
          pk_to_doc_id_.erase(pk_copy);
          mygram::utils::StructuredLog()
              .Event("storage_error")
              .Field("type", "filter_index_failed_batch")
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Field("error", indexed.error().message())
              .Error();
          return MakeUnexpected(std::move(indexed).error());
        }
        doc_filters_[doc_id] = InternFilterMapLocked(doc.filters);
      } catch (const std::exception& e) {
        // Rollback: remove document from maps to maintain consistency
        auto pk_copy = doc_id_to_pk_[doc_id];
        doc_id_to_pk_.erase(doc_id);
        pk_to_doc_id_.erase(pk_copy);
        mygram::utils::StructuredLog()
            .Event("storage_error")
            .Field("type", "filter_index_failed_batch")
            .Field("doc_id", static_cast<uint64_t>(doc_id))
            .Field("error", e.what())
            .Error();
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageWriteError, "Failed to add document filters in batch", e.what()));
      }
    }

    // Store normalized text for n-gram post-filter verification
    if (store_texts_.load(std::memory_order_relaxed) && !doc.normalized_text.empty()) {
      doc_texts_[doc_id] = doc.normalized_text;
    }
    if (store_texts_.load(std::memory_order_relaxed) && !doc.original_text.empty()) {
      original_texts_[doc_id] = doc.original_text;
    }

    CommitListingAdditionLocked(listing_addition);
    staged_exception = staged_exception || !listing_addition.ordered_key.has_value();
    doc_ids.push_back(doc_id);
  }
  if (staged_exception) {
    WarnOnPrimaryKeyOrderExceptionsLocked();
  }

  mygram::utils::StructuredLog()
      .Event("documents_batch_added")
      .Field("count", static_cast<uint64_t>(documents.size()))
      .Debug();

  return doc_ids;
}

Expected<bool, Error> DocumentStore::UpdateDocument(DocId doc_id, const FilterMap& filters) {
  return UpdateDocumentImpl(doc_id, filters, false, {}, {});
}

Expected<bool, Error> DocumentStore::UpdateDocument(DocId doc_id, const FilterMap& filters,
                                                    std::string_view normalized_text, std::string_view original_text) {
  return UpdateDocumentImpl(doc_id, filters, true, normalized_text, original_text);
}

Expected<bool, Error> DocumentStore::UpdateDocumentImpl(DocId doc_id, const FilterMap& filters, bool replace_texts,
                                                        std::string_view normalized_text,
                                                        std::string_view original_text) {
  std::unique_lock lock(mutex_);

  // Check if document exists
  auto iterator = doc_id_to_pk_.find(doc_id);
  if (iterator == doc_id_to_pk_.end()) {
    mygram::utils::StructuredLog()
        .Event("storage_warning")
        .Field("type", "document_not_found")
        .Field("doc_id", static_cast<uint64_t>(doc_id))
        .Warn();
    return false;
  }

  if (auto valid = ValidateDocumentFilterFields(filters); !valid) {
    return MakeUnexpected(std::move(valid).error());
  }
  if (replace_texts) {
    if (auto valid = ValidateDocumentTextFields(normalized_text, original_text); !valid) {
      return MakeUnexpected(std::move(valid).error());
    }
  }

  // filter_index_ works in terms of FilterMap, so the previous values are
  // rebuilt from their interned form first. That copy is bounded by the number
  // of configured filter columns, not by the document count.
  auto old_filter_it = doc_filters_.find(doc_id);
  const FilterMap old_filters =
      old_filter_it != doc_filters_.end() ? MaterializeFiltersLocked(old_filter_it->second) : FilterMap{};

  const size_t old_interned_column_count = filter_column_names_.size();
  mygram::utils::ScopeGuard rollback_new_columns([&] {
    while (filter_column_names_.size() > old_interned_column_count) {
      filter_column_ids_.erase(filter_column_names_.back());
      filter_column_names_.pop_back();
    }
  });
  DocumentFilterValues new_filter_values = InternFilterMapLocked(filters);

  // Reserve the flat-hash table before the index is changed. With this room
  // reserved, moving the prepared vector into the entry does not allocate.
  const auto current_filter_it = doc_filters_.find(doc_id);
  const bool had_stored_filters = current_filter_it != doc_filters_.end();
  DocumentFilterValues previous_filter_values;
  if (!had_stored_filters) {
    doc_filters_.reserve(doc_filters_.size() + 1);
  }
  if (had_stored_filters) {
    previous_filter_values = std::move(current_filter_it->second);
    current_filter_it->second = std::move(new_filter_values);
  } else {
    doc_filters_.emplace(doc_id, std::move(new_filter_values));
  }
  mygram::utils::ScopeGuard rollback_stored_filters([&] {
    if (had_stored_filters) {
      const auto current = doc_filters_.find(doc_id);
      if (current != doc_filters_.end()) {
        current->second = std::move(previous_filter_values);
      }
    } else {
      doc_filters_.erase(doc_id);
    }
  });

  const bool store_texts = replace_texts && store_texts_.load(std::memory_order_relaxed);
  std::optional<StagedTextUpdate<decltype(doc_texts_)>> normalized_update;
  std::optional<StagedTextUpdate<decltype(original_texts_)>> original_update;
  if (store_texts) {
    normalized_update.emplace(doc_texts_, doc_id, normalized_text);
    original_update.emplace(original_texts_, doc_id, original_text);
  }

  auto indexed = filter_index_->UpdateDocument(doc_id, old_filters, filters);
  if (!indexed) {
    // The index restores its old values itself; scope guards restore matching
    // stored filters/text and discard newly interned column names.
    mygram::utils::StructuredLog()
        .Event("storage_error")
        .Field("type", "filter_index_update_failed")
        .Field("doc_id", static_cast<uint64_t>(doc_id))
        .Field("error", indexed.error().message())
        .Error();
    return MakeUnexpected(std::move(indexed).error());
  }
  rollback_stored_filters.Release();
  rollback_new_columns.Release();
  if (normalized_update.has_value()) {
    normalized_update->Commit();
    original_update->Commit();
  }

  mygram::utils::StructuredLog()
      .Event("document_updated")
      .Field("doc_id", static_cast<uint64_t>(doc_id))
      .Field("filters", static_cast<uint64_t>(filters.size()))
      .Debug();

  return true;
}

bool DocumentStore::RemoveDocument(DocId doc_id) {
  std::unique_lock lock(mutex_);

  // Check if document exists
  auto pk_it = doc_id_to_pk_.find(doc_id);
  if (pk_it == doc_id_to_pk_.end()) {
    return false;
  }

  // Copy the primary key before erasing (avoid use-after-free)
  std::string primary_key = pk_it->second;

  // Removal never fails on allocation; a live document is always in live_docs_.
  mygram::utils::RoaringStagedEdit live_removal;
  mygram::utils::RoaringStagedEdit exception_removal;
  [[maybe_unused]] const bool live_staged = live_removal.PrepareRemove(live_docs_.get(), doc_id).has_value();
  assert(live_staged);
  if (roaring_bitmap_contains(pk_order_exceptions_.get(), doc_id)) {
    [[maybe_unused]] const bool exception_staged =
        exception_removal.PrepareRemove(pk_order_exceptions_.get(), doc_id).has_value();
    assert(exception_staged);
  }

  // Remove from filter index before erasing filter data
  auto filter_it = doc_filters_.find(doc_id);
  if (filter_it != doc_filters_.end()) {
    filter_index_->RemoveDocument(doc_id, MaterializeFiltersLocked(filter_it->second));
  }

  // Remove mappings
  pk_to_doc_id_.erase(primary_key);
  doc_id_to_pk_.erase(doc_id);

  // Remove filters
  doc_filters_.erase(doc_id);

  // Remove normalized text
  doc_texts_.erase(doc_id);
  original_texts_.erase(doc_id);
  live_removal.Commit();
  exception_removal.Commit();

  mygram::utils::StructuredLog()
      .Event("document_removed")
      .Field("doc_id", static_cast<uint64_t>(doc_id))
      .Field("primary_key", primary_key)
      .Debug();

  return true;
}

void DocumentStore::SetNormalizedText(DocId doc_id, std::string_view text) {
  auto result = SetNormalizedTextChecked(doc_id, text);
  if (!result) {
    throw std::length_error(result.error().message());
  }
}

Expected<void, Error> DocumentStore::SetNormalizedTextChecked(DocId doc_id, std::string_view text) {
  if (auto valid = ValidateDocumentTextFields(text, {}); !valid) {
    return MakeUnexpected(std::move(valid).error());
  }
  std::string owned_text(text);
  std::unique_lock lock(mutex_);
  if (owned_text.empty()) {
    doc_texts_.erase(doc_id);
  } else {
    doc_texts_[doc_id] = std::move(owned_text);
  }
  return {};
}

void DocumentStore::SetOriginalText(DocId doc_id, std::string_view text) {
  auto result = SetOriginalTextChecked(doc_id, text);
  if (!result) {
    throw std::length_error(result.error().message());
  }
}

Expected<void, Error> DocumentStore::SetOriginalTextChecked(DocId doc_id, std::string_view text) {
  if (auto valid = ValidateDocumentTextFields({}, text); !valid) {
    return MakeUnexpected(std::move(valid).error());
  }
  std::string owned_text(text);
  std::unique_lock lock(mutex_);
  if (owned_text.empty()) {
    original_texts_.erase(doc_id);
  } else {
    original_texts_[doc_id] = std::move(owned_text);
  }
  return {};
}

void DocumentStore::Clear() {
  std::unique_lock lock(mutex_);

  // Swap with empty maps to release memory (clear() doesn't shrink capacity)
  decltype(doc_id_to_pk_)().swap(doc_id_to_pk_);
  decltype(pk_to_doc_id_)().swap(pk_to_doc_id_);
  decltype(doc_filters_)().swap(doc_filters_);
  decltype(filter_column_names_)().swap(filter_column_names_);
  decltype(filter_column_ids_)().swap(filter_column_ids_);
  decltype(doc_texts_)().swap(doc_texts_);
  decltype(original_texts_)().swap(original_texts_);
  filter_index_ = std::make_shared<FilterIndex>();

  // Clearing a Roaring bitmap only frees, so Clear() stays allocation-free.
  roaring_bitmap_clear(live_docs_.get());
  roaring_bitmap_clear(pk_order_exceptions_.get());
  max_ordered_pk_.reset();
  pk_order_exception_warning_logged_ = false;

  next_doc_id_ = 1;
  mygram::utils::StructuredLog().Event("document_store_cleared").Info();
}

void DocumentStore::ReplaceWithLoaded(DocumentStore& loaded) {
  if (this == &loaded) {
    return;
  }

  std::unique_lock<std::shared_mutex> target_lock(mutex_, std::defer_lock);
  std::unique_lock<std::shared_mutex> loaded_lock(loaded.mutex_, std::defer_lock);
  std::lock(target_lock, loaded_lock);

  doc_id_to_pk_.swap(loaded.doc_id_to_pk_);
  pk_to_doc_id_.swap(loaded.pk_to_doc_id_);
  // The interned ids in doc_filters_ only mean anything alongside the table
  // that assigned them, so both move together.
  doc_filters_.swap(loaded.doc_filters_);
  filter_column_names_.swap(loaded.filter_column_names_);
  filter_column_ids_.swap(loaded.filter_column_ids_);
  doc_texts_.swap(loaded.doc_texts_);
  original_texts_.swap(loaded.original_texts_);
  filter_index_.swap(loaded.filter_index_);
  std::swap(next_doc_id_, loaded.next_doc_id_);
  live_docs_.swap(loaded.live_docs_);
  pk_order_exceptions_.swap(loaded.pk_order_exceptions_);
  max_ordered_pk_.swap(loaded.max_ordered_pk_);
  std::swap(pk_order_exception_warning_logged_, loaded.pk_order_exception_warning_logged_);
}

bool DocumentStore::IsPrimaryKeyDocIdOrderValid() const {
  std::shared_lock lock(mutex_);
  return roaring_bitmap_is_empty(pk_order_exceptions_.get());
}

Expected<void, Error> DocumentStore::PrepareListingAdditionLocked(DocId doc_id, std::string_view primary_key,
                                                                  ListingAddition& addition) {
  const auto numeric_primary_key = ParseUnsignedPrimaryKey(primary_key);
  const bool in_order =
      numeric_primary_key.has_value() && (!max_ordered_pk_.has_value() || *numeric_primary_key > *max_ordered_pk_);
  if (auto staged = addition.live.PrepareAdd(live_docs_.get(), doc_id); !staged) {
    return staged;
  }
  if (in_order) {
    addition.ordered_key = numeric_primary_key;
    return {};
  }
  return addition.exception.PrepareAdd(pk_order_exceptions_.get(), doc_id);
}

void DocumentStore::CommitListingAdditionLocked(ListingAddition& addition) noexcept {
  addition.live.Commit();
  addition.exception.Commit();
  if (addition.ordered_key.has_value()) {
    max_ordered_pk_ = addition.ordered_key;
  }
}

void DocumentStore::WarnOnPrimaryKeyOrderExceptionsLocked() {
  if (pk_order_exception_warning_logged_) {
    return;
  }
  const uint64_t exception_count = roaring_bitmap_get_cardinality(pk_order_exceptions_.get());
  if (exception_count <= kPrimaryKeyOrderExceptionWarningThreshold) {
    return;
  }
  pk_order_exception_warning_logged_ = true;
  mygram::utils::StructuredLog()
      .Event("primary_key_order_exceptions_high")
      .Field("exceptions", exception_count)
      .Field("threshold", static_cast<uint64_t>(kPrimaryKeyOrderExceptionWarningThreshold))
      .Field("hint", "primary-key ordered paging slows with this count; SYNC reassigns DocIDs in primary-key order")
      .Warn();
}

Expected<void, Error> DocumentStore::RecomputeListingSetsLocked() {
  std::vector<std::pair<DocId, const std::string*>> documents;
  documents.reserve(doc_id_to_pk_.size());
  for (const auto& [doc_id, primary_key] : doc_id_to_pk_) {
    documents.emplace_back(doc_id, &primary_key);
  }
  std::sort(documents.begin(), documents.end(), [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

  for (const auto& [doc_id, primary_key] : documents) {
    ListingAddition addition;
    if (auto prepared = PrepareListingAdditionLocked(doc_id, *primary_key, addition); !prepared) {
      return prepared;
    }
    CommitListingAdditionLocked(addition);
  }
  WarnOnPrimaryKeyOrderExceptionsLocked();
  return {};
}

void DocumentStore::Compact() {
  std::unique_lock lock(mutex_);

  // For absl::flat_hash_map, rehash() does not shrink capacity.
  // Use copy-and-swap to force reallocation at the current size.
  {
    decltype(doc_id_to_pk_) tmp(doc_id_to_pk_.begin(), doc_id_to_pk_.end());
    doc_id_to_pk_.swap(tmp);
  }
  {
    decltype(pk_to_doc_id_) tmp(pk_to_doc_id_.begin(), pk_to_doc_id_.end());
    pk_to_doc_id_.swap(tmp);
  }
  {
    decltype(doc_filters_) tmp(doc_filters_.begin(), doc_filters_.end());
    doc_filters_.swap(tmp);
  }
  {
    decltype(doc_texts_) tmp(doc_texts_.begin(), doc_texts_.end());
    doc_texts_.swap(tmp);
  }
  {
    decltype(original_texts_) tmp(original_texts_.begin(), original_texts_.end());
    original_texts_.swap(tmp);
  }

  // Also release any spare capacity in the per-document value vectors
  for (auto& [doc_id, filters] : doc_filters_) {
    decltype(filters.entries)(filters.entries).swap(filters.entries);
  }

  mygram::utils::StructuredLog()
      .Event("document_store_compacted")
      .Field("doc_count", static_cast<uint64_t>(doc_id_to_pk_.size()))
      .Debug();
}

// NOTE: O(N) scan of all maps under shared lock. See header comment for
// guidance on call frequency.
size_t DocumentStore::MemoryUsage() const {
  std::shared_lock lock(mutex_);
  size_t total = 0;

  // Strings add capacity() even when stored inline, and filter values add their size per entry: the
  // figure feeds the restore budget and must not fall below resident memory (restore_materialization_test).

  // Include slot overhead for flat hash maps (each slot has 1 byte control metadata)
  // plus the slot data itself (key + value + padding)
  constexpr size_t kControlByteSize = 1;
  total += doc_id_to_pk_.capacity() * (sizeof(std::pair<DocId, std::string>) + kControlByteSize);
  total += pk_to_doc_id_.capacity() * (sizeof(std::pair<std::string, DocId>) + kControlByteSize);
  total += doc_filters_.capacity() * (sizeof(std::pair<DocId, DocumentFilterValues>) + kControlByteSize);

  // doc_id_to_pk_ - string capacity on top of the slot counted above
  for (const auto& [doc_id, primary_key_str] : doc_id_to_pk_) {
    total += primary_key_str.capacity();
  }

  // pk_to_doc_id_ - string capacity on top of the slot counted above
  for (const auto& [primary_key_str, doc_id] : pk_to_doc_id_) {
    total += primary_key_str.capacity();
  }

  // Interned column names are stored once per store rather than per document.
  for (const auto& name : filter_column_names_) {
    total += sizeof(std::string) + name.capacity();
  }
  total += filter_column_ids_.capacity() * (sizeof(std::pair<std::string, FilterColumnId>) + kControlByteSize);
  for (const auto& [name, column_id] : filter_column_ids_) {
    total += name.capacity();
  }

  // doc_filters_ (approximate)
  for (const auto& [doc_id, filters] : doc_filters_) {
    total += sizeof(DocId);
    total += filters.entries.capacity() * sizeof(std::pair<FilterColumnId, FilterValue>);
    for (const auto& [column_id, value] : filters.entries) {
      total += std::visit(
          [](const auto& filter_value) -> size_t {
            using T = std::decay_t<decltype(filter_value)>;
            if constexpr (std::is_same_v<T, std::string>) {
              return sizeof(std::string) + filter_value.capacity();
            } else {
              return sizeof(T);
            }
          },
          value);
    }
  }

  // doc_texts_ (normalized text for n-gram verification)
  total += doc_texts_.capacity() * (sizeof(std::pair<DocId, std::string>) + kControlByteSize);
  for (const auto& [doc_id, text] : doc_texts_) {
    total += text.capacity();
  }
  total += original_texts_.capacity() * (sizeof(std::pair<DocId, std::string>) + kControlByteSize);
  for (const auto& [doc_id, text] : original_texts_) {
    total += text.capacity();
  }

  total += 2 * sizeof(roaring_bitmap_t) + roaring_bitmap_portable_size_in_bytes(live_docs_.get()) +
           roaring_bitmap_portable_size_in_bytes(pk_order_exceptions_.get());

  // Filter index memory
  total += filter_index_->MemoryUsage();

  return total;
}

}  // namespace mygramdb::storage
