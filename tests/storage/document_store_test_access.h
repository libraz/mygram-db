/**
 * @file document_store_test_access.h
 * @brief Test access to the parts of DocumentStore that its public interface protects
 */

#pragma once

#include <functional>
#include <mutex>
#include <string>
#include <utility>

#include "storage/document_store.h"

namespace mygramdb::storage {

/// Runs @p hook between two chunks of VisitNormalizedTextChunks.
struct DocumentStoreTextVisitTestAccess {
  static void SetBetweenChunksHook(DocumentStore& store, std::function<void()> hook) {
    store.between_text_chunks_hook_for_test_ = std::move(hook);
  }
};

/// Puts a document into the store that its admission checks would refuse.
struct DocumentStoreSerializationTestAccess {
  static void SetRawDocument(DocumentStore& store, std::string primary_key, const FilterMap& filters = {},
                             std::string normalized_text = {}, std::string original_text = {}) {
    std::unique_lock lock(store.mutex_);
    store.next_doc_id_ = 2;
    store.doc_id_to_pk_[1] = primary_key;
    store.pk_to_doc_id_[primary_key] = 1;
    if (!filters.empty()) {
      store.doc_filters_[1] = store.InternFilterMapLocked(filters);
    }
    if (!normalized_text.empty()) {
      store.doc_texts_[1] = std::move(normalized_text);
    }
    if (!original_text.empty()) {
      store.original_texts_[1] = std::move(original_text);
    }
  }
};

/// Sets the DocID counter, so that its end is reached without adding four billion documents.
class TestableDocumentStore : public DocumentStore {
 public:
  void SetNextDocIdForTest(DocId id) { SetNextDocId(id); }
  DocId GetNextDocIdForTest() const { return GetNextDocId(); }
};

}  // namespace mygramdb::storage
