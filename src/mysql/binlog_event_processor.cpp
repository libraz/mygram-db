/**
 * @file binlog_event_processor.cpp
 * @brief Binlog event processor implementation
 */

#include "mysql/binlog_event_processor.h"

#ifdef USE_MYSQL

#include <spdlog/spdlog.h>

#include <algorithm>
#include <optional>
#include <string>
#include <string_view>

#include "cache/cache_manager.h"
#include "mysql/binlog_filter_evaluator.h"
#include "server/server_stats.h"
#include "storage/document_field_validation.h"
#include "storage/filter_index.h"
#include "utils/fd_guard.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::mysql {

// Apply/search consistency contract:
// BinlogEventProcessor mutates DocumentStore and Index as a two-step per-table
// apply. The caller holds the table's generation_mutex unique for the whole
// event, and every search holds it shared for the whole request, so a search
// never observes the midpoint between the DocumentStore and Index updates.
// A step that throws or is refused leaves the row as it was before the event or
// wholly applied, so that replaying the transaction ends where applying it once
// does. A throw also clears the table's cached results. An undo or a clear that
// itself fails ends the process: both run in destructors. So does an allocation
// that fails while a hash table of the index or the store grows, because the
// table is unusable afterwards.

namespace {

bool HasMaterializedAfterText(const BinlogEvent& event) {
  // Non-empty text remains an implicit-present compatibility path for older
  // tests/callers. Parsed FULL row images always set text_state explicitly,
  // which is what distinguishes a real empty value from an absent column.
  return event.text_state != TextValueState::kAbsent || !event.text.empty();
}

/// The text a document's postings were built from: the stored text, empty when
/// the store keeps none and the index holds no postings for it, otherwise unknown.
std::optional<std::string> IndexedText(const index::Index& index, const storage::DocumentStore& doc_store,
                                       storage::DocId doc_id) {
  std::optional<std::string> text = doc_store.GetNormalizedText(doc_id);
  if (!text.has_value() && !index.MayHavePostings(doc_id)) {
    text.emplace();
  }
  return text;
}

/// Drop a document's postings. A store restored from a dump written without
/// text knows no text for it, so every posting list is searched instead.
void RemoveFromIndex(index::Index& index, storage::DocId doc_id, const std::optional<std::string>& stored_text) {
  if (stored_text.has_value()) {
    index.RemoveDocument(doc_id, *stored_text);
  } else {
    index.PurgeDocument(doc_id);
  }
}

/// Move the corpus statistics from a document's old text to its new one; an empty text is not counted.
void MoveCorpusStats(server::BM25Stats* bm25_stats, std::string_view old_text, std::string_view new_text) noexcept {
  if (bm25_stats == nullptr) {
    return;
  }
  if (!old_text.empty()) {
    bm25_stats->RemoveDocument(mygram::utils::CountCodePoints(old_text));
  }
  if (!new_text.empty()) {
    bm25_stats->AddDocument(mygram::utils::CountCodePoints(new_text));
  }
}

/// Invalidate the cache entries the old text could have produced; without the
/// old text they cannot be told apart, so the table's cache is cleared.
void InvalidateCache(cache::CacheManager* cache_manager, const std::string& table_name,
                     const std::optional<std::string>& old_text, const std::string& new_text,
                     bool filter_columns_changed = false) {
  if (cache_manager == nullptr) {
    return;
  }
  if (old_text.has_value()) {
    cache_manager->Invalidate(table_name, *old_text, new_text, filter_columns_changed);
  } else {
    cache_manager->ClearTable(table_name);
  }
}

/// Filter values are equal when the filter index files them under the same key, so 0.0 and -0.0 differ.
bool FiltersEqual(const storage::FilterMap& lhs, const storage::FilterMap& rhs) {
  if (lhs.size() != rhs.size()) {
    return false;
  }
  return std::all_of(lhs.begin(), lhs.end(), [&rhs](const auto& entry) {
    const auto other = rhs.find(entry.first);
    return other != rhs.end() && storage::FilterIndex::SerializeFilterValue(entry.second) ==
                                     storage::FilterIndex::SerializeFilterValue(other->second);
  });
}

/// Copy a row's filters so that running out of memory throws; see storage::CopyFilterValue.
storage::FilterMap CopyFilters(const storage::FilterMap& filters) {
  storage::FilterMap copy;
  copy.reserve(filters.size());
  for (const auto& [name, value] : filters) {
    copy.emplace(name, storage::CopyFilterValue(value));
  }
  return copy;
}

/// Log an afterimage the store's field limits refuse and hand its error to the caller.
void RejectDocumentFields(const mygram::utils::Error& error, const char* event_type, mygram::utils::Error* error_out) {
  if (error_out != nullptr) {
    *error_out = error;
  }
  mygram::utils::StructuredLog()
      .Event("mysql_binlog_error")
      .Field("type", "incoming_document_field_invalid")
      .Field("event_type", event_type)
      .Field("error", error.message())
      .Error();
}

/// Drop every row of a table from the index, the store, the statistics and the cache.
void ClearTableData(const std::string& table_name, index::Index& index, storage::DocumentStore& doc_store,
                    server::BM25Stats* bm25_stats, cache::CacheManager* cache_manager) {
  const auto clear_postings = [&] {
    if (bm25_stats != nullptr) {
      bm25_stats->Reset();
    }
    index.Clear();
  };
  // The store decides: postings stay when it kept its rows and go when it dropped them.
  mygram::utils::ScopeGuard settle([&] {
    if (doc_store.Size() == 0) {
      clear_postings();
    }
  });
  doc_store.Clear();
  settle.Release();
  clear_postings();
  if (cache_manager != nullptr) {
    cache_manager->ClearTable(table_name);
  }
}

/// Validate and add a document the store does not hold to the store, the index and the statistics; nullopt with
/// @p error_out set on failure.
std::optional<storage::DocId> AddToIndex(const BinlogEvent& event, const std::string& normalized, index::Index& index,
                                         storage::DocumentStore& doc_store, server::BM25Stats* bm25_stats,
                                         const char* validation_event_type, const char* store_event_type,
                                         mygram::utils::Error* error_out) {
  auto valid = storage::ValidateIncomingDocumentFields(event.primary_key, event.filters, normalized, event.text);
  if (!valid) {
    RejectDocumentFields(valid.error(), validation_event_type, error_out);
    return std::nullopt;
  }

  mygram::utils::ScopeGuard undo([&] {
    if (const auto added = doc_store.GetDocId(event.primary_key); added.has_value()) {
      index.RemoveDocument(*added, normalized);
      doc_store.RemoveDocument(*added);
    }
  });
  auto doc_id_result = doc_store.AddDocument(event.primary_key, event.filters, normalized, event.text);
  if (!doc_id_result) {
    mygram::utils::StructuredLog()
        .Event("mysql_binlog_error")
        .Field("type", "add_document_failed")
        .Field("event_type", store_event_type)
        .Field("primary_key", event.primary_key)
        .Field("error", doc_id_result.error().message())
        .Error();
    if (error_out != nullptr) {
      *error_out = doc_id_result.error();
    }
    return std::nullopt;
  }
  storage::DocId doc_id = *doc_id_result;

  index.AddDocument(doc_id, normalized);

  undo.Release();
  MoveCorpusStats(bm25_stats, {}, normalized);
  return doc_id;
}

/// Remove a document from the index, the statistics and the store. Returns the text its postings were built from.
std::optional<std::string> RemoveIndexedDocument(const std::string& primary_key, storage::DocId doc_id,
                                                 index::Index& index, storage::DocumentStore& doc_store,
                                                 server::BM25Stats* bm25_stats, const char* event_type) {
  // The store is the exact materialized text currently represented by
  // postings; it is safer than inferring availability from empty strings.
  const std::optional<std::string> old_normalized = IndexedText(index, doc_store, doc_id);
  const std::string_view counted_text = old_normalized.has_value() ? std::string_view(*old_normalized) : "";
  // The store decides: a document it still holds gets its postings back, one it
  // dropped leaves the statistics.
  const mygram::utils::ScopeGuard settle([&] {
    if (!doc_store.GetDocId(primary_key).has_value()) {
      MoveCorpusStats(bm25_stats, counted_text, {});
    } else if (!counted_text.empty()) {
      index.AddDocument(doc_id, counted_text);
    }
  });
  RemoveFromIndex(index, doc_id, old_normalized);

  if (!doc_store.RemoveDocument(doc_id)) {
    mygram::utils::StructuredLog()
        .Event("mysql_binlog_warning")
        .Field("type", "document_store_remove_not_found")
        .Field("event_type", event_type)
        .Field("primary_key", primary_key)
        .Field("doc_id", static_cast<uint64_t>(doc_id))
        .Warn();
  }
  return old_normalized;
}

}  // namespace

static bool ProcessEventInternal(const BinlogEvent& event, index::Index& index, storage::DocumentStore& doc_store,
                                 const config::TableConfig& table_config, const config::MysqlConfig& mysql_config,
                                 server::ServerStats* stats, cache::CacheManager* cache_manager,
                                 server::BM25Stats* bm25_stats, mygram::utils::Error* error_out,
                                 const std::string* precomputed_normalized_text) {
  // A row whose configured key is NULL or absent cannot be addressed, so it
  // fails like the initial loader instead of landing under an empty key.
  const bool is_row_event = event.type == BinlogEventType::INSERT || event.type == BinlogEventType::UPDATE ||
                            event.type == BinlogEventType::DELETE;
  if (is_row_event && !event.IsValid()) {
    mygram::utils::StructuredLog()
        .Event("mysql_binlog_error")
        .Field("type", "row_without_primary_key")
        .Field("table", event.table_name)
        .Field("gtid", event.gtid)
        .Error();
    return false;
  }

  // Evaluate retention and look up both keys before handling a key change. A
  // retained afterimage is normalized and validated before deleting the old
  // key, so a storage-limit failure cannot leave a half-applied update.
  const bool matches_required = BinlogFilterEvaluator::EvaluateRequiredFilters(
      event.filters, event.unconverted, table_config, mysql_config.datetime_timezone);
  auto doc_id_opt = doc_store.GetDocId(event.primary_key);
  const bool exists = doc_id_opt.has_value();

  if (event.type == BinlogEventType::UPDATE && event.HasOldPrimaryKey() && event.old_primary_key != event.primary_key) {
    std::optional<std::string> normalized_afterimage;
    std::string afterimage_text = event.text;
    if (matches_required) {
      if (!HasMaterializedAfterText(event)) {
        const auto old_doc_id = doc_store.GetDocId(event.old_primary_key);
        if (old_doc_id.has_value()) {
          const auto old_normalized = doc_store.GetNormalizedText(*old_doc_id);
          const auto old_original = doc_store.GetOriginalText(*old_doc_id);
          if (old_original.has_value()) {
            afterimage_text = *old_original;
          } else if (event.old_text_state != TextValueState::kAbsent || !event.old_text.empty()) {
            afterimage_text = event.old_text;
          } else if (old_normalized.has_value()) {
            // A store configured not to retain source text can still preserve
            // its materialized text when the row image omits the afterimage.
            afterimage_text = *old_normalized;
          } else {
            afterimage_text.clear();
          }
          if (old_normalized.has_value()) {
            normalized_afterimage = *old_normalized;
          }
        } else if (event.old_text_state != TextValueState::kAbsent || !event.old_text.empty()) {
          afterimage_text = event.old_text;
        }
      }
      if (!normalized_afterimage.has_value()) {
        normalized_afterimage = index.NormalizeText(afterimage_text);
      }
      auto valid = storage::ValidateIncomingDocumentFields(event.primary_key, event.filters, *normalized_afterimage,
                                                           afterimage_text);
      if (!valid) {
        RejectDocumentFields(valid.error(), "update_primary_key_change", error_out);
        return false;
      }
    }

    BinlogEvent delete_event = BinlogEvent::CreateDelete(
        event.table_name, event.old_primary_key, event.old_text.empty() ? event.text : event.old_text, event.gtid);
    delete_event.text_state = event.old_text_state;
    delete_event.filters = CopyFilters(event.filters);
    delete_event.unconverted = event.unconverted;
    BinlogEvent insert_event =
        BinlogEvent::CreateInsert(event.table_name, event.primary_key, afterimage_text, event.gtid);
    insert_event.text_state = event.text_state;
    if (event.text_state == TextValueState::kAbsent && !afterimage_text.empty()) {
      insert_event.text_state = TextValueState::kPresent;
    }
    insert_event.filters = CopyFilters(event.filters);
    insert_event.unconverted = event.unconverted;

    return ProcessEventInternal(delete_event, index, doc_store, table_config, mysql_config, stats, cache_manager,
                                bm25_stats, error_out, nullptr) &&
           ProcessEventInternal(insert_event, index, doc_store, table_config, mysql_config, stats, cache_manager,
                                bm25_stats, error_out,
                                normalized_afterimage.has_value() ? &*normalized_afterimage : nullptr);
  }

  switch (event.type) {
    case BinlogEventType::INSERT: {
      if (exists) {
        // Document already exists (replay scenario) — skip to maintain idempotency
        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_insert")
              .Field("primary_key", event.primary_key)
              .Field("action", "skipped_duplicate")
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplInsertSkipped();
        }
        break;
      }
      if (matches_required) {
        // Condition satisfied -> add to index
        std::string normalized =
            precomputed_normalized_text != nullptr ? *precomputed_normalized_text : index.NormalizeText(event.text);
        const auto added = AddToIndex(event, normalized, index, doc_store, bm25_stats, "insert", "insert", error_out);
        if (!added.has_value()) {
          return false;
        }
        const storage::DocId doc_id = *added;

        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_insert")
              .Field("primary_key", event.primary_key)
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Field("text_length", static_cast<uint64_t>(event.text.size()))
              .Field("action", "added_to_index")
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplInsertApplied();
        }
        InvalidateCache(cache_manager, event.table_name, std::string{}, normalized);
      } else {
        // Condition not satisfied -> do not index
        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_insert")
              .Field("primary_key", event.primary_key)
              .Field("action", "skipped")
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplInsertSkipped();
        }
      }
      break;
    }

    case BinlogEventType::UPDATE: {
      if (exists && !matches_required) {
        // Transitioned out of required conditions -> DELETE from index
        storage::DocId doc_id = doc_id_opt.value();

        const std::optional<std::string> old_normalized =
            RemoveIndexedDocument(event.primary_key, doc_id, index, doc_store, bm25_stats, "update_remove");

        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_update_removed")
              .Field("primary_key", event.primary_key)
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplUpdateRemoved();
        }
        InvalidateCache(cache_manager, event.table_name, old_normalized, "");

      } else if (!exists && matches_required) {
        // Transitioned into required conditions -> INSERT into index
        std::string normalized =
            precomputed_normalized_text != nullptr ? *precomputed_normalized_text : index.NormalizeText(event.text);
        const auto added =
            AddToIndex(event, normalized, index, doc_store, bm25_stats, "update_add", "update", error_out);
        if (!added.has_value()) {
          return false;
        }
        const storage::DocId doc_id = *added;

        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_update_added")
              .Field("primary_key", event.primary_key)
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Field("text_length", static_cast<uint64_t>(event.text.size()))
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplUpdateAdded();
        }
        InvalidateCache(cache_manager, event.table_name, std::string{}, normalized);

      } else if (exists && matches_required) {
        // Still matches conditions -> UPDATE
        storage::DocId doc_id = doc_id_opt.value();
        const std::optional<std::string> stored_normalized = IndexedText(index, doc_store, doc_id);
        const std::string old_normalized = stored_normalized.value_or(std::string{});
        std::string new_normalized = old_normalized;
        const bool has_after_text = HasMaterializedAfterText(event);
        const auto stored_original = has_after_text ? std::optional<std::string>{} : doc_store.GetOriginalText(doc_id);

        // Validate the complete retained afterimage before changing filters or
        // any index/store data. An absent text value keeps the old materialized
        // text and uses the filter-only update overload below.
        mygram::utils::Expected<void, mygram::utils::Error> valid;
        if (has_after_text) {
          new_normalized =
              precomputed_normalized_text != nullptr ? *precomputed_normalized_text : index.NormalizeText(event.text);
          valid = storage::ValidateIncomingDocumentFields(event.primary_key, event.filters, new_normalized, event.text);
        } else {
          valid = storage::ValidateIncomingDocumentFields(
              event.primary_key, event.filters, old_normalized,
              stored_original.has_value() ? std::string_view(*stored_original) : std::string_view{});
        }
        if (!valid) {
          RejectDocumentFields(valid.error(), "update", error_out);
          return false;
        }

        // Save old filters to detect filter changes for cache invalidation
        auto old_doc = doc_store.GetDocument(doc_id);
        storage::FilterMap old_filters;
        if (old_doc.has_value()) {
          old_filters = std::move(old_doc->filters);
        }

        // The postings move first: they can be moved back, the replaced filters and texts cannot.
        const bool text_changed =
            has_after_text && (!stored_normalized.has_value() || old_normalized != new_normalized);
        mygram::utils::ScopeGuard undo_postings([&] {
          if (!text_changed) {
            return;
          }
          // The store may have thrown after taking the new text; it keeps no entry for an empty one.
          if (doc_store.GetNormalizedText(doc_id).value_or(std::string{}) == new_normalized) {
            MoveCorpusStats(bm25_stats, old_normalized, new_normalized);
          } else if (stored_normalized.has_value()) {
            index.UpdateDocument(doc_id, new_normalized, old_normalized);
          } else {
            index.PurgeDocument(doc_id);
          }
        });
        if (text_changed) {
          if (stored_normalized.has_value()) {
            index.UpdateDocument(doc_id, old_normalized, new_normalized);
          } else {
            // Postings of a text the store never knew cannot be diffed, so they are dropped first.
            index.PurgeDocument(doc_id);
            index.AddDocument(doc_id, new_normalized);
          }
        }

        // Update document store filters (check return value for race condition)
        auto update_result = has_after_text
                                 ? doc_store.UpdateDocument(doc_id, event.filters, new_normalized, event.text)
                                 : doc_store.UpdateDocument(doc_id, event.filters);
        if (!update_result) {
          // The filters MySQL reports could not be indexed. Carrying on would
          // leave this row's filters permanently disagreeing with MySQL, so
          // replication stops here instead.
          mygram::utils::StructuredLog()
              .Event("mysql_binlog_error")
              .Field("type", "update_document_failed")
              .Field("event_type", "update")
              .Field("primary_key", event.primary_key)
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Field("error", update_result.error().message())
              .Error();
          if (error_out != nullptr) {
            *error_out = update_result.error();
          }
          return false;
        }
        if (!*update_result) {
          mygram::utils::StructuredLog()
              .Event("mysql_binlog_warning")
              .Field("type", "update_document_not_found")
              .Field("event_type", "update")
              .Field("primary_key", event.primary_key)
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Warn();
          // Document was concurrently removed - leave the index as it was
          break;
        }

        undo_postings.Release();
        if (text_changed) {
          MoveCorpusStats(bm25_stats, old_normalized, new_normalized);
        }

        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_update")
              .Field("primary_key", event.primary_key)
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Field("text_changed", text_changed)
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplUpdateModified();
        }
        InvalidateCache(cache_manager, event.table_name, stored_normalized, new_normalized,
                        !FiltersEqual(old_filters, event.filters));

      } else {
        // !exists && !matches_required -> do nothing
        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_update")
              .Field("primary_key", event.primary_key)
              .Field("action", "ignored")
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplUpdateSkipped();
        }
      }
      break;
    }

    case BinlogEventType::DELETE: {
      if (exists) {
        // Remove document from index
        storage::DocId doc_id = doc_id_opt.value();
        const std::optional<std::string> old_normalized =
            RemoveIndexedDocument(event.primary_key, doc_id, index, doc_store, bm25_stats, "delete");

        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_delete")
              .Field("primary_key", event.primary_key)
              .Field("doc_id", static_cast<uint64_t>(doc_id))
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplDeleteApplied();
        }
        InvalidateCache(cache_manager, event.table_name, old_normalized, "");
      } else {
        // Not in index, nothing to do
        if (mygram::utils::IsDebugLogEnabled()) {
          mygram::utils::StructuredLog()
              .Event("binlog_delete")
              .Field("primary_key", event.primary_key)
              .Field("action", "ignored")
              .Debug();
        }
        if (stats != nullptr) {
          stats->IncrementReplDeleteSkipped();
        }
      }
      break;
    }

    case BinlogEventType::DDL: {
      // Handle DDL operations using pre-classified DDL type
      const std::string& query = event.text;

      switch (event.ddl_type) {
        case DDLType::kTruncate: {
          // TRUNCATE TABLE - clear all data
          mygram::utils::StructuredLog()
              .Event("mysql_binlog_warning")
              .Field("type", "truncate_table_detected")
              .Field("table_name", event.table_name)
              .Field("query", query)
              .Warn();
          ClearTableData(event.table_name, index, doc_store, bm25_stats, cache_manager);
          mygram::utils::StructuredLog().Event("binlog_truncate_applied").Field("table", event.table_name).Info();
          break;
        }
        case DDLType::kCreate:
        case DDLType::kAlter: {
          // CREATE/ALTER TABLE has already passed configured-schema validation.
          mygram::utils::StructuredLog()
              .Event("mysql_binlog_warning")
              .Field("type", event.ddl_type == DDLType::kCreate ? "create_table_detected" : "alter_table_detected")
              .Field("table_name", event.table_name)
              .Field("query", query)
              .Warn();
          mygram::utils::StructuredLog()
              .Event("mysql_binlog_warning")
              .Field("type", "schema_change_warning")
              .Field("message", "Schema change may cause data inconsistency. Consider rebuilding from snapshot.")
              .Warn();
          if (cache_manager != nullptr) {
            cache_manager->ClearTable(event.table_name);
          }
          // Note: We cannot automatically detect what changed (column type, name, etc.)
          // Users should manually rebuild if text column type or PK changed
          break;
        }
        // The reader stops on these before they reach the processor.
        case DDLType::kDrop:
        case DDLType::kDropDatabase:
        case DDLType::kRename:
        case DDLType::kRowsReplaced:
        case DDLType::kColumnRemoved:
        case DDLType::kUnknown:
          // Log unhandled DDL for visibility
          mygram::utils::StructuredLog()
              .Event("mysql_binlog_warning")
              .Field("type", "unhandled_ddl")
              .Field("table_name", event.table_name)
              .Field("query", query)
              .Warn();
          break;
      }
      if (stats != nullptr) {
        stats->IncrementReplDdlExecuted();
      }
      break;
    }

    default:
      mygram::utils::StructuredLog()
          .Event("mysql_binlog_warning")
          .Field("type", "unknown_event_type")
          .Field("primary_key", event.primary_key)
          .Warn();
      return false;
  }

  return true;
}

bool BinlogEventProcessor::ProcessEvent(const BinlogEvent& event, index::Index& index,
                                        storage::DocumentStore& doc_store, const config::TableConfig& table_config,
                                        const config::MysqlConfig& mysql_config, server::ServerStats* stats,
                                        cache::CacheManager* cache_manager, server::BM25Stats* bm25_stats) {
  return ProcessEvent(event, index, doc_store, table_config, mysql_config, stats, cache_manager, bm25_stats, nullptr);
}

bool BinlogEventProcessor::ProcessEvent(const BinlogEvent& event, index::Index& index,
                                        storage::DocumentStore& doc_store, const config::TableConfig& table_config,
                                        const config::MysqlConfig& mysql_config, server::ServerStats* stats,
                                        cache::CacheManager* cache_manager, server::BM25Stats* bm25_stats,
                                        mygram::utils::Error* error_out) {
  if (error_out != nullptr) {
    *error_out = mygram::utils::Error{};
  }
  // A throw can follow the row and precede its invalidation, and the replay then finds nothing left to invalidate.
  mygram::utils::ScopeGuard clear_cache([&] {
    if (cache_manager != nullptr) {
      cache_manager->ClearTable(event.table_name);
    }
  });
  const bool processed = ProcessEventInternal(event, index, doc_store, table_config, mysql_config, stats, cache_manager,
                                              bm25_stats, error_out, nullptr);
  clear_cache.Release();
  return processed;
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
