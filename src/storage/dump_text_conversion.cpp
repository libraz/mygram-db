/**
 * @file dump_text_conversion.cpp
 * @brief Bring the staged tables of a dump written in an older text normalization form up to the current one
 *
 * Postings and stored normalized text change together: replication derives the
 * postings to remove from the stored text. Only width "narrow" differs between
 * the forms, so tables under any other setting are left alone.
 */

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "index/index.h"
#include "storage/document_store.h"
#include "storage/dump_format_internal.h"
#include "storage/dump_load_access.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_internal {

namespace {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

/// 400k documents of 200 characters load in 50 s, against 61 s with 5000 per batch,
/// for 92 MB of temporary memory instead of 23 MB. Cancellation is checked between
/// batches, which this keeps to about every 2 s of indexing.
constexpr size_t kDocumentsPerBatch = 25000;

enum class TableConversion {
  kNone,       // Every document already reads the same in the current form.
  kTextsOnly,  // No posting depends on the form, but stored texts may.
  kRebuild,    // Texts change, and the index is built again from them.
};

/// The current form of a document's text; nullopt when neither stored text determines it.
std::optional<std::string> CurrentText(const index::Index& index, const std::optional<std::string>& original,
                                       const std::optional<std::string>& normalized) {
  if (original.has_value()) {
    return index.NormalizeText(*original);
  }
  // NFKC takes the older form to the current one exactly; without it the older
  // form no longer tells which character was split.
  if (normalized.has_value() && index.GetNormalizeNfkc()) {
    return index.NormalizeText(*normalized);
  }
  return std::nullopt;
}

/// Call @p visit(doc_id, original, normalized) for every document until it returns false,
/// and @p end_batch() after each batch.
template <typename Visitor, typename EndBatch>
Expected<void, Error> VisitTexts(const DocumentStore& store, const std::function<bool()>& cancelled,
                                 const std::string& filepath, const Visitor& visit, const EndBatch& end_batch) {
  const std::vector<DocId> doc_ids = store.GetAllDocIds();
  for (size_t begin = 0; begin < doc_ids.size(); begin += kDocumentsPerBatch) {
    if (auto result = CheckNotCancelled(cancelled, filepath); !result) {
      return result;
    }
    const size_t end = std::min(doc_ids.size(), begin + kDocumentsPerBatch);
    const std::vector<DocId> batch(doc_ids.begin() + static_cast<std::ptrdiff_t>(begin),
                                   doc_ids.begin() + static_cast<std::ptrdiff_t>(end));
    const auto originals = store.GetOriginalTextBatch(batch);
    const auto normalized = store.GetNormalizedTextBatch(batch);
    for (size_t i = 0; i < batch.size(); ++i) {
      if (!visit(batch[i], originals[i], normalized[i])) {
        return {};
      }
    }
    if (auto result = end_batch(); !result) {
      return result;
    }
  }
  return {};
}

Expected<TableConversion, Error> PlanConversion(const PendingTableLoad& table, const std::function<bool()>& cancelled,
                                                const std::string& filepath) {
  const index::Index& index = *table.loaded_index;
  bool differs = false;
  bool undetermined = false;
  auto visited = VisitTexts(
      *table.loaded_doc_store, cancelled, filepath,
      [&](DocId doc_id, const std::optional<std::string>& original, const std::optional<std::string>& normalized) {
        if (!original.has_value() && !normalized.has_value()) {
          // An empty text is not stored, so a document without postings had one.
          undetermined = index.MayHavePostings(doc_id);
        } else if (!original.has_value() && !index.GetNormalizeNfkc()) {
          undetermined = true;
        } else if (!differs) {
          differs = CurrentText(index, original, normalized) != normalized.value_or(std::string());
        }
        return !undetermined;
      },
      []() -> Expected<void, Error> { return {}; });
  if (!visited) {
    return MakeUnexpected(visited.error());
  }
  if (!undetermined) {
    return differs ? TableConversion::kRebuild : TableConversion::kNone;
  }
  // The n-grams tell whether any posting depends on the form: under NFKC the
  // older form is the only source of characters the current one replaces.
  if (index.GetNormalizeNfkc() && !DumpLoadAccess::AnyTerm(index, [&index](const std::string& term) {
        return index.NormalizeText(term) != term;
      })) {
    return TableConversion::kTextsOnly;
  }
  return MakeUnexpected(MakeError(ErrorCode::kStorageVersionMismatch,
                                  "dump was written with an older text normalization and does not hold the text needed "
                                  "to convert it; rebuild from the source database",
                                  table.table_name));
}

/// @return Whether anything in the table changed.
Expected<bool, Error> ConvertTable(PendingTableLoad& table, TableConversion conversion,
                                   const std::function<bool()>& cancelled, const std::string& filepath) {
  if (conversion == TableConversion::kNone) {
    return false;
  }
  const bool rebuild = conversion == TableConversion::kRebuild;
  if (rebuild) {
    // Replaced before the new postings are built, so both never exist at once.
    table.loaded_index = MakeStagedIndex(*table.index);
  }
  index::Index& index = *table.loaded_index;
  DocumentStore& store = *table.loaded_doc_store;
  bool changed = rebuild;
  std::vector<index::Index::DocumentItem> batch;
  Expected<void, Error> stored;
  auto visited = VisitTexts(
      store, cancelled, filepath,
      [&](DocId doc_id, const std::optional<std::string>& original, const std::optional<std::string>& normalized) {
        auto text = CurrentText(index, original, normalized);
        if (!text.has_value()) {
          return true;
        }
        if (*text != normalized.value_or(std::string())) {
          changed = true;
          stored = store.SetNormalizedTextChecked(doc_id, *text);
        }
        if (rebuild && !text->empty()) {
          batch.push_back({doc_id, std::move(*text)});
        }
        return stored.has_value();
      },
      [&]() -> Expected<void, Error> {
        index.AddDocumentBatch(batch);
        batch.clear();
        return {};
      });
  if (!visited) {
    return MakeUnexpected(visited.error());
  }
  if (!stored) {
    return MakeUnexpected(stored.error());
  }
  if (rebuild) {
    index.Optimize(store.Size());
  }
  return changed;
}

}  // namespace

Expected<void, Error> ConvertTextNormalization(std::vector<PendingTableLoad>& tables, uint32_t dump_form,
                                               uint64_t memory_budget_bytes, const std::function<bool()>& cancelled,
                                               const std::string& filepath) {
  if (dump_form >= mygramdb::utils::kTextNormalizationForm) {
    return {};
  }
  const auto started = std::chrono::steady_clock::now();

  // Every table is judged before any is rebuilt, so a refusal costs no rebuild.
  std::vector<std::pair<PendingTableLoad*, TableConversion>> plans;
  for (auto& table : tables) {
    if (table.loaded_index->GetNormalizeWidth() != "narrow") {
      continue;
    }
    auto plan = PlanConversion(table, cancelled, filepath);
    if (!plan) {
      return MakeUnexpected(plan.error());
    }
    plans.emplace_back(&table, *plan);
  }

  uint64_t converted_tables = 0;
  uint64_t converted_documents = 0;
  for (auto& [table, conversion] : plans) {
    auto converted = ConvertTable(*table, conversion, cancelled, filepath);
    if (!converted) {
      return MakeUnexpected(converted.error());
    }
    if (*converted) {
      ++converted_tables;
      converted_documents += table->loaded_doc_store->Size();
    }
  }
  if (converted_tables == 0) {
    return {};
  }

  uint64_t staged_memory_bytes = 0;
  for (const auto& table : tables) {
    staged_memory_bytes += table.loaded_index->MemoryUsage() + table.loaded_doc_store->MemoryUsage();
  }
  if (staged_memory_bytes > memory_budget_bytes) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                    "Tables converted to the current text normalization exceed the configured restore "
                                    "memory budget (dump.restore_memory_budget_mb)"));
  }

  const auto elapsed = std::chrono::steady_clock::now() - started;
  mygram::utils::StructuredLog()
      .Event("dump_text_normalization_converted")
      .Field("filepath", filepath)
      .Field("dump_form", static_cast<uint64_t>(dump_form))
      .Field("current_form", static_cast<uint64_t>(mygramdb::utils::kTextNormalizationForm))
      .Field("tables", converted_tables)
      .Field("documents", converted_documents)
      .Field("duration_ms",
             static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()))
      .Message(
          "The dump holds an older text normalization; DUMP SAVE to this path makes later loads skip the conversion")
      .Info();
  return {};
}

}  // namespace mygramdb::storage::dump_internal
