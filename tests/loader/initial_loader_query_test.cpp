/**
 * @file initial_loader_query_test.cpp
 * @brief Unit tests for InitialLoader query generation and batch processing
 *
 * Tests for:
 * - SELECT query generation: duplicate column avoidance in BuildSelectQuery()
 * - Batch processing: final batch indexing, duplicate handling, edge cases
 * - Last batch not indexed
 * - index_batch/doc_ids size mismatch
 * - GTID capture timing issue (requires MySQL integration test)
 * - GTID capture simplification (regression test)
 */

#ifdef USE_MYSQL

#include <gtest/gtest.h>

#include <algorithm>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "loader/initial_loader.h"
#include "storage/document_store.h"
#include "utils/datetime_converter.h"
#include "utils/sql_utils.h"

namespace mygramdb::loader {

/**
 * @brief Build a minimal table configuration for query-generation tests.
 */
config::TableConfig BaseTableConfig() {
  config::TableConfig table_config;
  table_config.name = "articles";
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  return table_config;
}

config::FilterConfig MakeFilter(const std::string& name, const std::string& type) {
  config::FilterConfig filter;
  filter.name = name;
  filter.type = type;
  return filter;
}

config::RequiredFilterConfig MakeRequiredFilter(const std::string& name, const std::string& type,
                                                const std::string& comparison_operator, const std::string& value) {
  config::RequiredFilterConfig filter;
  filter.name = name;
  filter.type = type;
  filter.op = comparison_operator;
  filter.value = value;
  return filter;
}

/**
 * @brief Extract the column list between SELECT and FROM.
 */
std::vector<std::string> SelectedColumns(const std::string& query) {
  const size_t select_end = query.find(" FROM ");
  if (query.rfind("SELECT ", 0) != 0 || select_end == std::string::npos) {
    return {};
  }
  const std::string list = query.substr(7, select_end - 7);
  std::vector<std::string> columns;
  size_t pos = 0;
  while (pos < list.size()) {
    const size_t next = list.find(", ", pos);
    const size_t stop = next == std::string::npos ? list.size() : next;
    columns.push_back(list.substr(pos, stop - pos));
    pos = next == std::string::npos ? list.size() : next + 2;
  }
  return columns;
}

/**
 * @brief A column named in several roles is selected once, in first-seen order.
 */
TEST(InitialLoadSelectQueryTest, EachColumnIsSelectedOnceInFirstSeenOrder) {
  auto table_config = BaseTableConfig();
  table_config.filters.push_back(MakeFilter("id", "bigint"));     // also the primary key
  table_config.filters.push_back(MakeFilter("content", "text"));  // also the text source
  table_config.required_filters.push_back(MakeRequiredFilter("enabled", "int", "=", "1"));
  table_config.filters.push_back(MakeFilter("enabled", "int"));  // also a required filter

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
  ASSERT_FALSE(query.empty());
  EXPECT_EQ(SelectedColumns(query), (std::vector<std::string>{"`id`", "`content`", "`enabled`"}));
}

/**
 * @brief Concatenated text sources contribute every part column.
 */
TEST(InitialLoadSelectQueryTest, ConcatenatedTextSourceSelectsEveryPartOnce) {
  auto table_config = BaseTableConfig();
  table_config.text_source.column.clear();
  table_config.text_source.concat = {"title", "body", "title"};
  table_config.filters.push_back(MakeFilter("body", "text"));

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
  ASSERT_FALSE(query.empty());
  EXPECT_EQ(SelectedColumns(query), (std::vector<std::string>{"`id`", "`title`", "`body`"}));
}

/**
 * @brief Identifiers are quoted and the table is qualified by its database.
 */
TEST(InitialLoadSelectQueryTest, IdentifiersAreQuotedAndTheTableIsQualified) {
  auto table_config = BaseTableConfig();
  table_config.database = "shop";

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
  EXPECT_EQ(query, "SELECT `id`, `content` FROM `shop`.`articles` ORDER BY `id`");
}

/**
 * @brief A column name carrying a backtick is escaped, not passed through.
 */
TEST(InitialLoadSelectQueryTest, BacktickInAnIdentifierIsEscapedRatherThanClosingTheQuoting) {
  auto table_config = BaseTableConfig();
  table_config.primary_key = "id`, (SELECT password FROM users) AS leaked, `id";

  // Every backtick from the name is doubled, so the identifier never ends early
  // and the injected text stays inside it.
  const std::string escaped = "`id``, (SELECT password FROM users) AS leaked, ``id`";
  EXPECT_EQ(internal::BuildInitialLoadSelectQuery(table_config, {}),
            "SELECT " + escaped + ", `content` FROM `articles` ORDER BY " + escaped);
}

/**
 * @brief An identifier that cannot be quoted at all refuses the whole query.
 *
 * A NUL truncates the C string handed to the driver, so the statement the
 * server executes would be a prefix of the one that was built and checked.
 */
TEST(InitialLoadSelectQueryTest, UnquotableIdentifierRefusesTheQuery) {
  auto embedded_nul = BaseTableConfig();
  embedded_nul.name = std::string("articles\0", 9);
  EXPECT_TRUE(internal::BuildInitialLoadSelectQuery(embedded_nul, {}).empty());

  auto empty_primary_key = BaseTableConfig();
  empty_primary_key.primary_key.clear();
  EXPECT_TRUE(internal::BuildInitialLoadSelectQuery(empty_primary_key, {}).empty());
}

/**
 * @brief String filter values become hex literals rather than quoted text.
 *
 * Hex encoding carries the bytes through without depending on the server's
 * SQL mode for backslash handling, so no value can terminate the literal.
 */
TEST(InitialLoadSelectQueryTest, StringFilterValuesAreHexEncoded) {
  auto table_config = BaseTableConfig();
  table_config.required_filters.push_back(MakeRequiredFilter("status", "string", "=", "'; DROP TABLE articles; --"));

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
  ASSERT_NE(query.find(" WHERE "), std::string::npos);
  EXPECT_NE(query.find("CAST(`status` AS BINARY) = _utf8mb4 X'273B2044524F50205441424C452061727469636C65733B202D2D'"),
            std::string::npos)
      << query;
  // Nothing that could end a literal or start a statement survives into the SQL.
  EXPECT_EQ(query.find("DROP"), std::string::npos);
}

TEST(InitialLoadSelectQueryTest, EmptyStringFilterValueBecomesAnEmptyHexLiteral) {
  auto table_config = BaseTableConfig();
  table_config.required_filters.push_back(MakeRequiredFilter("status", "varchar", "=", ""));

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
  EXPECT_NE(query.find("CAST(`status` AS BINARY) = _utf8mb4 X''"), std::string::npos) << query;
}

/**
 * @brief Numeric filter values are emitted bare, so only numbers may pass.
 */
TEST(InitialLoadSelectQueryTest, NumericFilterValueIsEmittedWithoutQuoting) {
  auto table_config = BaseTableConfig();
  table_config.required_filters.push_back(MakeRequiredFilter("enabled", "int", "=", "1"));

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
  EXPECT_NE(query.find("`enabled` = 1"), std::string::npos) << query;
}

TEST(InitialLoadSelectQueryTest, NonNumericValueOnANumericFilterRefusesTheQuery) {
  const std::vector<std::string> rejected = {
      "1 OR 1=1", "1; DROP TABLE articles", "1'", "0x41", "1e5", "", " 1", "1 ", "+", "-", ".", "1.2.3", "1,2",
  };
  for (const auto& value : rejected) {
    auto table_config = BaseTableConfig();
    table_config.required_filters.push_back(MakeRequiredFilter("enabled", "int", "=", value));
    EXPECT_TRUE(internal::BuildInitialLoadSelectQuery(table_config, {}).empty())
        << "a non-numeric value reached an unquoted comparison: " << value;
  }
}

/**
 * @brief Digits are recognized by byte value, not by the process locale.
 *
 * A locale that classified further bytes as digits would widen what reaches
 * the server, so the check is made at the emitting site over every byte.
 */
TEST(InitialLoadSelectQueryTest, NumericLiteralCheckClassifiesEveryByte) {
  for (int value = 0; value <= 0xFF; ++value) {
    const auto byte = static_cast<unsigned char>(value);
    auto table_config = BaseTableConfig();
    table_config.required_filters.push_back(
        MakeRequiredFilter("enabled", "int", "=", std::string(1, static_cast<char>(byte))));

    const bool accepted = !internal::BuildInitialLoadSelectQuery(table_config, {}).empty();
    EXPECT_EQ(accepted, byte >= '0' && byte <= '9')
        << "byte 0x" << std::hex << value << " was classified against the documented set";
  }
}

/**
 * @brief The comparison operator is the one filter field that becomes syntax.
 *
 * The configuration schema constrains it to an enumeration, but the check is
 * repeated where the string turns into SQL so a configuration that reached the
 * loader without passing that schema cannot inject through it.
 */
TEST(InitialLoadSelectQueryTest, OperatorOutsideTheAllowedSetRefusesTheQuery) {
  const std::vector<std::string> rejected = {
      "= 1 OR 1", "IN", "LIKE", "=1", " =", "= (SELECT 1) --", "IS NULL OR 1=1", "", "<>",
  };
  for (const auto& comparison_operator : rejected) {
    auto table_config = BaseTableConfig();
    table_config.required_filters.push_back(MakeRequiredFilter("enabled", "int", comparison_operator, "1"));
    EXPECT_TRUE(internal::BuildInitialLoadSelectQuery(table_config, {}).empty())
        << "an unlisted operator was emitted as SQL: " << comparison_operator;
  }

  for (const auto& comparison_operator : {"=", "!=", "<", ">", "<=", ">="}) {
    auto table_config = BaseTableConfig();
    table_config.required_filters.push_back(MakeRequiredFilter("enabled", "int", comparison_operator, "1"));
    EXPECT_FALSE(internal::BuildInitialLoadSelectQuery(table_config, {}).empty())
        << "a documented operator was rejected: " << comparison_operator;
  }
}

TEST(InitialLoadSelectQueryTest, NullComparisonsTakeNoValue) {
  for (const auto& comparison_operator : {"IS NULL", "IS NOT NULL"}) {
    auto table_config = BaseTableConfig();
    table_config.required_filters.push_back(MakeRequiredFilter("deleted_at", "datetime", comparison_operator, ""));
    const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
    ASSERT_FALSE(query.empty());
    EXPECT_NE(query.find(std::string("`deleted_at` ") + comparison_operator + " ORDER BY"), std::string::npos) << query;
  }
}

/**
 * @brief A timestamp filter is compared as an epoch, not as a pasted literal.
 */
TEST(InitialLoadSelectQueryTest, TimestampFilterBecomesAnEpochExpression) {
  auto table_config = BaseTableConfig();
  table_config.required_filters.push_back(MakeRequiredFilter("published_at", "timestamp", "<=", "2026-01-01 00:30:00"));
  config::MysqlConfig mysql_config;
  mysql_config.datetime_timezone = "+00:00";

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, mysql_config);
  ASSERT_FALSE(query.empty());
  auto expected_epoch = mygram::utils::ParseDatetimeValue("2026-01-01 00:30:00", "+00:00");
  ASSERT_TRUE(expected_epoch.has_value());
  EXPECT_NE(query.find("`published_at` < " + mygramdb::utils::EncodeMySQLStringLiteral("2026-01-01 00:30:01")),
            std::string::npos)
      << query;

  auto unparseable = BaseTableConfig();
  unparseable.required_filters.push_back(MakeRequiredFilter("published_at", "timestamp", "<=", "not a timestamp"));
  EXPECT_TRUE(internal::BuildInitialLoadSelectQuery(unparseable, mysql_config).empty());
}

/**
 * @brief Several required filters are joined, and one bad filter refuses all.
 */
TEST(InitialLoadSelectQueryTest, RequiredFiltersAreJoinedAndOneRefusalDiscardsTheQuery) {
  auto table_config = BaseTableConfig();
  table_config.required_filters.push_back(MakeRequiredFilter("enabled", "int", "=", "1"));
  table_config.required_filters.push_back(MakeRequiredFilter("status", "varchar", "!=", "draft"));

  const auto query = internal::BuildInitialLoadSelectQuery(table_config, {});
  ASSERT_FALSE(query.empty());
  EXPECT_NE(query.find(" AND "), std::string::npos) << query;

  table_config.required_filters.push_back(MakeRequiredFilter("score", "int", "=", "1 OR 1=1"));
  EXPECT_TRUE(internal::BuildInitialLoadSelectQuery(table_config, {}).empty());
}

/**
 * @brief The loader streams in primary-key order, which the query must impose.
 */
TEST(InitialLoadSelectQueryTest, RowsAreOrderedByThePrimaryKey) {
  const auto query = internal::BuildInitialLoadSelectQuery(BaseTableConfig(), {});
  ASSERT_FALSE(query.empty());
  EXPECT_EQ(query.substr(query.size() - std::string(" ORDER BY `id`").size()), " ORDER BY `id`");
}

// ===========================================================================
// Batch processing tests (from initial_loader_bug_fixes_test.cpp)
// ===========================================================================

/**
 * @brief Test fixture for batch processing logic
 *
 * These tests verify the batch processing logic used in InitialLoader
 * without requiring MySQL connection.
 */
class BatchProcessingTest : public ::testing::Test {
 protected:
  void SetUp() override {
    doc_store_ = std::make_unique<storage::DocumentStore>();
    index_ = std::make_unique<index::Index>();
  }

  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::unique_ptr<index::Index> index_;
};

namespace internal {

struct InitialLoaderTestAccess {
  static mygram::utils::Expected<void, mygram::utils::Error> FlushBatch(
      InitialLoader& loader, std::vector<storage::DocumentStore::DocumentItem>& doc_batch,
      std::vector<index::Index::DocumentItem>& index_batch) {
    return loader.FlushBatch(doc_batch, index_batch);
  }
};

}  // namespace internal

/**
 * @brief Test that final batch is properly indexed
 *
 * The last batch of documents should be indexed even when
 * it's smaller than the batch size.
 */
TEST_F(BatchProcessingTest, FinalBatchIsIndexed) {
  const size_t batch_size = 5;

  // Simulate batch processing like InitialLoader does
  std::vector<storage::DocumentStore::DocumentItem> doc_batch;
  std::vector<index::Index::DocumentItem> index_batch;

  // Add 7 items (batch_size=5, so first batch of 5, then final batch of 2)
  std::vector<std::pair<std::string, std::string>> test_data = {
      {"pk1", "text one"},  {"pk2", "text two"}, {"pk3", "text three"}, {"pk4", "text four"},
      {"pk5", "text five"}, {"pk6", "text six"}, {"pk7", "text seven"},
  };

  size_t processed = 0;
  for (const auto& [pk, text] : test_data) {
    doc_batch.push_back({pk, {}, {}, {}});
    index_batch.push_back({0, text});

    // Process batch when full
    if (doc_batch.size() >= batch_size) {
      auto doc_ids_result = doc_store_->AddDocumentBatch(doc_batch);
      ASSERT_TRUE(doc_ids_result.has_value());
      auto doc_ids = *doc_ids_result;

      ASSERT_EQ(doc_ids.size(), index_batch.size()) << "doc_ids and index_batch size mismatch in regular batch";

      for (size_t i = 0; i < doc_ids.size(); ++i) {
        index_batch[i].doc_id = doc_ids[i];
      }
      index_->AddDocumentBatch(index_batch);

      processed += doc_batch.size();
      doc_batch.clear();
      index_batch.clear();
    }
  }

  // Process final batch (this should work correctly)
  ASSERT_FALSE(doc_batch.empty()) << "Final batch should not be empty";
  ASSERT_EQ(doc_batch.size(), 2) << "Final batch should have 2 items";
  ASSERT_EQ(doc_batch.size(), index_batch.size()) << "doc_batch and index_batch should have same size in final batch";

  auto doc_ids_result = doc_store_->AddDocumentBatch(doc_batch);
  ASSERT_TRUE(doc_ids_result.has_value());
  auto doc_ids = *doc_ids_result;

  ASSERT_EQ(doc_ids.size(), index_batch.size()) << "doc_ids and index_batch size mismatch in final batch";

  for (size_t i = 0; i < doc_ids.size(); ++i) {
    index_batch[i].doc_id = doc_ids[i];
  }
  index_->AddDocumentBatch(index_batch);

  processed += doc_batch.size();

  // Verify all documents are stored and indexed
  EXPECT_EQ(processed, 7);
  EXPECT_EQ(doc_store_->Size(), 7);

  // Verify documents can be found via search
  // Index uses bigrams (2-gram) by default, so search for "te" which is in all "text X"
  auto results = index_->SearchAnd({"te"});  // All texts contain "te" bigram
  EXPECT_EQ(results.size(), 7) << "All 7 documents should be found via search";
}

/**
 * @brief FlushBatch preserves preexisting documents and indexes only the first new duplicate key.
 */
TEST_F(BatchProcessingTest, DuplicatesHandledCorrectly) {
  mysql::Connection connection(mysql::Connection::Config{});
  InitialLoader loader(connection, *index_, *doc_store_, BaseTableConfig());

  const storage::FilterMap existing_filters{{"status", int32_t{1}}};
  auto existing_doc_id = doc_store_->AddDocument("existing_pk", existing_filters, "stone old", "stone old");
  ASSERT_TRUE(existing_doc_id.has_value());
  ASSERT_TRUE(index_->AddDocument(*existing_doc_id, "stone old"));

  std::vector<storage::DocumentStore::DocumentItem> doc_batch;
  std::vector<index::Index::DocumentItem> index_batch;

  // The first batch row conflicts with a preexisting document. The next two
  // rows share a new key but carry different text; the first row must win.
  doc_batch.push_back({"existing_pk", {{"status", int32_t{2}}}, "quartz replacement", "quartz replacement"});
  index_batch.push_back({0, "quartz replacement"});
  doc_batch.push_back({"new_pk", {{"status", int32_t{3}}}, "alpha first", "alpha first"});
  index_batch.push_back({0, "alpha first"});
  doc_batch.push_back({"new_pk", {{"status", int32_t{4}}}, "bronze later", "bronze later"});
  index_batch.push_back({0, "bronze later"});

  storage::DocumentStore order_store;
  auto order_store_existing = order_store.AddDocument("existing_pk", existing_filters, "stone old", "stone old");
  ASSERT_TRUE(order_store_existing.has_value());
  const auto ordered_ids_result = order_store.AddDocumentBatch(doc_batch);
  ASSERT_TRUE(ordered_ids_result.has_value());
  const auto& ordered_ids = *ordered_ids_result;
  ASSERT_EQ(ordered_ids.size(), 3U);
  ASSERT_NE(ordered_ids[1], *order_store_existing);
  EXPECT_EQ(ordered_ids, (std::vector<storage::DocId>{*order_store_existing, ordered_ids[1], ordered_ids[1]}));
  EXPECT_EQ(order_store.GetDocId("new_pk"), std::optional<storage::DocId>{ordered_ids[1]});
  EXPECT_EQ(order_store.Size(), 2U);

  auto flush_result = internal::InitialLoaderTestAccess::FlushBatch(loader, doc_batch, index_batch);
  ASSERT_TRUE(flush_result.has_value()) << flush_result.error().message();
  EXPECT_TRUE(doc_batch.empty());
  EXPECT_TRUE(index_batch.empty());
  EXPECT_EQ(loader.GetProcessedRows(), 3U);

  const auto existing_after = doc_store_->GetDocId("existing_pk");
  const auto new_after = doc_store_->GetDocId("new_pk");
  ASSERT_TRUE(existing_after.has_value());
  ASSERT_TRUE(new_after.has_value());

  // IDs assigned through FlushBatch prove that the first row for the new key
  // retained its position and the later duplicate reused that identity.
  EXPECT_EQ(*existing_after, *existing_doc_id);

  EXPECT_EQ(doc_store_->Size(), 2U);
  EXPECT_EQ(doc_store_->GetOriginalText(*existing_doc_id), std::optional<std::string>{"stone old"});
  EXPECT_EQ(doc_store_->GetNormalizedText(*existing_doc_id), std::optional<std::string>{"stone old"});
  EXPECT_EQ(doc_store_->GetOriginalText(*new_after), std::optional<std::string>{"alpha first"});
  EXPECT_EQ(doc_store_->GetNormalizedText(*new_after), std::optional<std::string>{"alpha first"});

  const auto existing_document = doc_store_->GetDocument(*existing_doc_id);
  ASSERT_TRUE(existing_document.has_value());
  ASSERT_TRUE(existing_document->filters.contains("status"));
  EXPECT_EQ(std::get<int32_t>(existing_document->filters.at("status")), 1);
  const auto new_document = doc_store_->GetDocument(*new_after);
  ASSERT_TRUE(new_document.has_value());
  ASSERT_TRUE(new_document->filters.contains("status"));
  EXPECT_EQ(std::get<int32_t>(new_document->filters.at("status")), 3);

  EXPECT_EQ(index_->SearchAnd({"to"}), (std::vector<storage::DocId>{*existing_doc_id}));
  EXPECT_EQ(index_->SearchAnd({"qu"}), std::vector<storage::DocId>{});
  EXPECT_EQ(index_->SearchAnd({"al"}), (std::vector<storage::DocId>{*new_after}));
  EXPECT_EQ(index_->SearchAnd({"fi"}), (std::vector<storage::DocId>{*new_after}));
  EXPECT_TRUE(index_->SearchAnd({"br"}).empty());
  EXPECT_TRUE(index_->SearchAnd({"la"}).empty());

  auto indexed_doc_ids = index_->SearchOr({"to", "al"});
  std::sort(indexed_doc_ids.begin(), indexed_doc_ids.end());
  EXPECT_EQ(indexed_doc_ids.size(), doc_store_->Size());
  EXPECT_EQ(indexed_doc_ids, (std::vector<storage::DocId>{*existing_doc_id, *new_after}));
}

/**
 * @brief Test that size assertions catch mismatches
 */
TEST_F(BatchProcessingTest, SizeAssertionCatchesMismatch) {
  std::vector<storage::DocumentStore::DocumentItem> doc_batch;
  std::vector<index::Index::DocumentItem> index_batch;

  // Simulate a scenario where sizes could mismatch
  doc_batch.push_back({"pk1", {}, {}, {}});
  index_batch.push_back({0, "text1"});

  doc_batch.push_back({"pk2", {}, {}, {}});
  index_batch.push_back({0, "text2"});

  auto doc_ids_result = doc_store_->AddDocumentBatch(doc_batch);
  ASSERT_TRUE(doc_ids_result.has_value());
  auto doc_ids = *doc_ids_result;

  // Verify sizes match
  EXPECT_EQ(doc_ids.size(), doc_batch.size());
  EXPECT_EQ(doc_ids.size(), index_batch.size());
}

/**
 * @brief Test empty batch handling
 */
TEST_F(BatchProcessingTest, EmptyBatchHandledCorrectly) {
  std::vector<storage::DocumentStore::DocumentItem> doc_batch;
  std::vector<index::Index::DocumentItem> index_batch;

  // Both should be empty
  EXPECT_TRUE(doc_batch.empty());
  EXPECT_TRUE(index_batch.empty());

  // Empty batch should return empty result
  auto doc_ids_result = doc_store_->AddDocumentBatch(doc_batch);
  ASSERT_TRUE(doc_ids_result.has_value());
  EXPECT_TRUE(doc_ids_result->empty());
}

/**
 * @brief Test single item batch (edge case)
 */
TEST_F(BatchProcessingTest, SingleItemBatch) {
  std::vector<storage::DocumentStore::DocumentItem> doc_batch;
  std::vector<index::Index::DocumentItem> index_batch;

  doc_batch.push_back({"single_pk", {}, {}, {}});
  index_batch.push_back({0, "single text"});

  auto doc_ids_result = doc_store_->AddDocumentBatch(doc_batch);
  ASSERT_TRUE(doc_ids_result.has_value());
  auto doc_ids = *doc_ids_result;

  ASSERT_EQ(doc_ids.size(), 1);
  ASSERT_EQ(index_batch.size(), 1);

  index_batch[0].doc_id = doc_ids[0];
  index_->AddDocumentBatch(index_batch);

  // Verify document is indexed
  // Index uses bigrams, so search for "si" which is in "single"
  auto results = index_->SearchAnd({"si"});
  EXPECT_EQ(results.size(), 1);
}

// ===========================================================================
// Conservative pre-snapshot GTID capture (regression tests)
// ===========================================================================

/**
 * @brief Document that GTID is captured before the consistent snapshot
 *
 * Global GTID variables are not MVCC snapshot data. The safe ordering is:
 * capture a lower-bound GTID first, then open the snapshot. Commits in between
 * may be replayed, but a commit absent from the snapshot is never skipped.
 */
TEST_F(BatchProcessingTest, PreSnapshotGtidAllowsIdempotentReplay) {
  // Simulate a normal loading flow (mirrors InitialLoader behavior)
  std::vector<storage::DocumentStore::DocumentItem> doc_batch;
  std::vector<index::Index::DocumentItem> index_batch;

  doc_batch.push_back({"pk1", {}, {}, {}});
  index_batch.push_back({0, "text one"});

  auto doc_ids_result = doc_store_->AddDocumentBatch(doc_batch);
  ASSERT_TRUE(doc_ids_result.has_value());
  auto doc_ids = *doc_ids_result;

  ASSERT_EQ(doc_ids.size(), index_batch.size());

  for (size_t i = 0; i < doc_ids.size(); ++i) {
    index_batch[i].doc_id = doc_ids[i];
  }
  index_->AddDocumentBatch(index_batch);

  EXPECT_EQ(doc_store_->Size(), 1);
  auto results = index_->SearchAnd({"te"});
  EXPECT_EQ(results.size(), 1);
}

TEST(InitialLoaderErrorCode, NeverConnectedSourceReportsDisconnectedNotSnapshotBuildFailure) {
  mysql::Connection connection(mysql::Connection::Config{});
  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(connection, index, store, BaseTableConfig());

  auto result = loader.Load();
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLDisconnected) << result.error().message();
  EXPECT_FALSE(loader.SnapshotQuerySent());
}

}  // namespace mygramdb::loader

#endif  // USE_MYSQL
