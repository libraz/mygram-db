/**
 * @file binlog_reader_table_map_test.cpp
 * @brief Unit tests for the TABLE_MAP events the binlog reader records or refuses
 */

#include <string>
#include <vector>

#include "binlog_event_builder.h"
#include "binlog_test_fixtures.h"
#include "mysql/binlog_event_parser.h"

#ifdef USE_MYSQL

using namespace binlog_test;

namespace {

/// TABLE_MAP_EVENT whose columns carry no metadata bytes (LONG and unknown codes).
std::vector<uint8_t> BuildBareTableMap(uint64_t table_id, const std::string& database, const std::string& table,
                                       const std::vector<uint8_t>& column_types,
                                       const std::vector<uint8_t>& optional_metadata = {}) {
  using test::BinlogEventBuilder;
  auto buf = BinlogEventBuilder::BuildHeader(mybinlog::EventType::kTableMapEvent);
  BinlogEventBuilder::AppendTableId(buf, table_id);
  BinlogEventBuilder::AppendLittleEndian16(buf, 0);  // flags
  buf.push_back(static_cast<uint8_t>(database.size()));
  buf.insert(buf.end(), database.begin(), database.end());
  buf.push_back(0);
  buf.push_back(static_cast<uint8_t>(table.size()));
  buf.insert(buf.end(), table.begin(), table.end());
  buf.push_back(0);
  BinlogEventBuilder::AppendPackedInt(buf, column_types.size());
  buf.insert(buf.end(), column_types.begin(), column_types.end());
  BinlogEventBuilder::AppendPackedInt(buf, 0);                 // metadata block
  buf.insert(buf.end(), (column_types.size() + 7) / 8, 0x00);  // NULL bitmap
  buf.insert(buf.end(), optional_metadata.begin(), optional_metadata.end());
  BinlogEventBuilder::AppendLittleEndian32(buf, 0);  // checksum placeholder
  BinlogEventBuilder::FixEventSizeWithChecksum(buf);
  return buf;
}

/// TABLE_MAP_EVENT for app.audit_log with an INT and a JSON column (4-byte length prefix).
std::vector<uint8_t> BuildIntJsonTableMap(uint64_t table_id) {
  auto event = BuildBareTableMap(table_id, "app", "audit_log",
                                 {static_cast<uint8_t>(ColumnType::kLong), static_cast<uint8_t>(ColumnType::kJson)});
  // Replace the empty metadata block before the one-byte NULL bitmap and CRC32.
  auto metadata_length = event.end() - sizeof(uint32_t) - 2;
  *metadata_length = 1;
  event.insert(metadata_length + 1, uint8_t{4});  // JSON payload length prefix width
  test::BinlogEventBuilder::FixEventSizeWithChecksum(event);
  test::BinlogEventBuilder::FixChecksum(event);
  return event;
}

/// SIGNEDNESS and COLUMN_NAME blocks for a single signed INT column named "id".
std::vector<uint8_t> SingleIntColumnRowMetadata() {
  constexpr uint8_t kSignedness = 1;
  constexpr uint8_t kColumnName = 4;
  return {kSignedness, 1, 0x00, kColumnName, 3, 2, 'i', 'd'};
}

std::vector<unsigned char> BuildRowsEventHeader(uint64_t table_id) {
  std::vector<unsigned char> event(mygram::constants::kBinlogEventHeaderLen + 6, 0);
  event[4] = static_cast<unsigned char>(mybinlog::EventType::kWriteRowsEvent);
  for (int i = 0; i < 6; ++i) {
    event[mygram::constants::kBinlogEventHeaderLen + i] = static_cast<unsigned char>((table_id >> (i * 8)) & 0xFF);
  }
  return event;
}

}  // namespace

/**
 * @brief A table id reused by an unreplicated table no longer decodes as the replicated one.
 *
 * Table ids are only unique within one server run, so after a reconnect an
 * unmonitored table can receive an id a monitored table held. Its rows must not
 * be decoded with the monitored table's schema and applied to its index.
 */
TEST_F(BinlogReaderFixture, ReusedTableIdForUnmonitoredTableDropsTheReplicatedMapping) {
  constexpr uint64_t kTableId = 42;
  TableMetadata monitored;
  monitored.table_id = kTableId;
  monitored.database_name = "app";
  monitored.table_name = table_config_.name;
  monitored.columns.resize(1);
  ReaderAccess::SchemaCache(*reader_).RecordTableMap(monitored);
  const auto rows = BuildRowsEventHeader(kTableId);
  ASSERT_TRUE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                             rows.data(), rows.size()));

  const auto table_map = BuildBareTableMap(kTableId, "app", "audit_log", {0x03});
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, table_map.data(), table_map.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);

  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(kTableId), nullptr);
  EXPECT_FALSE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                              rows.data(), rows.size()));
}

/**
 * @brief A JSON column in an unmonitored table neither stops replication nor blocks the next monitored row.
 */
TEST_F(BinlogReaderFixture, UnmonitoredTableWithJsonColumnIsSkippedSilently) {
  using test::BinlogEventBuilder;
  constexpr uint64_t kUnmonitoredTableId = 67;
  constexpr uint64_t kMonitoredTableId = 68;
  table_config_.text_source.column = "id";
  table_config_.required_filters.clear();
  table_config_.filters.clear();
  ResetReader();

  const auto parse_rows = [this](const auto& frame) {
    return BinlogEventParser::ParseBinlogEvent(frame.data(), frame.size(), "ffffffff-0000-0000-0000-000000000001:2",
                                               ReaderAccess::SchemaCache(*reader_).table_maps(),
                                               ReaderAccess::TableContexts(*reader_), nullptr, true);
  };
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto unmonitored = BuildIntJsonTableMap(kUnmonitoredTableId);
  ASSERT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unmonitored.data(), unmonitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(kUnmonitoredTableId), nullptr);

  // Non-NULL INT 7 and binary JSON literal true.
  auto unmonitored_rows = BinlogEventBuilder::BuildWriteRowsV2(kUnmonitoredTableId, 0, 2, {}, 2, {0x03},
                                                               {0x00, 7, 0, 0, 0, 2, 0, 0, 0, 0x04, 0x01});
  BinlogEventBuilder::FixChecksum(unmonitored_rows);
  EXPECT_TRUE(parse_rows(unmonitored_rows).empty());
  EXPECT_FALSE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                              unmonitored_rows.data(), unmonitored_rows.size()));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kSuccess);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_FALSE(reader_->HasSchemaIncompatibleError());

  auto monitored = BuildBareTableMap(kMonitoredTableId, "app", table_config_.name,
                                     {static_cast<uint8_t>(ColumnType::kLong)}, SingleIntColumnRowMetadata());
  BinlogEventBuilder::FixChecksum(monitored);
  ASSERT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, monitored.data(), monitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  auto monitored_rows = BinlogEventBuilder::BuildWriteRowsV2(kMonitoredTableId, 0, 2, {}, 1, {0x01}, {0, 8, 0, 0, 0});
  BinlogEventBuilder::FixChecksum(monitored_rows);
  const auto events = parse_rows(monitored_rows);
  ASSERT_EQ(events.size(), 1U);
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, events.front()));
  EXPECT_TRUE(doc_store_.GetDocId("8").has_value());
  EXPECT_FALSE(doc_store_.GetDocId("7").has_value());
}

/**
 * @brief A monitored TABLE_MAP without full row metadata stops replication naming the setting.
 *
 * The event stays in the binlog as written, so a reconnect would hit the same
 * map: the stop carries the undecodable code and does not retry.
 */
TEST_F(BinlogReaderFixture, MonitoredTableMapWithoutRowMetadataStopsNamingTheSetting) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto bare = BuildBareTableMap(61, "app", table_config_.name, {0x03});

  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, bare.data(), bare.size(), &failure_kind),
            ReaderAccess::TableMapAction::kStop);
  EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
  EXPECT_NE(reader_->GetLastError().find("binlog_row_metadata=FULL"), std::string::npos) << reader_->GetLastError();
  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(61), nullptr);

  // A table that is not replicated needs no metadata.
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
  const auto unmonitored = BuildBareTableMap(62, "app", "audit_log", {0x03});
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unmonitored.data(), unmonitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
}

/**
 * @brief Optional row metadata that does not parse stops a monitored table and is ignored for the rest.
 *
 * The frame has passed its checksum, so reconnecting would deliver the same
 * bytes again: a monitored table stops with the undecodable code instead.
 */
TEST_F(BinlogReaderFixture, UnparsableRowMetadataStopsOnlyAMonitoredTable) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const std::vector<uint8_t> broken = {4};  // COLUMN_NAME type byte without a length

  const auto unmonitored = BuildBareTableMap(65, "app", "audit_log", {0x03}, broken);
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unmonitored.data(), unmonitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));

  const auto monitored = BuildBareTableMap(66, "app", table_config_.name, {0x03}, broken);
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, monitored.data(), monitored.size(), &failure_kind),
            ReaderAccess::TableMapAction::kStop);
  EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
}

/**
 * @brief Column names and signedness come from the TABLE_MAP itself.
 */
TEST_F(BinlogReaderFixture, MonitoredTableMapWithFullRowMetadataIsRecordedFromTheEvent) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto full = BuildBareTableMap(63, "app", table_config_.name, {0x03}, SingleIntColumnRowMetadata());

  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, full.data(), full.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  const TableMetadata* recorded = ReaderAccess::SchemaCache(*reader_).table_maps().Get(63);
  ASSERT_NE(recorded, nullptr);
  EXPECT_EQ(recorded->columns[0].name, "id");
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
}

/**
 * @brief TABLE_MAP names are folded by the source, so the match follows lower_case_table_names.
 */
TEST_F(BinlogReaderFixture, TableMapNamesMatchCaseInsensitivelyOnlyWhenTheSourceFoldsCase) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;
  const auto folded = BuildBareTableMap(64, "app", "ARTICLES", {0x03}, SingleIntColumnRowMetadata());

  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, folded.data(), folded.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Get(64), nullptr);

  reader_config_.table_names_case_insensitive = true;
  ResetReader();
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, folded.data(), folded.size(), &failure_kind),
            ReaderAccess::TableMapAction::kContinue);
  EXPECT_NE(ReaderAccess::SchemaCache(*reader_).table_maps().Get(64), nullptr);

  // A missing row map is only a parse failure for a table the reader recognizes.
  const auto rows = BuildRowsEventHeader(64);
  EXPECT_TRUE(ReaderAccess::IsMonitoredRowsEventParseFailure(*reader_, mybinlog::EventType::kWriteRowsEvent,
                                                             rows.data(), rows.size()));
}

/**
 * @brief An intact TABLE_MAP with an unsizable column stops with 2017; a malformed one reconnects with 2008.
 */
TEST_F(BinlogReaderFixture, UnsizableTableMapStopsAndMalformedTableMapReconnects) {
  ReaderAccess::ProcessingFailureKind failure_kind = ReaderAccess::ProcessingFailureKind::kNone;

  const auto unsizable = BuildBareTableMap(51, "app", table_config_.name, {0x03, 0x63});
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, unsizable.data(), unsizable.size(), &failure_kind),
            ReaderAccess::TableMapAction::kStop);
  EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent);
  EXPECT_NE(reader_->GetLastError().find("type code 99"), std::string::npos) << reader_->GetLastError();
  EXPECT_NE(reader_->GetLastError().find("SYNC for every replicated table"), std::string::npos);
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);

  auto truncated = BuildBareTableMap(52, "app", table_config_.name, {0x03, 0x03});
  truncated.resize(mygram::constants::kBinlogEventHeaderLen + 12);
  test::BinlogEventBuilder::FixEventSize(truncated);
  EXPECT_EQ(ReaderAccess::HandleTableMapEvent(*reader_, truncated.data(), truncated.size(), &failure_kind),
            ReaderAccess::TableMapAction::kReconnect);
  EXPECT_EQ(failure_kind, ReaderAccess::ProcessingFailureKind::kDeterministic);
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLBinlogError);
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load(std::memory_order_acquire));
}

#endif  // USE_MYSQL
