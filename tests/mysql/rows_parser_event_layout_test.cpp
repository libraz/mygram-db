/**
 * @file rows_parser_event_layout_test.cpp
 * @brief Unit tests for the header, the column bitmaps and the row image bounds of a ROWS event
 */

#include <string>
#include <vector>

#include "binlog_event_builder.h"
#include "rows_parser_test_fixture.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;

// =============================================================================
// binlog_row_image=MINIMAL/NOBLOB Rejection
// =============================================================================

/**
 * @brief Create WRITE_ROWS_EVENT with custom columns_present bitmap
 *
 * @param table_meta Table metadata
 * @param row_data Row data bytes
 * @param null_bitmap NULL bitmap bytes
 * @param columns_present Custom columns_present bitmap
 * @return Event buffer
 */
inline std::vector<unsigned char> CreateWriteRowsEventWithBitmap(const TableMetadata& table_meta,
                                                                 const std::vector<unsigned char>& row_data,
                                                                 const std::vector<unsigned char>& null_bitmap,
                                                                 const std::vector<unsigned char>& columns_present) {
  std::vector<unsigned char> buffer;

  // Common header (19 bytes)
  for (int i = 0; i < 19; i++) {
    buffer.push_back(0);
  }

  // Post-header: table_id (6 bytes)
  uint64_t table_id = table_meta.table_id;
  for (int i = 0; i < 6; i++) {
    buffer.push_back((table_id >> (i * 8)) & 0xFF);
  }

  // Post-header: flags (2 bytes)
  buffer.push_back(0);
  buffer.push_back(0);

  // Body: column count (packed integer)
  uint64_t col_count = table_meta.columns.size();
  if (col_count < 251) {
    buffer.push_back(static_cast<unsigned char>(col_count));
  }

  // Body: columns_present bitmap (from parameter)
  buffer.insert(buffer.end(), columns_present.begin(), columns_present.end());

  // Row: NULL bitmap + row data
  buffer.insert(buffer.end(), null_bitmap.begin(), null_bitmap.end());
  buffer.insert(buffer.end(), row_data.begin(), row_data.end());

  // 4-byte checksum placeholder
  buffer.push_back(0);
  buffer.push_back(0);
  buffer.push_back(0);
  buffer.push_back(0);

  // Fill in event_size at bytes [9-12]
  uint32_t event_size = buffer.size();
  buffer[9] = event_size & 0xFF;
  buffer[10] = (event_size >> 8) & 0xFF;
  buffer[11] = (event_size >> 16) & 0xFF;
  buffer[12] = (event_size >> 24) & 0xFF;

  return buffer;
}

TEST_F(RowsParserTest, RejectsTruncatedTrailingWriteRow) {
  TableMetadata table_meta;
  table_meta.table_id = 599;
  table_meta.database_name = "test_db";
  table_meta.table_name = "truncated_rows";
  for (size_t index = 0; index < 9; ++index) {
    table_meta.columns.push_back(
        {ColumnType::kLong, index == 0 ? "id" : "col_" + std::to_string(index), 0, false, false});
  }

  std::vector<unsigned char> first_row;
  for (uint32_t value = 1; value <= 9; ++value) {
    auto encoded = EncodeInt32(value);
    first_row.insert(first_row.end(), encoded.begin(), encoded.end());
  }
  first_row.push_back(0x00);  // only half of the next row's two-byte NULL bitmap
  const std::vector<unsigned char> columns_present = {0xFF, 0x01};
  const std::vector<unsigned char> null_bitmap = {0x00, 0x00};
  auto buffer = CreateWriteRowsEventWithBitmap(table_meta, first_row, null_bitmap, columns_present);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLFieldTruncated);
}

/**
 * @test MINIMAL mode - only some columns present
 *
 * Simulates binlog_row_image=MINIMAL where only the primary key and
 * modified columns are present in the event. MygramDB requires FULL row images
 * because partial row images have compact NULL bitmaps that cannot be decoded
 * by table ordinal without additional state.
 */
TEST_F(RowsParserTest, RejectsMinimalModePartialColumns) {
  TableMetadata table_meta;
  table_meta.table_id = 600;
  table_meta.database_name = "test_db";
  table_meta.table_name = "minimal_test";

  // 3 columns: id, name, status
  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_name;
  col_name.type = ColumnType::kVarString;
  col_name.name = "name";
  col_name.metadata = 255;  // Max length 255
  table_meta.columns.push_back(col_name);

  ColumnMetadata col_status;
  col_status.type = ColumnType::kLong;
  col_status.name = "status";
  col_status.metadata = 0;
  table_meta.columns.push_back(col_status);

  // In MINIMAL mode, only id and status are present (name is not modified)
  // columns_present bitmap: 0b00000101 = 0x05 (columns 0 and 2)
  std::vector<unsigned char> columns_present = {0x05};

  // Row data: only id=42 and status=1 (name is skipped)
  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(42);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());
  auto status_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), status_bytes.begin(), status_bytes.end());

  // NULL bitmap: 1 byte, all present columns are non-NULL
  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventWithBitmap(table_meta, row_data, null_bitmap, columns_present);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLBinlogError, result.error().code());
  EXPECT_NE(result.error().message().find("binlog_row_image=FULL"), std::string::npos);
}

/**
 * @test MINIMAL mode with only primary key present
 */
TEST_F(RowsParserTest, RejectsMinimalModeOnlyPrimaryKey) {
  TableMetadata table_meta;
  table_meta.table_id = 601;
  table_meta.database_name = "test_db";
  table_meta.table_name = "minimal_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_data;
  col_data.type = ColumnType::kVarString;
  col_data.name = "data";
  col_data.metadata = 255;
  table_meta.columns.push_back(col_data);

  // Only primary key present (column 0)
  std::vector<unsigned char> columns_present = {0x01};

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(100);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventWithBitmap(table_meta, row_data, null_bitmap, columns_present);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLBinlogError, result.error().code());
  EXPECT_NE(result.error().message().find("binlog_row_image=FULL"), std::string::npos);
}

/**
 * @test All columns missing
 */
TEST_F(RowsParserTest, RejectsNoColumnsPresent) {
  TableMetadata table_meta;
  table_meta.table_id = 602;
  table_meta.database_name = "test_db";
  table_meta.table_name = "empty_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  // No columns present
  std::vector<unsigned char> columns_present = {0x00};
  std::vector<unsigned char> row_data;
  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventWithBitmap(table_meta, row_data, null_bitmap, columns_present);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLBinlogError, result.error().code());
  EXPECT_NE(result.error().message().find("binlog_row_image=FULL"), std::string::npos);
}

// =============================================================================
// V2 Rows Event var_header_len Processing
// =============================================================================

namespace {

using mygramdb::mysql::test::BinlogEventBuilder;

// Create TableMetadata for a 2-column table: id(INT), name(VARCHAR)
TableMetadata CreateTestTableMeta() {
  TableMetadata meta;
  meta.table_id = 1;
  meta.database_name = "test";
  meta.table_name = "articles";

  ColumnMetadata id_col;
  id_col.name = "id";
  id_col.type = ColumnType::kLong;
  id_col.metadata = 0;
  id_col.is_nullable = false;
  id_col.is_unsigned = false;
  meta.columns.push_back(id_col);

  ColumnMetadata name_col;
  name_col.name = "name";
  name_col.type = ColumnType::kVarchar;
  name_col.metadata = 100;
  name_col.is_nullable = false;
  name_col.is_unsigned = false;
  meta.columns.push_back(name_col);

  return meta;
}

// Build row data for a single row: id (INT) + name (VARCHAR)
std::vector<uint8_t> BuildSingleRowData(int32_t id, const std::string& name) {
  std::vector<uint8_t> data;
  // null bitmap: 1 byte for 2 columns (all zeros = no nulls)
  data.push_back(0x00);
  // id: 4 bytes LE
  BinlogEventBuilder::AppendLittleEndian32(data, static_cast<uint32_t>(id));
  // name: 1-byte length (metadata <= 255) + string data
  data.push_back(static_cast<uint8_t>(name.size()));
  data.insert(data.end(), name.begin(), name.end());
  return data;
}

// Build update row data: before image + after image
std::vector<uint8_t> BuildUpdateRowPair(int32_t old_id, const std::string& old_name, int32_t new_id,
                                        const std::string& new_name) {
  auto before = BuildSingleRowData(old_id, old_name);
  auto after = BuildSingleRowData(new_id, new_name);
  std::vector<uint8_t> data;
  data.insert(data.end(), before.begin(), before.end());
  data.insert(data.end(), after.begin(), after.end());
  return data;
}

}  // namespace

class RowsParserV2Test : public RowsParserTest {};

/**
 * @test V2 WRITE_ROWS_EVENT with flags=0x0000 (no STMT_END_F).
 *
 * In a batch INSERT, intermediate events have
 * flags=0x0000. var_header_len is read regardless of flags & 0x0001,
 * so the 2-byte field is always consumed before column_count.
 */
TEST_F(RowsParserV2Test, V2WriteRowsWithoutStmtEndFlag) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildSingleRowData(1, "hello");

  // columns_bitmap: 1 byte, all columns present
  std::vector<uint8_t> columns_bitmap = {0xFF};

  // V2 event: flags=0x0000 (no STMT_END_F), var_header_len=2 (no extra data)
  auto event = BinlogEventBuilder::BuildWriteRowsV2(table_meta.table_id, 0x0000, 2, {}, 2, columns_bitmap, row_data);

  auto result =
      ParseWriteRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEvent);

  ASSERT_TRUE(result.has_value()) << "V2 WRITE_ROWS with flags=0x0000 should parse (was the bug case)";
  ASSERT_EQ(1, result->size());
  EXPECT_EQ("1", ColumnText(result->front(), "id"));
  EXPECT_EQ("hello", ColumnText(result->front(), "name"));
}

/**
 * @test V2 WRITE_ROWS_EVENT with EXTRA_DATA_PRESENT flag and extra data.
 *
 * flags=0x0002 means extra data is present after var_header_len.
 * var_header_len=6 means 4 bytes of extra data (6 - 2 = 4).
 */
TEST_F(RowsParserV2Test, V2WriteRowsWithExtraDataPresent) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildSingleRowData(42, "world");

  std::vector<uint8_t> columns_bitmap = {0xFF};

  // 4 bytes of dummy extra data
  std::vector<uint8_t> extra_data = {0xDE, 0xAD, 0xBE, 0xEF};

  // flags=0x0002 (EXTRA_DATA_PRESENT), var_header_len=6 (2 + 4 extra bytes)
  auto event =
      BinlogEventBuilder::BuildWriteRowsV2(table_meta.table_id, 0x0002, 6, extra_data, 2, columns_bitmap, row_data);

  auto result =
      ParseWriteRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEvent);

  ASSERT_TRUE(result.has_value()) << "V2 WRITE_ROWS with extra data should skip extra bytes and parse correctly";
  ASSERT_EQ(1, result->size());
  EXPECT_EQ("42", ColumnText(result->front(), "id"));
  EXPECT_EQ("world", ColumnText(result->front(), "name"));
}

/**
 * @test V2 WRITE_ROWS_EVENT with both STMT_END_F and EXTRA_DATA_PRESENT flags.
 *
 * flags=0x0003 (STMT_END_F | EXTRA_DATA_PRESENT), var_header_len=6.
 */
TEST_F(RowsParserV2Test, V2WriteRowsBothFlagsSet) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildSingleRowData(99, "both");

  std::vector<uint8_t> columns_bitmap = {0xFF};
  std::vector<uint8_t> extra_data = {0x01, 0x02, 0x03, 0x04};

  // flags=0x0003 (STMT_END_F | EXTRA_DATA_PRESENT), var_header_len=6
  auto event =
      BinlogEventBuilder::BuildWriteRowsV2(table_meta.table_id, 0x0003, 6, extra_data, 2, columns_bitmap, row_data);

  auto result =
      ParseWriteRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEvent);

  ASSERT_TRUE(result.has_value()) << "V2 WRITE_ROWS with both flags should parse correctly";
  ASSERT_EQ(1, result->size());
  EXPECT_EQ("99", ColumnText(result->front(), "id"));
  EXPECT_EQ("both", ColumnText(result->front(), "name"));
}

/**
 * @test V1 WRITE_ROWS_EVENT (type 23) has no var_header_len field.
 *
 * V1 events should continue to work without a var_header_len field.
 */
TEST_F(RowsParserV2Test, V1WriteRowsNoVarHeader) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildSingleRowData(7, "v1test");

  std::vector<uint8_t> columns_bitmap = {0xFF};

  // V1 event: no var_header_len, flags=0x0001 (STMT_END_F)
  auto event = BinlogEventBuilder::BuildWriteRowsV1(table_meta.table_id, 0x0001, 2, columns_bitmap, row_data);

  auto result =
      ParseWriteRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value()) << "V1 WRITE_ROWS should parse without var_header_len";
  ASSERT_EQ(1, result->size());
  EXPECT_EQ("7", ColumnText(result->front(), "id"));
  EXPECT_EQ("v1test", ColumnText(result->front(), "name"));
}

/**
 * @test V2 UPDATE_ROWS_EVENT with flags=0x0000 (no STMT_END_F).
 *
 * UPDATE events have before and after column bitmaps and row image pairs.
 * With flags=0x0000, var_header_len must still be consumed.
 */
TEST_F(RowsParserV2Test, V2UpdateRowsWithoutStmtEndFlag) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildUpdateRowPair(1, "old_name", 1, "new_name");

  // Both before and after bitmaps: all columns present
  std::vector<uint8_t> columns_before_bitmap = {0xFF};
  std::vector<uint8_t> columns_after_bitmap = {0xFF};

  // V2 UPDATE: flags=0x0000, var_header_len=2
  auto event = BinlogEventBuilder::BuildUpdateRowsV2(table_meta.table_id, 0x0000, 2, {}, 2, columns_before_bitmap,
                                                     columns_after_bitmap, row_data);

  auto result =
      ParseUpdateRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kUpdateRowsEvent);

  ASSERT_TRUE(result.has_value()) << "V2 UPDATE_ROWS with flags=0x0000 should parse correctly";
  ASSERT_EQ(1, result->size());

  // Check before image
  EXPECT_EQ("1", ColumnText(result->front().first, "id"));
  EXPECT_EQ("old_name", ColumnText(result->front().first, "name"));

  // Check after image
  EXPECT_EQ("1", ColumnText(result->front().second, "id"));
  EXPECT_EQ("new_name", ColumnText(result->front().second, "name"));
}

TEST_F(RowsParserV2Test, V2UpdateRowsRejectsPartialAfterImageBitmap) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildUpdateRowPair(1, "old_name", 1, "new_name");

  std::vector<uint8_t> columns_before_bitmap = {0xFF};
  std::vector<uint8_t> columns_after_bitmap = {0x01};

  auto event = BinlogEventBuilder::BuildUpdateRowsV2(table_meta.table_id, 0x0000, 2, {}, 2, columns_before_bitmap,
                                                     columns_after_bitmap, row_data);

  auto result =
      ParseUpdateRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kUpdateRowsEvent);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLBinlogError, result.error().code());
  EXPECT_NE(result.error().message().find("binlog_row_image=FULL"), std::string::npos);
}

TEST_F(RowsParserV2Test, V2UpdateRowsRejectsTruncatedBeforeImage) {
  auto table_meta = CreateTestTableMeta();
  auto before_only = BuildSingleRowData(1, "old_name");
  before_only.pop_back();

  std::vector<uint8_t> columns_before_bitmap = {0xFF};
  std::vector<uint8_t> columns_after_bitmap = {0xFF};

  auto event = BinlogEventBuilder::BuildUpdateRowsV2(table_meta.table_id, 0x0000, 2, {}, 2, columns_before_bitmap,
                                                     columns_after_bitmap, before_only);

  auto result =
      ParseUpdateRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kUpdateRowsEvent);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLFieldTruncated, result.error().code());
}

TEST_F(RowsParserV2Test, V2UpdateRowsRejectsTruncatedAfterImage) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildUpdateRowPair(1, "old_name", 1, "new_name");
  row_data.pop_back();

  std::vector<uint8_t> columns_before_bitmap = {0xFF};
  std::vector<uint8_t> columns_after_bitmap = {0xFF};

  auto event = BinlogEventBuilder::BuildUpdateRowsV2(table_meta.table_id, 0x0000, 2, {}, 2, columns_before_bitmap,
                                                     columns_after_bitmap, row_data);

  auto result =
      ParseUpdateRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kUpdateRowsEvent);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLFieldTruncated, result.error().code());
}

/**
 * @test V2 DELETE_ROWS_EVENT with flags=0x0000 (no STMT_END_F).
 *
 * DELETE events have only the before image. With flags=0x0000,
 * var_header_len must still be consumed.
 */
TEST_F(RowsParserV2Test, V2DeleteRowsWithoutStmtEndFlag) {
  auto table_meta = CreateTestTableMeta();
  auto row_data = BuildSingleRowData(5, "deleted");

  std::vector<uint8_t> columns_bitmap = {0xFF};

  // V2 DELETE: flags=0x0000, var_header_len=2
  auto event = BinlogEventBuilder::BuildDeleteRowsV2(table_meta.table_id, 0x0000, 2, {}, 2, columns_bitmap, row_data);

  auto result =
      ParseDeleteRowsEvent(event.data(), event.size(), &table_meta, "id", "", mybinlog::EventType::kDeleteRowsEvent);

  ASSERT_TRUE(result.has_value()) << "V2 DELETE_ROWS with flags=0x0000 should parse correctly";
  ASSERT_EQ(1, result->size());
  EXPECT_EQ("5", ColumnText(result->front(), "id"));
  EXPECT_EQ("deleted", ColumnText(result->front(), "name"));
}

/**
 * @test V2 batch INSERT: multiple WRITE_ROWS_EVENTs with different flags.
 *
 * In a batch INSERT, intermediate events have flags=0x0000 and the final
 * event has flags=0x0001 (STMT_END_F). Both must parse correctly.
 */
TEST_F(RowsParserV2Test, V2BatchInsertMultipleEvents) {
  auto table_meta = CreateTestTableMeta();
  std::vector<uint8_t> columns_bitmap = {0xFF};

  // First event: flags=0x0000 (intermediate, no STMT_END_F)
  auto row_data1 = BuildSingleRowData(10, "batch1");
  auto event1 = BinlogEventBuilder::BuildWriteRowsV2(table_meta.table_id, 0x0000, 2, {}, 2, columns_bitmap, row_data1);

  auto result1 =
      ParseWriteRowsEvent(event1.data(), event1.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEvent);

  ASSERT_TRUE(result1.has_value()) << "Intermediate batch event (flags=0x0000) should parse correctly";
  ASSERT_EQ(1, result1->size());
  EXPECT_EQ("10", ColumnText(result1->front(), "id"));
  EXPECT_EQ("batch1", ColumnText(result1->front(), "name"));

  // Second event: flags=0x0001 (final, STMT_END_F set)
  auto row_data2 = BuildSingleRowData(11, "batch2");
  auto event2 = BinlogEventBuilder::BuildWriteRowsV2(table_meta.table_id, 0x0001, 2, {}, 2, columns_bitmap, row_data2);

  auto result2 =
      ParseWriteRowsEvent(event2.data(), event2.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEvent);

  ASSERT_TRUE(result2.has_value()) << "Final batch event (flags=0x0001) should parse correctly";
  ASSERT_EQ(1, result2->size());
  EXPECT_EQ("11", ColumnText(result2->front(), "id"));
  EXPECT_EQ("batch2", ColumnText(result2->front(), "name"));
}

// =============================================================================
// event_size bounds check tests
// =============================================================================

/**
 * @test ParseWriteRowsEvent returns nullopt when event_size < 4
 */
TEST_F(RowsParserTest, WriteRowsEventSizeTooSmall) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";
  table_meta.columns.push_back({ColumnType::kLong, "id", 0, false});

  // Create a minimal buffer with 19-byte header but event_size set to 3 (< 4)
  std::vector<unsigned char> buffer(32, 0);
  // Set event_size at bytes [9-12] to 3 (little-endian)
  buffer[9] = 3;
  buffer[10] = 0;
  buffer[11] = 0;
  buffer[12] = 0;

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);
  EXPECT_FALSE(result.has_value());
}

/**
 * @test ParseUpdateRowsEvent returns nullopt when event_size < 4
 */
TEST_F(RowsParserTest, UpdateRowsEventSizeTooSmall) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";
  table_meta.columns.push_back({ColumnType::kLong, "id", 0, false});

  // Create a minimal buffer with event_size set to 2 (< 4)
  std::vector<unsigned char> buffer(32, 0);
  buffer[9] = 2;
  buffer[10] = 0;
  buffer[11] = 0;
  buffer[12] = 0;

  auto result =
      ParseUpdateRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kUpdateRowsEvent);
  EXPECT_FALSE(result.has_value());
}

/**
 * @test ParseDeleteRowsEvent returns nullopt when event_size < 4
 */
TEST_F(RowsParserTest, DeleteRowsEventSizeTooSmall) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";
  table_meta.columns.push_back({ColumnType::kLong, "id", 0, false});

  // Create a minimal buffer with event_size set to 0 (< 4)
  std::vector<unsigned char> buffer(32, 0);
  buffer[9] = 0;
  buffer[10] = 0;
  buffer[11] = 0;
  buffer[12] = 0;

  auto result =
      ParseDeleteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kDeleteRowsEvent);
  EXPECT_FALSE(result.has_value());
}

/**
 * @test ParseWriteRowsEvent returns nullopt when event_size > length
 */
TEST_F(RowsParserTest, WriteRowsEventSizeExceedsLength) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";
  table_meta.columns.push_back({ColumnType::kLong, "id", 0, false});

  // Create a buffer of size 32 but set event_size to 1000
  std::vector<unsigned char> buffer(32, 0);
  buffer[9] = 0xE8;  // 1000 in little-endian
  buffer[10] = 0x03;
  buffer[11] = 0;
  buffer[12] = 0;

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);
  EXPECT_FALSE(result.has_value());
}

TEST_F(RowsParserTest, WriteRowsEventRejectsTruncatedPackedColumnCount) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";
  table_meta.columns.push_back({ColumnType::kLong, "id", 0, false});

  std::vector<unsigned char> buffer(19, 0);
  for (int i = 0; i < 6; ++i) {
    buffer.push_back(0);  // table_id
  }
  buffer.push_back(0);  // flags
  buffer.push_back(0);
  buffer.push_back(2);  // V2 var_header_len: length field only
  buffer.push_back(0);
  buffer.push_back(252);  // packed integer marker requiring two following bytes
  for (int i = 0; i < 4; ++i) {
    buffer.push_back(0);  // checksum
  }

  uint32_t event_size = static_cast<uint32_t>(buffer.size());
  buffer[9] = event_size & 0xFF;
  buffer[10] = (event_size >> 8) & 0xFF;
  buffer[11] = (event_size >> 16) & 0xFF;
  buffer[12] = (event_size >> 24) & 0xFF;

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEvent);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLBinlogError, result.error().code());
}

// ---------------------------------------------------------------------------
// Single row image tests
// ---------------------------------------------------------------------------

class SingleRowImageTest : public ::testing::Test {
 protected:
  /// Build a columns_present bitmap with all bits set for @p col_count columns.
  static std::vector<unsigned char> AllColumnsPresent(size_t col_count) {
    size_t bitmap_bytes = (col_count + 7) / 8;
    return std::vector<unsigned char>(bitmap_bytes, 0xFF);
  }

  /// Parse @p row_image (NULL bitmap and values) as the only row of a WRITE_ROWS v1 event.
  static mygram::utils::Expected<std::vector<RowData>, mygram::utils::Error> ParseImage(
      const TableMetadata& meta, const std::vector<unsigned char>& columns_present,
      const std::vector<unsigned char>& row_image, const std::string& pk_column, const std::string& text_column) {
    const auto event = mygramdb::mysql::test::BinlogEventBuilder::BuildWriteRowsV1(
        meta.table_id, 0, meta.columns.size(), columns_present, row_image);
    return ParseWriteRowsEvent(event.data(), event.size(), &meta, pk_column, text_column,
                               mybinlog::EventType::kWriteRowsEventV1);
  }
};

TEST_F(SingleRowImageTest, BasicIntRow) {
  // Two INT columns: id=42, value=99
  TableMetadata meta;
  meta.table_id = 1;
  meta.database_name = "db";
  meta.table_name = "tbl";
  meta.columns.push_back({ColumnType::kLong, "id", 0, false});
  meta.columns.push_back({ColumnType::kLong, "value", 0, false});

  auto cols_present = AllColumnsPresent(2);

  // Row buffer: null_bitmap (1 byte, no NULLs) + id (4 bytes LE) + value (4 bytes LE)
  std::vector<unsigned char> buf;
  buf.push_back(0x00);  // null bitmap: no NULLs

  // id = 42
  int32_t id_val = 42;
  for (int i = 0; i < 4; i++)
    buf.push_back((id_val >> (i * 8)) & 0xFF);
  // value = 99
  int32_t val_val = 99;
  for (int i = 0; i < 4; i++)
    buf.push_back((val_val >> (i * 8)) & 0xFF);

  auto result = ParseImage(meta, cols_present, buf, meta.columns[0].name, "");

  ASSERT_TRUE(result.has_value()) << result.error().message();
  ASSERT_EQ(1U, result->size());
  EXPECT_EQ("42", result->front().primary_key);
  EXPECT_EQ("42", ColumnText(result->front(), "id"));
  EXPECT_EQ("99", ColumnText(result->front(), "value"));
}

TEST_F(SingleRowImageTest, NullColumn) {
  // Two INT columns: id=7, value=NULL
  TableMetadata meta;
  meta.table_id = 1;
  meta.database_name = "db";
  meta.table_name = "tbl";
  meta.columns.push_back({ColumnType::kLong, "id", 0, false});
  meta.columns.push_back({ColumnType::kLong, "value", 0, false});

  auto cols_present = AllColumnsPresent(2);

  // null bitmap: bit 1 set (column index 1 is NULL)
  std::vector<unsigned char> buf;
  buf.push_back(0x02);  // bit 1 set

  // id = 7
  int32_t id_val = 7;
  for (int i = 0; i < 4; i++)
    buf.push_back((id_val >> (i * 8)) & 0xFF);
  // value is NULL -- no data bytes

  auto result = ParseImage(meta, cols_present, buf, meta.columns[0].name, meta.columns[1].name);

  ASSERT_TRUE(result.has_value()) << result.error().message();
  ASSERT_EQ(1U, result->size());
  EXPECT_EQ("7", result->front().primary_key);
  EXPECT_EQ("", result->front().text);  // NULL is represented as empty string
  EXPECT_EQ("", ColumnText(result->front(), "value"));
  EXPECT_TRUE(result->front().IsColumnNull("value"));
  EXPECT_FALSE(result->front().IsColumnNull("id"));
}

TEST_F(SingleRowImageTest, VarcharColumn) {
  // One VARCHAR column (metadata=255, so 1-byte length prefix)
  TableMetadata meta;
  meta.table_id = 1;
  meta.database_name = "db";
  meta.table_name = "tbl";
  meta.columns.push_back({ColumnType::kVarchar, "name", 255, false});

  auto cols_present = AllColumnsPresent(1);

  std::vector<unsigned char> buf;
  buf.push_back(0x00);  // null bitmap: no NULLs

  // VARCHAR with 1-byte length prefix
  std::string text = "hello";
  buf.push_back(static_cast<unsigned char>(text.size()));
  for (char c : text)
    buf.push_back(static_cast<unsigned char>(c));

  auto result = ParseImage(meta, cols_present, buf, "", meta.columns[0].name);

  ASSERT_TRUE(result.has_value()) << result.error().message();
  ASSERT_EQ(1U, result->size());
  EXPECT_EQ("hello", result->front().text);
  EXPECT_EQ("hello", ColumnText(result->front(), "name"));
}

TEST_F(SingleRowImageTest, TruncatedAtNullBitmap) {
  // Nine columns take a two-byte null bitmap; the row stops after one byte.
  TableMetadata meta;
  meta.table_id = 1;
  meta.database_name = "db";
  meta.table_name = "tbl";
  meta.columns.push_back({ColumnType::kLong, "id", 0, false});
  for (int i = 1; i < 9; i++)
    meta.columns.push_back({ColumnType::kLong, "c" + std::to_string(i), 0, false});

  auto cols_present = AllColumnsPresent(9);

  std::vector<unsigned char> buf = {0x00};

  auto result = ParseImage(meta, cols_present, buf, meta.columns[0].name, "");

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLFieldTruncated, result.error().code());
}

TEST_F(SingleRowImageTest, TruncatedFixedLengthColumnFailsBeforeDecode) {
  TableMetadata meta;
  meta.table_id = 1;
  meta.database_name = "db";
  meta.table_name = "tbl";
  meta.columns.push_back({ColumnType::kLong, "id", 0, false});

  auto cols_present = AllColumnsPresent(1);

  std::vector<unsigned char> buf;
  buf.push_back(0x00);  // null bitmap: no NULLs
  buf.push_back(0x01);  // only one of four LONG bytes

  auto result = ParseImage(meta, cols_present, buf, meta.columns[0].name, "");

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLFieldTruncated, result.error().code());
}

TEST_F(SingleRowImageTest, PartialColumnBitmapRejected) {
  // 3 columns but only column 0 and 2 present in bitmap
  TableMetadata meta;
  meta.table_id = 1;
  meta.database_name = "db";
  meta.table_name = "tbl";
  meta.columns.push_back({ColumnType::kLong, "a", 0, false});
  meta.columns.push_back({ColumnType::kLong, "b", 0, false});
  meta.columns.push_back({ColumnType::kLong, "c", 0, false});

  // columns_present: bits 0 and 2 set, bit 1 clear -> 0b00000101 = 0x05
  std::vector<unsigned char> cols_present = {0x05};

  std::vector<unsigned char> buf;
  buf.push_back(0x00);  // null bitmap: no NULLs

  // column a = 10
  int32_t a_val = 10;
  for (int i = 0; i < 4; i++)
    buf.push_back((a_val >> (i * 8)) & 0xFF);
  // column b is NOT present -- no data
  // column c = 30
  int32_t c_val = 30;
  for (int i = 0; i < 4; i++)
    buf.push_back((c_val >> (i * 8)) & 0xFF);

  auto result = ParseImage(meta, cols_present, buf, meta.columns[0].name, "");

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLBinlogError, result.error().code());
  EXPECT_NE(result.error().message().find("binlog_row_image=FULL"), std::string::npos);
}

#endif  // USE_MYSQL
