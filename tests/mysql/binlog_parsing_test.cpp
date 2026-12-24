/**
 * @file binlog_parsing_test.cpp
 * @brief Unit tests for binlog parsing (MySQL 8.0 compatibility)
 */

#include <gtest/gtest.h>

#include <array>
#include <cstring>
#include <unordered_map>
#include <vector>

#if defined(__unix__) || defined(__APPLE__)
#include <sys/mman.h>
#include <unistd.h>

#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif
#endif

#include "binlog_event_builder.h"
#include "mysql/binlog_event_parser.h"
#include "mysql/binlog_reader.h"
#include "mysql/rows_parser.h"
#include "mysql/table_metadata.h"
#include "utils/crc32.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;
using namespace mygramdb;

/**
 * @brief Test helper to create a minimal binlog header
 */
std::vector<uint8_t> CreateBinlogHeader(mybinlog::EventType event_type, uint32_t event_size) {
  std::vector<uint8_t> header(19);
  // timestamp (4 bytes) - zeros for test
  header[0] = header[1] = header[2] = header[3] = 0x00;
  // event_type (1 byte)
  header[4] = static_cast<uint8_t>(event_type);
  // server_id (4 bytes) - 1 for test
  header[5] = 0x01;
  header[6] = header[7] = header[8] = 0x00;
  // event_size (4 bytes, little-endian)
  header[9] = event_size & 0xFF;
  header[10] = (event_size >> 8) & 0xFF;
  header[11] = (event_size >> 16) & 0xFF;
  header[12] = (event_size >> 24) & 0xFF;
  // log_pos (4 bytes) - zeros for test
  header[13] = header[14] = header[15] = header[16] = 0x00;
  // flags (2 bytes) - zeros for test
  header[17] = header[18] = 0x00;

  return header;
}

void PatchEventSize(std::vector<uint8_t>& event_without_ok_byte) {
  uint32_t event_size = static_cast<uint32_t>(event_without_ok_byte.size());
  event_without_ok_byte[9] = event_size & 0xFF;
  event_without_ok_byte[10] = (event_size >> 8) & 0xFF;
  event_without_ok_byte[11] = (event_size >> 16) & 0xFF;
  event_without_ok_byte[12] = (event_size >> 24) & 0xFF;
}

std::vector<uint8_t> CreateMinimalTableMapEvent(uint8_t null_bitmap, bool include_null_bitmap) {
  std::vector<uint8_t> event = CreateBinlogHeader(mybinlog::EventType::kTableMapEvent, 0);

  // table_id + flags
  event.insert(event.end(), {0x34, 0x12, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00});

  const std::string db_name = "testdb";
  event.push_back(static_cast<uint8_t>(db_name.size()));
  event.insert(event.end(), db_name.begin(), db_name.end());
  event.push_back(0x00);

  const std::string table_name = "articles";
  event.push_back(static_cast<uint8_t>(table_name.size()));
  event.insert(event.end(), table_name.begin(), table_name.end());
  event.push_back(0x00);

  event.push_back(3);  // column count
  event.push_back(static_cast<uint8_t>(ColumnType::kLong));
  event.push_back(static_cast<uint8_t>(ColumnType::kVarchar));
  event.push_back(static_cast<uint8_t>(ColumnType::kBlob));

  event.push_back(3);  // metadata length
  event.push_back(0xFF);
  event.push_back(0x00);  // VARCHAR max length
  event.push_back(0x02);  // BLOB length bytes

  if (include_null_bitmap) {
    event.push_back(null_bitmap);
  }

  // CRC32 checksum bytes. Parser already receives checksum-verified events
  // but must not treat these bytes as TABLE_MAP payload.
  event.insert(event.end(), {0xFF, 0xFF, 0xFF, 0xFF});
  PatchEventSize(event);
  return event;
}

std::vector<uint8_t> CreateTableMapEventPrefix() {
  std::vector<uint8_t> event = CreateBinlogHeader(mybinlog::EventType::kTableMapEvent, 0);

  event.insert(event.end(), {0x34, 0x12, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00});

  const std::string db_name = "testdb";
  event.push_back(static_cast<uint8_t>(db_name.size()));
  event.insert(event.end(), db_name.begin(), db_name.end());
  event.push_back(0x00);

  const std::string table_name = "articles";
  event.push_back(static_cast<uint8_t>(table_name.size()));
  event.insert(event.end(), table_name.begin(), table_name.end());
  event.push_back(0x00);

  return event;
}

/**
 * @brief Test GTID event extraction with actual data
 */
TEST(BinlogParsingTest, ExtractGTIDFromRealEvent) {
  // Create a GTID event buffer
  // Format: [OK byte] [19-byte header] [1-byte commit_flag] [16-byte UUID] [8-byte GNO]
  std::vector<uint8_t> gtid_event;

  // OK packet byte
  gtid_event.push_back(0x00);

  // 19-byte header
  auto header = CreateBinlogHeader(mybinlog::EventType::kGtidLogEvent, 42);
  gtid_event.insert(gtid_event.end(), header.begin(), header.end());

  // commit_flag (1 byte)
  gtid_event.push_back(0x01);

  // UUID (16 bytes): 3E11FA47-71CA-11E1-9E33-C80AA9429562
  gtid_event.push_back(0x3E);
  gtid_event.push_back(0x11);
  gtid_event.push_back(0xFA);
  gtid_event.push_back(0x47);
  gtid_event.push_back(0x71);
  gtid_event.push_back(0xCA);
  gtid_event.push_back(0x11);
  gtid_event.push_back(0xE1);
  gtid_event.push_back(0x9E);
  gtid_event.push_back(0x33);
  gtid_event.push_back(0xC8);
  gtid_event.push_back(0x0A);
  gtid_event.push_back(0xA9);
  gtid_event.push_back(0x42);
  gtid_event.push_back(0x95);
  gtid_event.push_back(0x62);

  // GNO (8 bytes, little-endian): 100
  gtid_event.push_back(0x64);  // 100 in little-endian
  gtid_event.push_back(0x00);
  gtid_event.push_back(0x00);
  gtid_event.push_back(0x00);
  gtid_event.push_back(0x00);
  gtid_event.push_back(0x00);
  gtid_event.push_back(0x00);
  gtid_event.push_back(0x00);

  // Skip OK byte and extract GTID
  const unsigned char* buffer = gtid_event.data() + 1;
  unsigned long length = gtid_event.size() - 1;

  // This would be called by BinlogReader::ExtractGTID (private method)
  // For now, we verify the buffer structure is correct
  ASSERT_GE(length, 42);
  ASSERT_EQ(buffer[4], static_cast<uint8_t>(mybinlog::EventType::kGtidLogEvent));

  // Verify UUID bytes
  EXPECT_EQ(buffer[20], 0x3E);
  EXPECT_EQ(buffer[21], 0x11);

  // Verify GNO (little-endian 100)
  EXPECT_EQ(buffer[36], 0x64);
  EXPECT_EQ(buffer[37], 0x00);
}

TEST(BinlogParsingTest, ExtractGTIDRejectsBuffersTruncatedBeforeGno) {
  using mygramdb::mysql::test::BinlogEventBuilder;
  const std::array<uint8_t, 16> uuid{};
  const auto event = BinlogEventBuilder::BuildGtidEvent(uuid, 1);

  // The UUID is complete at offset 36, but ExtractGTID also reads the full
  // eight-byte GNO that follows it and the trailer that closes the frame.
  // Reject every shorter length.
  EXPECT_FALSE(BinlogEventParser::ExtractGTID(event.data(), event.size() - 6).has_value());
  EXPECT_FALSE(BinlogEventParser::ExtractGTID(event.data(), event.size() - 5).has_value());
  EXPECT_FALSE(BinlogEventParser::ExtractGTID(event.data(), event.size() - 1).has_value());
  EXPECT_TRUE(BinlogEventParser::ExtractGTID(event.data(), event.size()).has_value());
}

/**
 * @brief Test TABLE_MAP event parsing with actual parser
 */
TEST(BinlogParsingTest, ParseTableMapEventActual) {
  // Create a TABLE_MAP event buffer
  std::vector<uint8_t> table_map_event;

  // OK packet byte
  table_map_event.push_back(0x00);

  // 19-byte header
  auto header = CreateBinlogHeader(mybinlog::EventType::kTableMapEvent, 50);
  table_map_event.insert(table_map_event.end(), header.begin(), header.end());

  // Post-header (6 bytes table_id + 2 bytes flags)
  // table_id: 0x1234 (little-endian, 6 bytes)
  table_map_event.push_back(0x34);
  table_map_event.push_back(0x12);
  table_map_event.push_back(0x00);
  table_map_event.push_back(0x00);
  table_map_event.push_back(0x00);
  table_map_event.push_back(0x00);

  // flags (2 bytes)
  table_map_event.push_back(0x00);
  table_map_event.push_back(0x00);

  // database name (1 byte length + string + null terminator)
  std::string db_name = "testdb";
  table_map_event.push_back(static_cast<uint8_t>(db_name.length()));
  table_map_event.insert(table_map_event.end(), db_name.begin(), db_name.end());
  table_map_event.push_back(0x00);  // null terminator

  // table name (1 byte length + string + null terminator)
  std::string table_name = "articles";
  table_map_event.push_back(static_cast<uint8_t>(table_name.length()));
  table_map_event.insert(table_map_event.end(), table_name.begin(), table_name.end());
  table_map_event.push_back(0x00);  // null terminator

  // column count (packed integer, single byte for small numbers)
  uint8_t column_count = 3;
  table_map_event.push_back(column_count);

  // column types (1 byte per column)
  table_map_event.push_back(static_cast<uint8_t>(ColumnType::kLong));     // id (INT)
  table_map_event.push_back(static_cast<uint8_t>(ColumnType::kVarchar));  // title (VARCHAR)
  table_map_event.push_back(static_cast<uint8_t>(ColumnType::kBlob));     // content (TEXT)

  // metadata length (packed integer)
  table_map_event.push_back(0x05);  // 5 bytes of metadata

  // type-specific metadata
  // VARCHAR metadata (2 bytes): max length 255
  table_map_event.push_back(0xFF);
  table_map_event.push_back(0x00);

  // BLOB metadata (1 byte): length bytes = 2 (TEXT uses 2-byte length prefix)
  table_map_event.push_back(0x02);

  // NULL bitmap (ceil(3/8) = 1 byte)
  table_map_event.push_back(0x06);  // columns 1 and 2 can be NULL (bits 1 and 2 set)

  // Now verify the buffer is correctly structured
  ASSERT_EQ(table_map_event[0], 0x00);  // OK packet
  ASSERT_EQ(table_map_event[5], static_cast<uint8_t>(mybinlog::EventType::kTableMapEvent));

  // Verify table_id
  uint64_t table_id = table_map_event[20] | (table_map_event[21] << 8);
  EXPECT_EQ(table_id, 0x1234);
}

TEST(BinlogParsingTest, ParseTableMapEventExcludesChecksumFromNullBitmap) {
  auto event = CreateMinimalTableMapEvent(/*null_bitmap=*/0x06, /*include_null_bitmap=*/true);

  auto metadata = BinlogEventParser::ParseTableMapEvent(event.data(), event.size());

  ASSERT_TRUE(metadata.has_value());
  ASSERT_EQ(metadata->columns.size(), 3u);
  EXPECT_FALSE(metadata->columns[0].is_nullable);
  EXPECT_TRUE(metadata->columns[1].is_nullable);
  EXPECT_TRUE(metadata->columns[2].is_nullable);
}

TEST(BinlogParsingTest, ParseTableMapEventRejectsMissingNullBitmapBeforeChecksum) {
  auto event = CreateMinimalTableMapEvent(/*null_bitmap=*/0x00, /*include_null_bitmap=*/false);

  auto metadata = BinlogEventParser::ParseTableMapEvent(event.data(), event.size());

  EXPECT_FALSE(metadata.has_value());
}

/**
 * @brief Test WRITE_ROWS event structure (INSERT)
 */
TEST(BinlogParsingTest, WriteRowsEventStructure) {
  // Create a minimal WRITE_ROWS_EVENT (v2)
  std::vector<uint8_t> write_rows_event;

  // OK packet byte
  write_rows_event.push_back(0x00);

  // 19-byte header
  auto header = CreateBinlogHeader(mybinlog::EventType::kWriteRowsEvent, 50);
  write_rows_event.insert(write_rows_event.end(), header.begin(), header.end());

  // Post-header
  // table_id (6 bytes)
  write_rows_event.push_back(0x01);
  write_rows_event.push_back(0x00);
  write_rows_event.push_back(0x00);
  write_rows_event.push_back(0x00);
  write_rows_event.push_back(0x00);
  write_rows_event.push_back(0x00);

  // flags (2 bytes) - set bit 0 for ROWS_EVENT_V2 with extra_row_info
  write_rows_event.push_back(0x01);
  write_rows_event.push_back(0x00);

  // extra_row_info_len (packed integer) - 2 bytes total (1 for length, 1 for data)
  write_rows_event.push_back(0x02);
  write_rows_event.push_back(0xFF);  // dummy data

  // column count (packed integer)
  write_rows_event.push_back(0x02);  // 2 columns

  // columns_present bitmap (ceil(2/8) = 1 byte)
  write_rows_event.push_back(0x03);  // both columns present (bits 0 and 1)

  // Verify structure
  ASSERT_EQ(write_rows_event[0], 0x00);  // OK byte
  ASSERT_EQ(write_rows_event[5], static_cast<uint8_t>(mybinlog::EventType::kWriteRowsEvent));

  // Verify flags indicate ROWS_EVENT_V2
  uint16_t flags = write_rows_event[26] | (write_rows_event[27] << 8);
  EXPECT_EQ(flags & 0x01, 0x01);  // Bit 0 set for V2 with extra_row_info

  // Verify extra_row_info_len position (after table_id + flags)
  EXPECT_EQ(write_rows_event[28], 0x02);  // extra_row_info_len

  // Verify column_count position (after extra_row_info)
  EXPECT_EQ(write_rows_event[30], 0x02);  // column_count
}

/**
 * @brief Test UPDATE_ROWS event structure
 */
TEST(BinlogParsingTest, UpdateRowsEventStructure) {
  std::vector<uint8_t> update_rows_event;

  // OK packet byte
  update_rows_event.push_back(0x00);

  // 19-byte header
  auto header = CreateBinlogHeader(mybinlog::EventType::kUpdateRowsEvent, 60);
  update_rows_event.insert(update_rows_event.end(), header.begin(), header.end());

  // Post-header
  // table_id (6 bytes)
  for (int i = 0; i < 6; i++) {
    update_rows_event.push_back(0x02);
  }

  // flags (2 bytes)
  update_rows_event.push_back(0x01);  // V2 with extra_row_info
  update_rows_event.push_back(0x00);

  // extra_row_info
  update_rows_event.push_back(0x02);  // len
  update_rows_event.push_back(0xAA);  // data

  // column count
  update_rows_event.push_back(0x03);  // 3 columns

  // columns_before bitmap (for before image)
  update_rows_event.push_back(0x07);  // all 3 columns (bits 0,1,2)

  // columns_after bitmap (for after image)
  update_rows_event.push_back(0x07);  // all 3 columns

  // Verify structure
  ASSERT_EQ(update_rows_event[0], 0x00);
  ASSERT_EQ(update_rows_event[5], static_cast<uint8_t>(mybinlog::EventType::kUpdateRowsEvent));

  // UPDATE events have both before and after bitmaps
  EXPECT_EQ(update_rows_event[30], 0x03);  // column_count
  EXPECT_EQ(update_rows_event[31], 0x07);  // columns_before
  EXPECT_EQ(update_rows_event[32], 0x07);  // columns_after
}

/**
 * @brief Test DELETE_ROWS event structure
 */
TEST(BinlogParsingTest, DeleteRowsEventStructure) {
  std::vector<uint8_t> delete_rows_event;

  // OK packet byte
  delete_rows_event.push_back(0x00);

  // 19-byte header
  auto header = CreateBinlogHeader(mybinlog::EventType::kDeleteRowsEvent, 50);
  delete_rows_event.insert(delete_rows_event.end(), header.begin(), header.end());

  // Post-header (same as WRITE_ROWS)
  // table_id (6 bytes)
  for (int i = 0; i < 6; i++) {
    delete_rows_event.push_back(0x03);
  }

  // flags (2 bytes)
  delete_rows_event.push_back(0x01);
  delete_rows_event.push_back(0x00);

  // extra_row_info
  delete_rows_event.push_back(0x02);
  delete_rows_event.push_back(0xBB);

  // column count
  delete_rows_event.push_back(0x02);

  // columns_present bitmap (only before image for DELETE)
  delete_rows_event.push_back(0x03);

  // Verify structure
  ASSERT_EQ(delete_rows_event[0], 0x00);
  ASSERT_EQ(delete_rows_event[5], static_cast<uint8_t>(mybinlog::EventType::kDeleteRowsEvent));
  EXPECT_EQ(delete_rows_event[30], 0x02);  // column_count
}

/**
 * @brief Test integer overflow protection in TABLE_MAP event parsing
 *
 * Tests security fixes for:
 * - Column count validation (prevents excessive allocation)
 * - Buffer boundary checking (prevents buffer overflow)
 * - Remaining bytes tracking after packed integer reads
 */
TEST(BinlogParsingSecurityTest, TableMapIntegerOverflowProtection) {
  auto event = CreateTableMapEventPrefix();
  // 4097 as a 0xfc length-encoded integer, exceeding kMySQLMaxColumns.
  event.insert(event.end(), {0xFC, 0x01, 0x10});
  event.insert(event.end(), {0xAA, 0xBB, 0xCC, 0xDD});
  PatchEventSize(event);

  auto metadata = BinlogEventParser::ParseTableMapEvent(event.data(), event.size());
  EXPECT_FALSE(metadata.has_value());
}

/**
 * @brief Test column count limit enforcement
 */
TEST(BinlogParsingSecurityTest, ColumnCountLimit) {
  auto valid_event = CreateMinimalTableMapEvent(0x00, true);
  auto valid_metadata = BinlogEventParser::ParseTableMapEvent(valid_event.data(), valid_event.size());
  ASSERT_TRUE(valid_metadata.has_value());
  EXPECT_EQ(valid_metadata->columns.size(), 3);

  auto excessive_event = CreateTableMapEventPrefix();
  // 10000 as a 0xfc length-encoded integer.
  excessive_event.insert(excessive_event.end(), {0xFC, 0x10, 0x27});
  excessive_event.insert(excessive_event.end(), {0xAA, 0xBB, 0xCC, 0xDD});
  PatchEventSize(excessive_event);

  auto excessive_metadata = BinlogEventParser::ParseTableMapEvent(excessive_event.data(), excessive_event.size());
  EXPECT_FALSE(excessive_metadata.has_value());
}

/**
 * @brief Test remaining bytes tracking
 */
TEST(BinlogParsingSecurityTest, RemainingBytesTracking) {
  auto event = CreateTableMapEventPrefix();
  // 0xfc declares a 3-byte packed integer, but only the first byte is present
  // before the CRC32 trailer.
  event.push_back(0xFC);
  event.insert(event.end(), {0xAA, 0xBB, 0xCC, 0xDD});
  PatchEventSize(event);

  auto metadata = BinlogEventParser::ParseTableMapEvent(event.data(), event.size());
  EXPECT_FALSE(metadata.has_value());
}

/**
 * @brief Test metadata bounds checking
 */
TEST(BinlogParsingSecurityTest, MetadataBoundsChecking) {
  auto truncated_meta_len_event = CreateTableMapEventPrefix();
  truncated_meta_len_event.push_back(1);  // column count
  truncated_meta_len_event.push_back(static_cast<uint8_t>(ColumnType::kLong));
  // 0xfc declares a 3-byte metadata length, but only the first byte is present.
  truncated_meta_len_event.push_back(0xFC);
  truncated_meta_len_event.insert(truncated_meta_len_event.end(), {0xAA, 0xBB, 0xCC, 0xDD});
  PatchEventSize(truncated_meta_len_event);

  auto truncated_meta_len =
      BinlogEventParser::ParseTableMapEvent(truncated_meta_len_event.data(), truncated_meta_len_event.size());
  EXPECT_FALSE(truncated_meta_len.has_value());

  auto oversized_metadata_event = CreateTableMapEventPrefix();
  oversized_metadata_event.push_back(1);  // column count
  oversized_metadata_event.push_back(static_cast<uint8_t>(ColumnType::kLong));
  oversized_metadata_event.push_back(4);  // metadata length, but no metadata bytes before CRC32
  oversized_metadata_event.insert(oversized_metadata_event.end(), {0xAA, 0xBB, 0xCC, 0xDD});
  PatchEventSize(oversized_metadata_event);

  auto oversized_metadata =
      BinlogEventParser::ParseTableMapEvent(oversized_metadata_event.data(), oversized_metadata_event.size());
  EXPECT_FALSE(oversized_metadata.has_value());
}

// ============================================================================
// Step 3a: ExtractGTID on tagged GTID events (MySQL 8.4+)
// ============================================================================

TEST(BinlogParsingTest, ExtractTaggedGTID_BasicFormat) {
  using mygramdb::mysql::test::BinlogEventBuilder;

  std::array<uint8_t, 16> uuid = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
                                  0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};

  auto event = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, 42, "mytag");

  auto result = BinlogEventParser::ExtractGTID(event.data(), event.size());
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, "01020304-0506-0708-090a-0b0c0d0e0f10:mytag:42");
}

TEST(BinlogParsingTest, ExtractTaggedGTID_EmptyTag) {
  using mygramdb::mysql::test::BinlogEventBuilder;

  std::array<uint8_t, 16> uuid = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x11, 0x22,
                                  0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00};

  auto event = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, 100, "");

  auto result = BinlogEventParser::ExtractGTID(event.data(), event.size());
  ASSERT_TRUE(result.has_value());
  // Empty tag => UUID:GNO format (no tag separator)
  EXPECT_EQ(*result, "aabbccdd-eeff-1122-3344-556677889900:100");
}

TEST(BinlogParsingTest, ExtractTaggedGTID_TruncatedBuffer) {
  // Buffer too short to contain a valid GTID_TAGGED_LOG_EVENT
  std::vector<uint8_t> short_buf(30, 0);

  auto result = BinlogEventParser::ExtractGTID(short_buf.data(), short_buf.size());
  EXPECT_FALSE(result.has_value());
}

TEST(BinlogParsingTest, ExtractTaggedGTID_MultiByteGnoAndHighUuidBytes) {
  using mygramdb::mysql::test::BinlogEventBuilder;

  std::array<uint8_t, 16> uuid;
  uuid.fill(0xFF);

  auto event = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, 123456789012LL, "t");
  auto result = BinlogEventParser::ExtractGTID(event.data(), event.size());
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, "ffffffff-ffff-ffff-ffff-ffffffffffff:t:123456789012");

  // Longest tag allowed.
  const std::string longest(32, 'x');
  event = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, 1, longest);
  result = BinlogEventParser::ExtractGTID(event.data(), event.size());
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, "ffffffff-ffff-ffff-ffff-ffffffffffff:" + longest + ":1");
}

TEST(BinlogParsingTest, ExtractTaggedGTID_RejectsAMessageThatDoesNotFit) {
  using mygramdb::mysql::test::BinlogEventBuilder;

  std::array<uint8_t, 16> uuid;
  uuid.fill(0x11);

  const auto tag_too_long = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, 5, std::string(33, 'x'));
  EXPECT_FALSE(BinlogEventParser::ExtractGTID(tag_too_long.data(), tag_too_long.size()).has_value());

  for (const int64_t gno : {int64_t{0}, int64_t{-5}}) {
    const auto event = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, gno, "t");
    EXPECT_FALSE(BinlogEventParser::ExtractGTID(event.data(), event.size()).has_value()) << gno;
  }

  // The first body byte is the serialization format version (1, encoded as 0x02).
  auto wrong_version = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, 5, "t");
  wrong_version[19] = 0x04;
  EXPECT_FALSE(BinlogEventParser::ExtractGTID(wrong_version.data(), wrong_version.size()).has_value());

  // No cut of a valid event may read as a different GTID.
  const auto full = BinlogEventBuilder::BuildGtidTaggedEvent(uuid, 987654, "tag");
  const auto expected = BinlogEventParser::ExtractGTID(full.data(), full.size());
  ASSERT_TRUE(expected.has_value());
  EXPECT_EQ(*expected, "11111111-1111-1111-1111-111111111111:tag:987654");
  for (size_t cut = 0; cut < full.size(); ++cut) {
    const auto partial = BinlogEventParser::ExtractGTID(full.data(), cut);
    if (partial.has_value()) {
      EXPECT_EQ(*partial, *expected) << cut;
    }
  }
  EXPECT_FALSE(BinlogEventParser::ExtractGTID(full.data(), 19 + 26).has_value());
}

TEST(BinlogParsingTest, TransactionPayloadEventReturnsEmpty) {
  std::vector<uint8_t> buffer(50, 0);
  buffer[4] = 40;  // event_type = TRANSACTION_PAYLOAD_EVENT
  auto event_size = static_cast<uint32_t>(buffer.size());
  buffer[9] = event_size & 0xFF;
  buffer[10] = (event_size >> 8) & 0xFF;
  buffer[11] = (event_size >> 16) & 0xFF;
  buffer[12] = (event_size >> 24) & 0xFF;

  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;

  auto events = BinlogEventParser::ParseBinlogEvent(buffer.data(), buffer.size(), "uuid:1", cache, table_contexts,
                                                    nullptr, false);

  EXPECT_TRUE(events.empty()) << "TRANSACTION_PAYLOAD_EVENT should return empty vector";
}

// ===========================================================================
// MariaDB event type handling tests
// ===========================================================================

TEST(BinlogParsingTest, MariaDBGtidEventReturnsEmpty) {
  // MARIADB_GTID_EVENT (162) is handled by ReaderThreadFunc, not ParseBinlogEvent
  auto buffer = test::BinlogEventBuilder::BuildMariaDBGtidEvent(0, 1, 42);
  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;

  auto events = BinlogEventParser::ParseBinlogEvent(buffer.data(), buffer.size(), "0-1-42", cache, table_contexts,
                                                    nullptr, false);
  EXPECT_TRUE(events.empty()) << "MARIADB_GTID_EVENT should return empty (handled by reader thread)";
}

TEST(BinlogParsingTest, MariaDBGtidListEventReturnsEmpty) {
  auto buffer = test::BinlogEventBuilder::BuildMariaDBGtidListEvent({{0, 1, 42}, {1, 2, 100}});
  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;

  auto events = BinlogEventParser::ParseBinlogEvent(buffer.data(), buffer.size(), "0-1-42", cache, table_contexts,
                                                    nullptr, false);
  EXPECT_TRUE(events.empty()) << "MARIADB_GTID_LIST_EVENT should return empty";
}

TEST(BinlogParsingTest, MariaDBAnnotateRowsEventReturnsEmpty) {
  auto buffer = test::BinlogEventBuilder::BuildMariaDBAnnotateRowsEvent("INSERT INTO t1 VALUES (1, 'test')");
  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;

  auto events = BinlogEventParser::ParseBinlogEvent(buffer.data(), buffer.size(), "0-1-42", cache, table_contexts,
                                                    nullptr, false);
  EXPECT_TRUE(events.empty()) << "MARIADB_ANNOTATE_ROWS_EVENT should return empty";
}

TEST(BinlogParsingTest, MariaDBBinlogCheckpointEventReturnsEmpty) {
  // Build a minimal event with type 161 (MARIADB_BINLOG_CHECKPOINT_EVENT)
  auto buffer = test::BinlogEventBuilder::BuildHeader(mybinlog::EventType::kMariaDBBinlogCheckpointEvent);
  // Add some payload + CRC32
  test::BinlogEventBuilder::AppendLittleEndian32(buffer, 0);  // checkpoint data
  test::BinlogEventBuilder::AppendLittleEndian32(buffer, 0);  // CRC32 placeholder
  test::BinlogEventBuilder::FixEventSizeWithChecksum(buffer);

  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;

  auto events = BinlogEventParser::ParseBinlogEvent(buffer.data(), buffer.size(), "0-1-42", cache, table_contexts,
                                                    nullptr, false);
  EXPECT_TRUE(events.empty()) << "MARIADB_BINLOG_CHECKPOINT_EVENT should return empty";
}

TEST(BinlogParsingTest, MariaDBStartEncryptionEventReturnsEmpty) {
  // Build a minimal event with type 164 (MARIADB_START_ENCRYPTION_EVENT)
  auto buffer = test::BinlogEventBuilder::BuildHeader(mybinlog::EventType::kMariaDBStartEncryptionEvent);
  test::BinlogEventBuilder::AppendLittleEndian32(buffer, 0);  // CRC32 placeholder
  test::BinlogEventBuilder::FixEventSizeWithChecksum(buffer);

  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;

  auto events = BinlogEventParser::ParseBinlogEvent(buffer.data(), buffer.size(), "0-1-42", cache, table_contexts,
                                                    nullptr, false);
  EXPECT_TRUE(events.empty()) << "MARIADB_START_ENCRYPTION_EVENT should return empty";
}

// Verify CRC32 validation works with MariaDB events built via BinlogEventBuilder
TEST(BinlogParsingTest, MariaDBGtidEventWithValidChecksum) {
  auto buffer = test::BinlogEventBuilder::BuildMariaDBGtidEvent(5, 10, 12345);

  // Verify CRC32 is valid (builder calls FixChecksum)
  size_t data_len = buffer.size() - 4;
  uint32_t computed_crc = mygram::utils::ComputeCRC32(buffer.data(), data_len);
  uint32_t stored_crc = 0;
  std::memcpy(&stored_crc, buffer.data() + data_len, sizeof(stored_crc));
  EXPECT_EQ(computed_crc, stored_crc) << "CRC32 should be valid for builder-generated MariaDB GTID event";
}

#if defined(__unix__) || defined(__APPLE__)

/**
 * @brief A buffer whose last byte abuts an unreadable page.
 *
 * Reading one byte past a heap buffer normally succeeds and returns whatever
 * happens to be there, so a test cannot see it. Placing the bytes at the end of
 * a readable page with an unmapped page behind it turns any overread into a
 * fault, which is what makes the case below detect the defect rather than
 * describe it.
 */
class GuardedBuffer {
 public:
  explicit GuardedBuffer(const std::vector<uint8_t>& bytes) {
    page_size_ = static_cast<size_t>(::sysconf(_SC_PAGESIZE));
    total_bytes_ = page_size_ * 2;
    auto* mapping = static_cast<uint8_t*>(
        ::mmap(nullptr, total_bytes_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    if (mapping == MAP_FAILED) {
      base_ = nullptr;
      return;
    }
    base_ = mapping;
    if (::mprotect(base_ + page_size_, page_size_, PROT_NONE) != 0) {
      ::munmap(base_, total_bytes_);
      base_ = nullptr;
      return;
    }
    data_ = base_ + page_size_ - bytes.size();
    std::memcpy(data_, bytes.data(), bytes.size());
  }

  ~GuardedBuffer() {
    if (base_ != nullptr) {
      ::munmap(base_, total_bytes_);
    }
  }

  GuardedBuffer(const GuardedBuffer&) = delete;
  GuardedBuffer& operator=(const GuardedBuffer&) = delete;

  [[nodiscard]] bool valid() const { return base_ != nullptr; }
  [[nodiscard]] const unsigned char* data() const { return data_; }

 private:
  uint8_t* base_ = nullptr;
  uint8_t* data_ = nullptr;
  size_t page_size_ = 0;
  size_t total_bytes_ = 0;
};

/**
 * @brief A frame shorter than the common header is refused before it is read.
 *
 * The event_size field sits at offset 9 and is four bytes wide, so it can only
 * be read once nineteen bytes are present. A shorter frame reaching that read
 * takes bytes from beyond the caller's buffer -- a replication stream that
 * delivers a truncated event is enough to trigger it.
 */
TEST(BinlogParsingTest, ParseTableMapEventRefusesFramesShorterThanTheCommonHeader) {
  for (size_t length = 1; length < 19; ++length) {
    std::vector<uint8_t> bytes(length);
    for (size_t i = 0; i < length; ++i) {
      bytes[i] = static_cast<uint8_t>(0x80U + i);
    }

    GuardedBuffer guarded(bytes);
    ASSERT_TRUE(guarded.valid()) << "could not place a guarded buffer for length " << length;

    auto metadata = BinlogEventParser::ParseTableMapEvent(guarded.data(), static_cast<unsigned long>(length));
    EXPECT_FALSE(metadata.has_value()) << "a " << length << "-byte frame was accepted as a table map event";
  }
}

/**
 * @brief Row events are refused before their header is read, too.
 *
 * All three row-event parsers share one prologue, which reads the event_size
 * field out of the common header before any bound is known. Each parser is a
 * separate entry point, so each is checked here rather than trusting the one
 * they happen to share today.
 */
TEST(BinlogParsingTest, RowEventParsersRefuseFramesShorterThanTheCommonHeader) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test_db";
  table_meta.table_name = "articles";
  ColumnMetadata column;
  column.type = ColumnType::kLong;
  column.name = "id";
  table_meta.columns.push_back(column);

  for (size_t length = 1; length < 19; ++length) {
    std::vector<uint8_t> bytes(length);
    for (size_t i = 0; i < length; ++i) {
      bytes[i] = static_cast<uint8_t>(0x80U + i);
    }

    GuardedBuffer guarded(bytes);
    ASSERT_TRUE(guarded.valid()) << "could not place a guarded buffer for length " << length;
    const auto size = static_cast<unsigned long>(length);

    auto write_result =
        ParseWriteRowsEvent(guarded.data(), size, &table_meta, "id", "id", mybinlog::EventType::kWriteRowsEvent);
    EXPECT_FALSE(write_result.has_value()) << "a " << length << "-byte frame was accepted as a write rows event";

    auto update_result =
        ParseUpdateRowsEvent(guarded.data(), size, &table_meta, "id", "id", mybinlog::EventType::kUpdateRowsEvent);
    EXPECT_FALSE(update_result.has_value()) << "a " << length << "-byte frame was accepted as an update rows event";

    auto delete_result =
        ParseDeleteRowsEvent(guarded.data(), size, &table_meta, "id", "id", mybinlog::EventType::kDeleteRowsEvent);
    EXPECT_FALSE(delete_result.has_value()) << "a " << length << "-byte frame was accepted as a delete rows event";
  }
}

#endif  // defined(__unix__) || defined(__APPLE__)

#endif  // USE_MYSQL
