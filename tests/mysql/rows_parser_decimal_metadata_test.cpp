/**
 * @file rows_parser_decimal_metadata_test.cpp
 * @brief Wire-level tests for NEWDECIMAL metadata that MySQL would never emit
 *
 * A TABLE_MAP event carries DECIMAL precision and scale verbatim, so a peer
 * can declare a scale larger than the precision. The row parser has to size
 * such a field without reading outside its digit tables, whether or not the
 * column's value is decoded.
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "binlog_event_builder.h"
#include "mybinlog/event_types.h"
#include "mysql/binlog_event_parser.h"
#include "mysql/rows_parser.h"
#include "mysql/table_metadata.h"
#include "row_data_test_helpers.h"
#include "utils/error.h"

#ifdef USE_MYSQL

namespace {

using mygram::utils::ErrorCode;
using mygramdb::mysql::BinlogEventParser;
using mygramdb::mysql::ColumnType;
using mygramdb::mysql::ParseWriteRowsEvent;
using mygramdb::mysql::RetainedColumns;
using mygramdb::mysql::TableMetadata;
using mygramdb::mysql::test::BinlogEventBuilder;

constexpr uint64_t kTableId = 0x42;

/**
 * @brief Build a TABLE_MAP event for a table of INT plus one DECIMAL column.
 *
 * @param precision DECIMAL precision as declared on the wire
 * @param scale     DECIMAL scale as declared on the wire
 * @return Complete event bytes, header through checksum
 */
std::vector<uint8_t> BuildDecimalTableMap(uint8_t precision, uint8_t scale) {
  auto buf = BinlogEventBuilder::BuildHeader(mybinlog::EventType::kTableMapEvent);

  BinlogEventBuilder::AppendTableId(buf, kTableId);
  BinlogEventBuilder::AppendLittleEndian16(buf, 0);  // flags

  const std::string database_name = "testdb";
  buf.push_back(static_cast<uint8_t>(database_name.size()));
  buf.insert(buf.end(), database_name.begin(), database_name.end());
  buf.push_back(0);

  const std::string table_name = "prices";
  buf.push_back(static_cast<uint8_t>(table_name.size()));
  buf.insert(buf.end(), table_name.begin(), table_name.end());
  buf.push_back(0);

  BinlogEventBuilder::AppendPackedInt(buf, 2);  // column count
  buf.push_back(static_cast<uint8_t>(ColumnType::kLong));
  buf.push_back(static_cast<uint8_t>(ColumnType::kNewDecimal));

  // Only NEWDECIMAL carries metadata here: precision byte, then scale byte.
  BinlogEventBuilder::AppendPackedInt(buf, 2);
  buf.push_back(precision);
  buf.push_back(scale);

  buf.push_back(0x00);  // NULL bitmap: neither column is nullable

  BinlogEventBuilder::AppendLittleEndian32(buf, 0);  // checksum placeholder
  BinlogEventBuilder::FixEventSizeWithChecksum(buf);
  return buf;
}

/**
 * @brief Build a single-row WRITE_ROWS event for the table above.
 *
 * @param key          Value of the INT key column
 * @param decimal_body Raw bytes standing in for the DECIMAL field
 */
std::vector<uint8_t> BuildDecimalWriteRows(int32_t key, const std::vector<uint8_t>& decimal_body) {
  std::vector<uint8_t> row_data;
  row_data.push_back(0x00);  // NULL bitmap: both columns carry a value
  BinlogEventBuilder::AppendLittleEndian32(row_data, static_cast<uint32_t>(key));
  row_data.insert(row_data.end(), decimal_body.begin(), decimal_body.end());

  return BinlogEventBuilder::BuildWriteRowsV2(kTableId, /*flags=*/0, /*var_header_len=*/2, /*extra_data=*/{},
                                              /*column_count=*/2, /*columns_bitmap=*/{0x03}, row_data);
}

TEST(RowsParserDecimalMetadataTest, TableMapKeepsDeclaredPrecisionAndScale) {
  auto table_map = BuildDecimalTableMap(/*precision=*/1, /*scale=*/5);

  auto metadata = BinlogEventParser::ParseTableMapEvent(table_map.data(), table_map.size());

  ASSERT_TRUE(metadata.has_value());
  ASSERT_EQ(2U, metadata->columns.size());
  EXPECT_EQ(ColumnType::kNewDecimal, metadata->columns[1].type);
  EXPECT_EQ(static_cast<uint16_t>((1 << 8) | 5), metadata->columns[1].metadata);
}

TEST(RowsParserDecimalMetadataTest, ScaleAbovePrecisionIsRejectedWhenTheColumnIsNotDecoded) {
  auto table_map = BuildDecimalTableMap(/*precision=*/1, /*scale=*/5);
  auto metadata = BinlogEventParser::ParseTableMapEvent(table_map.data(), table_map.size());
  ASSERT_TRUE(metadata.has_value());

  auto event = BuildDecimalWriteRows(/*key=*/7, std::vector<uint8_t>(8, 0x80));

  // Retaining only the key column sizes the DECIMAL without decoding its
  // value; its metadata is still checked, because the size depends on it.
  RetainedColumns retained;
  retained.by_ordinal = {true, false};

  auto result = ParseWriteRowsEvent(event.data(), event.size(), &*metadata, "col_0", "",
                                    mybinlog::EventType::kWriteRowsEvent, &retained);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

TEST(RowsParserDecimalMetadataTest, ScaleAbovePrecisionIsRejectedWhenTheColumnIsDecoded) {
  auto table_map = BuildDecimalTableMap(/*precision=*/1, /*scale=*/5);
  auto metadata = BinlogEventParser::ParseTableMapEvent(table_map.data(), table_map.size());
  ASSERT_TRUE(metadata.has_value());

  auto event = BuildDecimalWriteRows(/*key=*/7, std::vector<uint8_t>(8, 0x80));

  auto result = ParseWriteRowsEvent(event.data(), event.size(), &*metadata, "col_0", "",
                                    mybinlog::EventType::kWriteRowsEvent, nullptr);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

TEST(RowsParserDecimalMetadataTest, PrecisionAboveTheProtocolMaximumIsRejected) {
  auto table_map = BuildDecimalTableMap(/*precision=*/200, /*scale=*/2);
  auto metadata = BinlogEventParser::ParseTableMapEvent(table_map.data(), table_map.size());
  ASSERT_TRUE(metadata.has_value());

  // 89 bytes is what the unchecked size rule asks for at this precision, so the
  // row is long enough to be consumed whole if the metadata is not validated.
  auto event = BuildDecimalWriteRows(/*key=*/7, std::vector<uint8_t>(89, 0x80));

  RetainedColumns retained;
  retained.by_ordinal = {true, false};

  auto result = ParseWriteRowsEvent(event.data(), event.size(), &*metadata, "col_0", "",
                                    mybinlog::EventType::kWriteRowsEvent, &retained);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

TEST(RowsParserDecimalMetadataTest, WellFormedDecimalStillParses) {
  // DECIMAL(10,2): four bytes for the eight integer digits plus one byte for
  // the two fractional digits.
  auto table_map = BuildDecimalTableMap(/*precision=*/10, /*scale=*/2);
  auto metadata = BinlogEventParser::ParseTableMapEvent(table_map.data(), table_map.size());
  ASSERT_TRUE(metadata.has_value());

  // 1234.56 encoded with the sign bit set on the leading byte.
  const std::vector<uint8_t> decimal_body = {0x80, 0x00, 0x04, 0xD2, 0x38};
  auto event = BuildDecimalWriteRows(/*key=*/7, decimal_body);

  auto result = ParseWriteRowsEvent(event.data(), event.size(), &*metadata, "col_0", "",
                                    mybinlog::EventType::kWriteRowsEvent, nullptr);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1U, result->size());
  EXPECT_EQ("7", result->front().primary_key);
  EXPECT_EQ("1234.56", ColumnText(result->front(), "col_1"));
}

TEST(RowsParserDecimalMetadataTest, MariaDbScaleAboveThirtyKeepsTheRowStreamAligned) {
  // MariaDB allows DECIMAL(50,35): 15 integer digits take 7 bytes, 35 fractional digits take 16.
  auto table_map = BuildDecimalTableMap(/*precision=*/50, /*scale=*/35);
  auto metadata = BinlogEventParser::ParseTableMapEvent(table_map.data(), table_map.size());
  ASSERT_TRUE(metadata.has_value());

  std::vector<uint8_t> decimal_body(23, 0x00);
  decimal_body[0] = 0x80;  // positive zero
  auto event = BuildDecimalWriteRows(/*key=*/7, decimal_body);

  for (const bool decode_decimal : {false, true}) {
    RetainedColumns retained;
    retained.by_ordinal = {true, decode_decimal};
    auto result = ParseWriteRowsEvent(event.data(), event.size(), &*metadata, "col_0", "",
                                      mybinlog::EventType::kWriteRowsEvent, &retained);

    ASSERT_TRUE(result.has_value()) << result.error().message();
    ASSERT_EQ(1U, result->size());
    EXPECT_EQ("7", result->front().primary_key);
  }
}

TEST(RowsParserDecimalMetadataTest, ScaleAboveThirtyEightIsStillRejected) {
  auto table_map = BuildDecimalTableMap(/*precision=*/60, /*scale=*/39);
  auto metadata = BinlogEventParser::ParseTableMapEvent(table_map.data(), table_map.size());
  ASSERT_TRUE(metadata.has_value());

  auto event = BuildDecimalWriteRows(/*key=*/7, std::vector<uint8_t>(30, 0x80));

  auto result = ParseWriteRowsEvent(event.data(), event.size(), &*metadata, "col_0", "",
                                    mybinlog::EventType::kWriteRowsEvent, nullptr);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

}  // namespace

#endif  // USE_MYSQL
