/**
 * @file rows_parser_numeric_test.cpp
 * @brief Unit tests for the YEAR, BIT, floating-point and integer columns of a ROWS event
 */

#include <string>
#include <vector>

#include "mysql/rows_parser_internal.h"
#include "mysql/value_canonicalizer.h"
#include "rows_parser_test_fixture.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;

// =============================================================================
// Missing Column Type Handlers: YEAR, BIT, FLOAT, DOUBLE
// =============================================================================

/**
 * @test YEAR type should be parsed correctly
 *
 * MySQL YEAR type is stored as 1 byte: (year - 1900)
 * So 2024 is stored as 124 (2024-1900)
 */
TEST_F(RowsParserTest, YearTypeParsing) {
  TableMetadata table_meta;
  table_meta.table_id = 302;
  table_meta.database_name = "test_db";
  table_meta.table_name = "year_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_year;
  col_year.type = ColumnType::kYear;
  col_year.name = "birth_year";
  col_year.metadata = 0;
  table_meta.columns.push_back(col_year);

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // YEAR=2024 (stored as 124 = 2024-1900)
  row_data.push_back(124);

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("1", row.primary_key);

  // Should return "2024" (not "[UNSUPPORTED_TYPE:13]")
  std::string year_value = ColumnText(row, "birth_year");
  EXPECT_NE("[UNSUPPORTED_TYPE:13]", year_value);
  EXPECT_EQ("2024", year_value);
}

/**
 * @test YEAR=1901 (minimum valid year)
 */
TEST_F(RowsParserTest, YearMinValue) {
  TableMetadata table_meta;
  table_meta.table_id = 303;
  table_meta.database_name = "test_db";
  table_meta.table_name = "year_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_year;
  col_year.type = ColumnType::kYear;
  col_year.name = "year_col";
  col_year.metadata = 0;
  table_meta.columns.push_back(col_year);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // YEAR=1901 (stored as 1)
  row_data.push_back(1);

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("1901", ColumnText(result->front(), "year_col"));
}

/**
 * @test YEAR=2155 (maximum valid year)
 */
TEST_F(RowsParserTest, YearMaxValue) {
  TableMetadata table_meta;
  table_meta.table_id = 304;
  table_meta.database_name = "test_db";
  table_meta.table_name = "year_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_year;
  col_year.type = ColumnType::kYear;
  col_year.name = "year_col";
  col_year.metadata = 0;
  table_meta.columns.push_back(col_year);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // YEAR=2155 (stored as 255 = 2155-1900)
  row_data.push_back(255);

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2155", ColumnText(result->front(), "year_col"));
}

/**
 * @test YEAR=0 (zero value - special case)
 */
TEST_F(RowsParserTest, YearZeroValue) {
  TableMetadata table_meta;
  table_meta.table_id = 305;
  table_meta.database_name = "test_db";
  table_meta.table_name = "year_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_year;
  col_year.type = ColumnType::kYear;
  col_year.name = "year_col";
  col_year.metadata = 0;
  table_meta.columns.push_back(col_year);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // YEAR=0 (special value indicating zero/invalid)
  row_data.push_back(0);

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  // 0 is a special value in MySQL YEAR type representing 0000
  EXPECT_EQ("0000", ColumnText(result->front(), "year_col"));
}

/**
 * @test FLOAT type should be parsed correctly
 */
TEST_F(RowsParserTest, FloatTypeParsing) {
  TableMetadata table_meta;
  table_meta.table_id = 306;
  table_meta.database_name = "test_db";
  table_meta.table_name = "float_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_float;
  col_float.type = ColumnType::kFloat;
  col_float.name = "price";
  col_float.metadata = 0;
  table_meta.columns.push_back(col_float);

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // FLOAT=3.14
  auto float_bytes = EncodeFloat(3.14f);
  row_data.insert(row_data.end(), float_bytes.begin(), float_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("1", row.primary_key);

  // Should return a float string (not "[UNSUPPORTED_TYPE:4]")
  std::string float_value = ColumnText(row, "price");
  EXPECT_NE("[UNSUPPORTED_TYPE:4]", float_value);

  // Parse and check value is approximately 3.14
  double parsed = std::stod(float_value);
  EXPECT_NEAR(3.14, parsed, 0.01);
}

TEST_F(RowsParserTest, FloatTypeUsesRoundTripPrecision) {
  const float value = 123456.789f;
  auto bytes = EncodeFloat(value);

  auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kFloat), bytes.data(), 0, false,
                                             bytes.data() + bytes.size());

  ASSERT_TRUE(decoded.has_value()) << decoded.error().message();
  EXPECT_NE(*decoded, std::to_string(value));
  EXPECT_FLOAT_EQ(std::stof(*decoded), value);
}

TEST_F(RowsParserTest, FloatBinlogValueMatchesCanonicalSnapshotText) {
  const float value = 3.14f;
  const auto bytes = EncodeFloat(value);
  const auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kFloat), bytes.data(), 0, false,
                                                   bytes.data() + bytes.size());

  ASSERT_TRUE(decoded.has_value()) << decoded.error().message();
  EXPECT_EQ(*decoded, CanonicalizeColumnValue("3.14", mygramdb::mysql::CanonicalValueKind::kFloat));
}

/**
 * @test DOUBLE type should be parsed correctly
 */
TEST_F(RowsParserTest, DoubleTypeParsing) {
  TableMetadata table_meta;
  table_meta.table_id = 307;
  table_meta.database_name = "test_db";
  table_meta.table_name = "double_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_double;
  col_double.type = ColumnType::kDouble;
  col_double.name = "price";
  col_double.metadata = 0;
  table_meta.columns.push_back(col_double);

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // DOUBLE=3.14159265359
  auto double_bytes = EncodeDouble(3.14159265359);
  row_data.insert(row_data.end(), double_bytes.begin(), double_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("1", row.primary_key);

  // Should return a double string (not "[UNSUPPORTED_TYPE:5]")
  std::string double_value = ColumnText(row, "price");
  EXPECT_NE("[UNSUPPORTED_TYPE:5]", double_value);

  // Parse and check value is approximately 3.14159265359
  double parsed = std::stod(double_value);
  EXPECT_NEAR(3.14159265359, parsed, 0.00001);
}

TEST_F(RowsParserTest, DoubleTypeUsesRoundTripPrecision) {
  const double value = 0.12345678901234566;
  auto bytes = EncodeDouble(value);

  auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kDouble), bytes.data(), 0, false,
                                             bytes.data() + bytes.size());

  ASSERT_TRUE(decoded.has_value()) << decoded.error().message();
  EXPECT_NE(*decoded, std::to_string(value));
  EXPECT_DOUBLE_EQ(std::stod(*decoded), value);
}

TEST_F(RowsParserTest, DoubleBinlogValueMatchesCanonicalSnapshotText) {
  const double value = 0.12345678901234566;
  const auto bytes = EncodeDouble(value);
  const auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kDouble), bytes.data(), 0, false,
                                                   bytes.data() + bytes.size());

  ASSERT_TRUE(decoded.has_value()) << decoded.error().message();
  EXPECT_EQ(*decoded, CanonicalizeColumnValue("0.12345678901234566", mygramdb::mysql::CanonicalValueKind::kDouble));
}

/**
 * @test FLOAT with special values (zero, negative, very large)
 */
TEST_F(RowsParserTest, FloatSpecialValues) {
  TableMetadata table_meta;
  table_meta.table_id = 308;
  table_meta.database_name = "test_db";
  table_meta.table_name = "float_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_float;
  col_float.type = ColumnType::kFloat;
  col_float.name = "val";
  col_float.metadata = 0;
  table_meta.columns.push_back(col_float);

  // Test zero
  {
    std::vector<unsigned char> row_data;
    auto id_bytes = EncodeInt32(1);
    row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());
    auto float_bytes = EncodeFloat(0.0f);
    row_data.insert(row_data.end(), float_bytes.begin(), float_bytes.end());

    std::vector<unsigned char> null_bitmap = {0x00};
    auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
    auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "",
                                      mybinlog::EventType::kWriteRowsEventV1);

    ASSERT_TRUE(result.has_value());
    double parsed = std::stod(ColumnText(result->front(), "val"));
    EXPECT_NEAR(0.0, parsed, 0.0001);
  }

  // Test negative
  {
    std::vector<unsigned char> row_data;
    auto id_bytes = EncodeInt32(2);
    row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());
    auto float_bytes = EncodeFloat(-123.456f);
    row_data.insert(row_data.end(), float_bytes.begin(), float_bytes.end());

    std::vector<unsigned char> null_bitmap = {0x00};
    auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
    auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "",
                                      mybinlog::EventType::kWriteRowsEventV1);

    ASSERT_TRUE(result.has_value());
    double parsed = std::stod(ColumnText(result->front(), "val"));
    EXPECT_NEAR(-123.456, parsed, 0.01);
  }
}

/**
 * @test BIT type should be parsed correctly
 *
 * MySQL BIT(n) is stored as (bytes, bits) where:
 * - bytes = n / 8
 * - bits = n % 8
 * metadata = (bytes << 8) | bits
 */
TEST_F(RowsParserTest, BitTypeParsing) {
  TableMetadata table_meta;
  table_meta.table_id = 309;
  table_meta.database_name = "test_db";
  table_meta.table_name = "bit_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_bit;
  col_bit.type = ColumnType::kBit;
  col_bit.name = "flags";
  // BIT(8) = 1 byte, 0 extra bits -> metadata = (1 << 8) | 0 = 256
  // But actually for BIT(8), it's stored as (0 << 8) | 8 = 8 bytes=0, bits=8
  // After checking MySQL docs: metadata = (bytes << 8) | bits
  // For BIT(8): bytes=1, bits=0 -> metadata = (1 << 8) | 0 = 256
  col_bit.metadata = (1 << 8) | 0;  // BIT(8): 1 full byte
  table_meta.columns.push_back(col_bit);

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // BIT(8) = 0b10101010 = 170
  row_data.push_back(0b10101010);

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("1", row.primary_key);

  // Should return the numeric value (not "[UNSUPPORTED_TYPE:16]")
  std::string bit_value = ColumnText(row, "flags");
  EXPECT_NE("[UNSUPPORTED_TYPE:16]", bit_value);
  EXPECT_EQ("170", bit_value);  // 0b10101010 = 170
}

/**
 * @test BIT with multiple bytes
 */
TEST_F(RowsParserTest, BitMultipleBytes) {
  TableMetadata table_meta;
  table_meta.table_id = 310;
  table_meta.database_name = "test_db";
  table_meta.table_name = "bit_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_bit;
  col_bit.type = ColumnType::kBit;
  col_bit.name = "flags";
  // BIT(16): 2 bytes, 0 extra bits -> metadata = (2 << 8) | 0 = 512
  col_bit.metadata = (2 << 8) | 0;
  table_meta.columns.push_back(col_bit);

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // BIT(16) = 0x1234 = 4660
  row_data.push_back(0x12);
  row_data.push_back(0x34);

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string bit_value = ColumnText(result->front(), "flags");
  EXPECT_NE("[UNSUPPORTED_TYPE:16]", bit_value);
  // The value should be the numeric representation
  // 0x1234 = 4660 (big-endian)
  EXPECT_EQ("4660", bit_value);
}

/**
 * @test BIT with partial byte (e.g., BIT(5))
 */
TEST_F(RowsParserTest, BitPartialByte) {
  TableMetadata table_meta;
  table_meta.table_id = 311;
  table_meta.database_name = "test_db";
  table_meta.table_name = "bit_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_bit;
  col_bit.type = ColumnType::kBit;
  col_bit.name = "flags";
  // BIT(5): 0 bytes, 5 extra bits -> metadata = (0 << 8) | 5 = 5
  // This means 1 byte total (0 full bytes + 5 bits requires 1 byte)
  col_bit.metadata = (0 << 8) | 5;
  table_meta.columns.push_back(col_bit);

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // BIT(5) = 0b10101 = 21
  row_data.push_back(0b10101);

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string bit_value = ColumnText(result->front(), "flags");
  EXPECT_NE("[UNSUPPORTED_TYPE:16]", bit_value);
  EXPECT_EQ("21", bit_value);  // 0b10101 = 21
}

// =============================================================================
// Unsigned Integer Overflow
// =============================================================================

/**
 * @test UNSIGNED INT column should preserve large positive values
 *
 * An UNSIGNED INT can hold values 0-4294967295, but casting to int32_t
 * causes overflow for values > 2147483647.
 */
TEST_F(RowsParserTest, UnsignedIntLargeValue) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.is_unsigned = true;  // UNSIGNED INT
  table_meta.columns.push_back(col_id);

  // Encode UNSIGNED INT value 4000000000 (> INT_MAX)
  uint32_t unsigned_val = 4000000000U;
  std::vector<unsigned char> row_data = {
      static_cast<unsigned char>(unsigned_val & 0xFF), static_cast<unsigned char>((unsigned_val >> 8) & 0xFF),
      static_cast<unsigned char>((unsigned_val >> 16) & 0xFF), static_cast<unsigned char>((unsigned_val >> 24) & 0xFF)};

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  // Before fix, this would be "-294967296" (overflow to negative)
  // After fix, this should be "4000000000"
  EXPECT_EQ("4000000000", ColumnText(result->front(), "id")) << "UNSIGNED INT should preserve large positive values";
}

/**
 * @test UNSIGNED TINYINT should handle values 128-255
 *
 * UNSIGNED TINYINT range is 0-255, but SIGNED TINYINT is -128 to 127.
 * Value 200 would become -56 if incorrectly cast to int8_t.
 */
TEST_F(RowsParserTest, UnsignedTinyIntLargeValue) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kTiny;
  col_id.name = "id";
  col_id.is_unsigned = true;  // UNSIGNED TINYINT
  table_meta.columns.push_back(col_id);

  // Encode UNSIGNED TINYINT value 200 (> 127)
  std::vector<unsigned char> row_data = {200};

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  // Before fix, this would be "-56" (overflow to negative)
  // After fix, this should be "200"
  EXPECT_EQ("200", ColumnText(result->front(), "id")) << "UNSIGNED TINYINT should preserve values 128-255";
}

/**
 * @test UNSIGNED SMALLINT should handle values 32768-65535
 *
 * UNSIGNED SMALLINT range is 0-65535, but SIGNED SMALLINT is -32768 to 32767.
 */
TEST_F(RowsParserTest, UnsignedSmallIntLargeValue) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kShort;
  col_id.name = "id";
  col_id.is_unsigned = true;  // UNSIGNED SMALLINT
  table_meta.columns.push_back(col_id);

  // Encode UNSIGNED SMALLINT value 50000 (> 32767)
  uint16_t unsigned_val = 50000U;
  std::vector<unsigned char> row_data = {static_cast<unsigned char>(unsigned_val & 0xFF),
                                         static_cast<unsigned char>((unsigned_val >> 8) & 0xFF)};

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  // Before fix, this would be "-15536" (overflow to negative)
  // After fix, this should be "50000"
  EXPECT_EQ("50000", ColumnText(result->front(), "id")) << "UNSIGNED SMALLINT should preserve values 32768-65535";
}

/**
 * @test UNSIGNED BIGINT should handle values > INT64_MAX
 */
TEST_F(RowsParserTest, UnsignedBigIntLargeValue) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLongLong;
  col_id.name = "id";
  col_id.is_unsigned = true;  // UNSIGNED BIGINT
  table_meta.columns.push_back(col_id);

  // Encode UNSIGNED BIGINT value 10000000000000000000 (> INT64_MAX)
  uint64_t unsigned_val = 10000000000000000000ULL;
  std::vector<unsigned char> row_data;
  for (int i = 0; i < 8; i++) {
    row_data.push_back(static_cast<unsigned char>((unsigned_val >> (i * 8)) & 0xFF));
  }

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  // Before fix, this would be negative (overflow)
  // After fix, this should be "10000000000000000000"
  EXPECT_EQ("10000000000000000000", ColumnText(result->front(), "id"))
      << "UNSIGNED BIGINT should preserve values > INT64_MAX";
}

/**
 * @test Signed integers should still work correctly
 *
 * Ensure that fixing unsigned doesn't break signed integer handling.
 */
TEST_F(RowsParserTest, SignedIntNegativeValue) {
  TableMetadata table_meta;
  table_meta.table_id = 1;
  table_meta.database_name = "test";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.is_unsigned = false;  // SIGNED INT (default)
  table_meta.columns.push_back(col_id);

  // Encode SIGNED INT value -1000
  int32_t signed_val = -1000;
  std::vector<unsigned char> row_data = {
      static_cast<unsigned char>(signed_val & 0xFF), static_cast<unsigned char>((signed_val >> 8) & 0xFF),
      static_cast<unsigned char>((signed_val >> 16) & 0xFF), static_cast<unsigned char>((signed_val >> 24) & 0xFF)};

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  // Should correctly show negative value
  EXPECT_EQ("-1000", ColumnText(result->front(), "id")) << "SIGNED INT should still handle negative values correctly";
}

#endif  // USE_MYSQL
