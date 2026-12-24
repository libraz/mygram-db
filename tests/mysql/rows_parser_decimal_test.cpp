/**
 * @file rows_parser_decimal_test.cpp
 * @brief Unit tests for the DECIMAL columns of a ROWS event
 */

#include <string>
#include <vector>

#include "mysql/rows_parser_internal.h"
#include "rows_parser_test_fixture.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;

// =============================================================================
// DECIMAL Type Precision
// =============================================================================

/**
 * @brief Helper to create DECIMAL binary representation in MySQL format
 *
 * MySQL DECIMAL binary format:
 * - Sign bit is stored in MSB of first byte (0x80)
 * - For positive: XOR first byte with 0x80 (sets the bit)
 * - For negative: XOR all bytes with 0xFF, then XOR first byte with 0x80 (clears it)
 *
 * @param value The decimal value as string (e.g., "123.45", "-999.99")
 * @param precision Total number of digits
 * @param scale Number of digits after decimal point
 * @return Binary representation
 */
inline std::vector<unsigned char> EncodeDecimalValue(const std::string& value, uint8_t precision, uint8_t scale) {
  // Parse sign and digits
  bool is_negative = !value.empty() && value[0] == '-';
  std::string abs_value = is_negative ? value.substr(1) : value;

  // Remove decimal point and get integer/fractional parts
  size_t dot_pos = abs_value.find('.');
  std::string int_part, frac_part;
  if (dot_pos != std::string::npos) {
    int_part = abs_value.substr(0, dot_pos);
    frac_part = abs_value.substr(dot_pos + 1);
  } else {
    int_part = abs_value;
    frac_part = "";
  }

  // Pad/truncate to correct precision
  int intg = precision - scale;
  while (int_part.length() < static_cast<size_t>(intg))
    int_part = "0" + int_part;
  while (frac_part.length() < scale)
    frac_part += "0";

  static const int dig2bytes[10] = {0, 1, 1, 2, 2, 3, 3, 4, 4, 4};

  int intg0 = intg / 9;
  int intg_rem = intg % 9;
  int frac0 = scale / 9;
  int frac_rem = scale % 9;

  std::vector<unsigned char> result;

  // Encode integer remainder (leading digits)
  if (intg_rem > 0) {
    int32_t val = std::stoi(int_part.substr(0, intg_rem));
    int bytes = dig2bytes[intg_rem];
    for (int i = bytes - 1; i >= 0; i--) {
      result.push_back((val >> (i * 8)) & 0xFF);
    }
    int_part = int_part.substr(intg_rem);
  }

  // Encode full 9-digit groups in integer part
  for (int i = 0; i < intg0; i++) {
    int32_t val = std::stoi(int_part.substr(i * 9, 9));
    for (int j = 3; j >= 0; j--) {
      result.push_back((val >> (j * 8)) & 0xFF);
    }
  }

  // Encode full 9-digit groups in fractional part
  for (int i = 0; i < frac0; i++) {
    int32_t val = std::stoi(frac_part.substr(i * 9, 9));
    for (int j = 3; j >= 0; j--) {
      result.push_back((val >> (j * 8)) & 0xFF);
    }
  }

  // Encode fractional remainder
  if (frac_rem > 0) {
    int32_t val = std::stoi(frac_part.substr(frac0 * 9, frac_rem));
    int bytes = dig2bytes[frac_rem];
    for (int i = bytes - 1; i >= 0; i--) {
      result.push_back((val >> (i * 8)) & 0xFF);
    }
  }

  // Apply sign encoding: XOR with 0x80 for first byte, XOR all with 0xFF if negative
  if (is_negative) {
    for (auto& b : result) {
      b ^= 0xFF;
    }
  }
  if (!result.empty()) {
    result[0] ^= 0x80;  // Toggle sign bit
  }

  return result;
}

/**
 * @test DECIMAL positive integer value
 */
TEST_F(RowsParserTest, DecimalPositiveInteger) {
  TableMetadata table_meta;
  table_meta.table_id = 500;
  table_meta.database_name = "test_db";
  table_meta.table_name = "decimal_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_decimal;
  col_decimal.type = ColumnType::kNewDecimal;
  col_decimal.name = "amount";
  // DECIMAL(5,0): precision=5, scale=0, metadata = (5 << 8) | 0 = 1280
  col_decimal.metadata = (5 << 8) | 0;
  table_meta.columns.push_back(col_decimal);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // DECIMAL(5,0) value = 12345
  auto decimal_bytes = EncodeDecimalValue("12345", 5, 0);
  row_data.insert(row_data.end(), decimal_bytes.begin(), decimal_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string decimal_value = ColumnText(result->front(), "amount");
  EXPECT_EQ("12345", decimal_value) << "DECIMAL positive integer should be parsed correctly";
}

/**
 * @test DECIMAL negative integer value
 */
TEST_F(RowsParserTest, DecimalNegativeInteger) {
  TableMetadata table_meta;
  table_meta.table_id = 501;
  table_meta.database_name = "test_db";
  table_meta.table_name = "decimal_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_decimal;
  col_decimal.type = ColumnType::kNewDecimal;
  col_decimal.name = "amount";
  col_decimal.metadata = (5 << 8) | 0;  // DECIMAL(5,0)
  table_meta.columns.push_back(col_decimal);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // DECIMAL(5,0) value = -12345
  auto decimal_bytes = EncodeDecimalValue("-12345", 5, 0);
  row_data.insert(row_data.end(), decimal_bytes.begin(), decimal_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string decimal_value = ColumnText(result->front(), "amount");
  EXPECT_EQ("-12345", decimal_value) << "DECIMAL negative integer should be parsed correctly";
}

/**
 * @test DECIMAL with fractional part
 */
TEST_F(RowsParserTest, DecimalWithFraction) {
  TableMetadata table_meta;
  table_meta.table_id = 502;
  table_meta.database_name = "test_db";
  table_meta.table_name = "decimal_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_decimal;
  col_decimal.type = ColumnType::kNewDecimal;
  col_decimal.name = "price";
  col_decimal.metadata = (10 << 8) | 2;  // DECIMAL(10,2)
  table_meta.columns.push_back(col_decimal);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // DECIMAL(10,2) value = 12345678.90
  auto decimal_bytes = EncodeDecimalValue("12345678.90", 10, 2);
  row_data.insert(row_data.end(), decimal_bytes.begin(), decimal_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string decimal_value = ColumnText(result->front(), "price");
  EXPECT_EQ("12345678.90", decimal_value) << "DECIMAL with fraction should be parsed correctly";
}

TEST_F(RowsParserTest, DecimalLeadingZeroPartialGroupMatchesSnapshotText) {
  const struct {
    const char* value;
    uint8_t precision;
    uint8_t scale;
  } cases[] = {
      {"1234.56", 15, 2},
      {"1234", 10, 0},
      {"0.00", 15, 2},
  };

  for (const auto& test_case : cases) {
    auto encoded = EncodeDecimalValue(test_case.value, test_case.precision, test_case.scale);
    auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kNewDecimal), encoded.data(),
                                               static_cast<uint16_t>((test_case.precision << 8) | test_case.scale),
                                               false, encoded.data() + encoded.size(), false);
    ASSERT_TRUE(decoded.has_value()) << test_case.value;
    EXPECT_EQ(*decoded, test_case.value) << test_case.value;
  }
}

TEST_F(RowsParserTest, DecimalRejectsOutOfRangeMetadata) {
  const unsigned char data[] = {0x80};

  auto zero_precision =
      internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kNewDecimal), data, 0, false, data + sizeof(data));
  auto excessive_precision = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kNewDecimal), data,
                                                         static_cast<uint16_t>(66U << 8U), false, data + sizeof(data));
  auto excessive_scale =
      internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kNewDecimal), data,
                                  static_cast<uint16_t>((40U << 8U) | 39U), false, data + sizeof(data));

  ASSERT_FALSE(zero_precision.has_value());
  ASSERT_FALSE(excessive_precision.has_value());
  ASSERT_FALSE(excessive_scale.has_value());
  EXPECT_EQ(zero_precision.error().code(), mygram::utils::ErrorCode::kMySQLInvalidMetadata);
  EXPECT_EQ(excessive_precision.error().code(), mygram::utils::ErrorCode::kMySQLInvalidMetadata);
  EXPECT_EQ(excessive_scale.error().code(), mygram::utils::ErrorCode::kMySQLInvalidMetadata);
}

/**
 * @test A digit group above 10^digits - 1 is a decoding error, not a rendered value
 */
TEST_F(RowsParserTest, DecimalRejectsOutOfRangeDigitGroup) {
  const struct {
    const char* label;
    std::vector<unsigned char> bytes;
    uint8_t precision;
    uint8_t scale;
  } cases[] = {
      // DECIMAL(9,0): one full group holding 1000000000.
      {"full group 10^9", {0xBB, 0x9A, 0xCA, 0x00}, 9, 0},
      // DECIMAL(18,0): second group 0xFFFFFFFF, past INT32_MAX once shifted.
      {"second group all ones", {0x80, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF}, 18, 0},
      // DECIMAL(3,2): one-digit integer remainder holding 10.
      {"integer remainder 10", {0x8A, 0x00}, 3, 2},
      // DECIMAL(3,2): two-digit fractional remainder holding 100.
      {"fraction remainder 100", {0x80, 0x64}, 3, 2},
  };

  for (const auto& test_case : cases) {
    auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kNewDecimal), test_case.bytes.data(),
                                               static_cast<uint16_t>((test_case.precision << 8) | test_case.scale),
                                               false, test_case.bytes.data() + test_case.bytes.size(), false);
    ASSERT_FALSE(decoded.has_value()) << test_case.label << " decoded as " << *decoded;
    EXPECT_EQ(decoded.error().code(), mygram::utils::ErrorCode::kMySQLInvalidMetadata) << test_case.label;
  }

  // The largest in-range groups still decode.
  const std::vector<unsigned char> max_groups = {0x89, 0x63};
  auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kNewDecimal), max_groups.data(),
                                             static_cast<uint16_t>((3U << 8U) | 2U), false,
                                             max_groups.data() + max_groups.size(), false);
  ASSERT_TRUE(decoded.has_value());
  EXPECT_EQ(*decoded, "9.99");
}

/**
 * @test DECIMAL negative with fractional part
 */
TEST_F(RowsParserTest, DecimalNegativeWithFraction) {
  TableMetadata table_meta;
  table_meta.table_id = 503;
  table_meta.database_name = "test_db";
  table_meta.table_name = "decimal_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_decimal;
  col_decimal.type = ColumnType::kNewDecimal;
  col_decimal.name = "balance";
  col_decimal.metadata = (10 << 8) | 2;  // DECIMAL(10,2)
  table_meta.columns.push_back(col_decimal);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // DECIMAL(10,2) value = -99999.99
  auto decimal_bytes = EncodeDecimalValue("-99999.99", 10, 2);
  row_data.insert(row_data.end(), decimal_bytes.begin(), decimal_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string decimal_value = ColumnText(result->front(), "balance");
  EXPECT_EQ("-99999.99", decimal_value) << "DECIMAL negative with fraction should be parsed correctly";
}

/**
 * @test DECIMAL zero value
 */
TEST_F(RowsParserTest, DecimalZero) {
  TableMetadata table_meta;
  table_meta.table_id = 504;
  table_meta.database_name = "test_db";
  table_meta.table_name = "decimal_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_decimal;
  col_decimal.type = ColumnType::kNewDecimal;
  col_decimal.name = "amount";
  col_decimal.metadata = (5 << 8) | 2;  // DECIMAL(5,2)
  table_meta.columns.push_back(col_decimal);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // DECIMAL(5,2) value = 0.00
  auto decimal_bytes = EncodeDecimalValue("0.00", 5, 2);
  row_data.insert(row_data.end(), decimal_bytes.begin(), decimal_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string decimal_value = ColumnText(result->front(), "amount");
  // Zero should be parsed as "0" or "0.00"
  EXPECT_TRUE(decimal_value == "0" || decimal_value == "0.00")
      << "DECIMAL zero should be parsed correctly, got: " << decimal_value;
}

/**
 * @test DECIMAL small value (less than 1)
 */
TEST_F(RowsParserTest, DecimalSmallValue) {
  TableMetadata table_meta;
  table_meta.table_id = 505;
  table_meta.database_name = "test_db";
  table_meta.table_name = "decimal_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_decimal;
  col_decimal.type = ColumnType::kNewDecimal;
  col_decimal.name = "rate";
  col_decimal.metadata = (5 << 8) | 4;  // DECIMAL(5,4)
  table_meta.columns.push_back(col_decimal);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // DECIMAL(5,4) value = 0.1234
  auto decimal_bytes = EncodeDecimalValue("0.1234", 5, 4);
  row_data.insert(row_data.end(), decimal_bytes.begin(), decimal_bytes.end());

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  std::string decimal_value = ColumnText(result->front(), "rate");
  EXPECT_EQ("0.1234", decimal_value) << "DECIMAL small value should be parsed correctly";
}

#endif  // USE_MYSQL
