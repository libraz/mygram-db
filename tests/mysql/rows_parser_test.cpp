/**
 * @file rows_parser_test.cpp
 * @brief Unit tests for MySQL ROWS event parser
 */

#include "mysql/rows_parser.h"

#include <limits>
#include <vector>

#include "mysql/rows_parser_internal.h"
#include "mysql/text_materializer.h"
#include "mysql/value_canonicalizer.h"
#include "rows_parser_test_fixture.h"
#include "utils/string_utils.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;

TEST_F(RowsParserTest, ParseSimpleIntRow) {
  // Create table metadata
  TableMetadata table_meta;
  table_meta.table_id = 100;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_value;
  col_value.type = ColumnType::kLong;
  col_value.name = "value";
  col_value.metadata = 0;
  table_meta.columns.push_back(col_value);

  // Create event with one row: id=123, value=456
  std::vector<std::vector<std::string>> rows = {{"123", "456"}};
  auto buffer = CreateWriteRowsEvent(table_meta, rows);

  // Parse the event
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("123", row.primary_key);
  EXPECT_EQ("123", ColumnText(row, "id"));
  EXPECT_EQ("456", ColumnText(row, "value"));
}

TEST_F(RowsParserTest, ParseVarcharRow) {
  // Create table metadata
  TableMetadata table_meta;
  table_meta.table_id = 101;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_name;
  col_name.type = ColumnType::kVarchar;
  col_name.name = "name";
  col_name.metadata = 255;  // max length 255 (1 byte length prefix)
  table_meta.columns.push_back(col_name);

  // Create event with one row: id=1, name="test"
  std::vector<std::vector<std::string>> rows = {{"1", "test"}};
  auto buffer = CreateWriteRowsEvent(table_meta, rows);

  // Parse the event
  auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "name",
                                    mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("1", row.primary_key);
  EXPECT_EQ("test", row.text);
  EXPECT_EQ("test", ColumnText(row, "name"));
}

TEST_F(RowsParserTest, EmptyStringPrimaryKeyIsPresentAndNotNull) {
  TableMetadata table_meta;
  table_meta.table_id = 101;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kVarchar;
  col_id.name = "id";
  col_id.metadata = 255;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_content;
  col_content.type = ColumnType::kVarchar;
  col_content.name = "content";
  col_content.metadata = 255;
  table_meta.columns.push_back(col_content);

  auto buffer = CreateWriteRowsEvent(table_meta, {{"", "empty primary key document"}});
  auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "content",
                                    mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(result->size(), 1U);
  EXPECT_EQ(result->front().primary_key, "");
  EXPECT_TRUE(result->front().primary_key_present);
  EXPECT_FALSE(result->front().primary_key_null);
}

TEST_F(RowsParserTest, ParseTextRow) {
  // Create table metadata
  TableMetadata table_meta;
  table_meta.table_id = 102;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLongLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_content;
  col_content.type = ColumnType::kBlob;  // TEXT is stored as BLOB
  col_content.name = "content";
  col_content.metadata = 2;  // 2 byte length prefix (TEXT)
  table_meta.columns.push_back(col_content);

  // Create event with one row: id=100, content="Hello, World!"
  std::vector<std::vector<std::string>> rows = {{"100", "Hello, World!"}};
  auto buffer = CreateWriteRowsEvent(table_meta, rows);

  // Parse the event
  auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "content",
                                    mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("100", row.primary_key);
  EXPECT_EQ("Hello, World!", row.text);
  EXPECT_EQ("Hello, World!", ColumnText(row, "content"));
  EXPECT_EQ(row.FindColumnValue("content"), &row.text);
  EXPECT_TRUE(row.column_values[1].empty()) << "The text column must not be duplicated in column_values";
}

TEST_F(RowsParserTest, ParseMultipleRows) {
  // Create table metadata
  TableMetadata table_meta;
  table_meta.table_id = 103;
  table_meta.database_name = "test_db";
  table_meta.table_name = "test_table";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_name;
  col_name.type = ColumnType::kVarchar;
  col_name.name = "name";
  col_name.metadata = 100;
  table_meta.columns.push_back(col_name);

  // Create event with three rows
  std::vector<std::vector<std::string>> rows = {{"1", "Alice"}, {"2", "Bob"}, {"3", "Charlie"}};
  auto buffer = CreateWriteRowsEvent(table_meta, rows);

  // Parse the event
  auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "name",
                                    mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(3, result->size());

  EXPECT_EQ("1", (*result)[0].primary_key);
  EXPECT_EQ("Alice", (*result)[0].text);

  EXPECT_EQ("2", (*result)[1].primary_key);
  EXPECT_EQ("Bob", (*result)[1].text);

  EXPECT_EQ("3", (*result)[2].primary_key);
  EXPECT_EQ("Charlie", (*result)[2].text);
}

TEST_F(RowsParserTest, ParseInvalidBuffer) {
  TableMetadata table_meta;
  table_meta.table_id = 104;
  table_meta.columns.resize(2);

  // Parse with nullptr buffer
  auto result1 = ParseWriteRowsEvent(nullptr, 100, &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);
  EXPECT_FALSE(result1.has_value());

  // Parse with nullptr table_meta
  unsigned char dummy_buffer[100] = {0};
  auto result2 = ParseWriteRowsEvent(dummy_buffer, 100, nullptr, "id", "", mybinlog::EventType::kWriteRowsEventV1);
  EXPECT_FALSE(result2.has_value());

  // Parse with too short buffer (less than post-header)
  auto result3 = ParseWriteRowsEvent(dummy_buffer, 10, &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);
  EXPECT_FALSE(result3.has_value());
}

// Test ExtractFilters function
TEST_F(RowsParserTest, ExtractFiltersBasic) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.columns["status"] = "1";
  row_data.columns["category"] = "tech";
  row_data.columns["count"] = "42";

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"status", "tinyint_unsigned", false, false, ""});
  filter_configs.push_back({"category", "string", false, false, ""});
  filter_configs.push_back({"count", "int", false, false, ""});

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  EXPECT_EQ(filters.size(), 3);
  EXPECT_TRUE(std::holds_alternative<uint8_t>(filters["status"]));
  EXPECT_EQ(std::get<uint8_t>(filters["status"]), 1);
  EXPECT_TRUE(std::holds_alternative<std::string>(filters["category"]));
  EXPECT_EQ(std::get<std::string>(filters["category"]), "tech");
  EXPECT_TRUE(std::holds_alternative<int32_t>(filters["count"]));
  EXPECT_EQ(std::get<int32_t>(filters["count"]), 42);
}

TEST_F(RowsParserTest, ExtractFiltersWithNullValues) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.columns["status"] = "";  // NULL value
  row_data.null_columns.insert("status");
  row_data.columns["category"] = "tech";

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"status", "int", false, false, ""});
  filter_configs.push_back({"category", "string", false, false, ""});

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  // Explicit NULL is a value state, distinct from a column absent from the row.
  EXPECT_EQ(filters.size(), 2);
  ASSERT_TRUE(filters.find("status") != filters.end());
  EXPECT_TRUE(std::holds_alternative<std::monostate>(filters["status"]));
  EXPECT_TRUE(filters.find("category") != filters.end());
  EXPECT_EQ(std::get<std::string>(filters["category"]), "tech");
}

TEST_F(RowsParserTest, ExtractFiltersPreservesEmptyStringValues) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.columns["category"] = "";

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"category", "string", false, false, ""});

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  ASSERT_EQ(filters.size(), 1);
  ASSERT_TRUE(std::holds_alternative<std::string>(filters["category"]));
  EXPECT_EQ(std::get<std::string>(filters["category"]), "");
}

TEST_F(RowsParserTest, ExtractFiltersMissingColumn) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.columns["status"] = "1";

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"status", "int", false, false, ""});
  filter_configs.push_back({"missing_col", "string", false, false, ""});  // Column not in row data

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  // Should only extract existing columns
  EXPECT_EQ(filters.size(), 1);
  EXPECT_TRUE(filters.find("status") != filters.end());
  EXPECT_TRUE(filters.find("missing_col") == filters.end());
}

TEST_F(RowsParserTest, ExtractFiltersDistinguishesAbsentFromExplicitNull) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.null_columns.insert("explicit_null");

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"explicit_null", "string", false, false, ""});
  filter_configs.push_back({"absent", "string", false, false, ""});

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  ASSERT_EQ(filters.size(), 1);
  ASSERT_TRUE(filters.contains("explicit_null"));
  EXPECT_TRUE(std::holds_alternative<std::monostate>(filters.at("explicit_null")));
  EXPECT_FALSE(filters.contains("absent"));
}

TEST_F(RowsParserTest, ConvertFilterValuePreservesEmbeddedNulAndParsesBoolean) {
  const std::string binary("red\0blue", 8);
  auto string_value = ConvertFilterValue(std::string_view(binary.data(), binary.size()), false, "string");
  ASSERT_TRUE(string_value.has_value());
  ASSERT_TRUE(std::holds_alternative<std::string>(*string_value));
  EXPECT_EQ(std::get<std::string>(*string_value), binary);

  auto true_value = ConvertFilterValue("TRUE", false, "boolean");
  auto false_value = ConvertFilterValue("0", false, "boolean");
  ASSERT_TRUE(true_value.has_value());
  ASSERT_TRUE(false_value.has_value());
  EXPECT_EQ(std::get<bool>(*true_value), true);
  EXPECT_EQ(std::get<bool>(*false_value), false);
  EXPECT_FALSE(ConvertFilterValue("yes", false, "boolean").has_value());
}

TEST_F(RowsParserTest, TextMaterializerUsesConfiguredDelimiterAndSkipsEmptyContributors) {
  RowData row_data;
  row_data.columns["title"] = "alpha";
  row_data.columns["middle"] = "";
  row_data.columns["body"] = "beta";
  mygramdb::config::TextSourceConfig source;
  source.concat = {"title", "middle", "body"};
  source.delimiter = "|";

  auto materialized = MaterializeTextSource(row_data, source);

  EXPECT_EQ(materialized.state, TextValueState::kPresent);
  EXPECT_EQ(materialized.value, "alpha|beta");
}

TEST_F(RowsParserTest, TextMaterializerDistinguishesNullEmptyAndAbsent) {
  mygramdb::config::TextSourceConfig source;
  source.column = "content";

  RowData null_row;
  null_row.null_columns.insert("content");
  auto null_text = MaterializeTextSource(null_row, source);
  EXPECT_EQ(null_text.state, TextValueState::kNull);
  EXPECT_TRUE(null_text.value.empty());

  RowData empty_row;
  empty_row.columns["content"] = "";
  auto empty_text = MaterializeTextSource(empty_row, source);
  EXPECT_EQ(empty_text.state, TextValueState::kPresent);
  EXPECT_TRUE(empty_text.value.empty());

  RowData absent_row;
  auto absent_text = MaterializeTextSource(absent_row, source);
  EXPECT_EQ(absent_text.state, TextValueState::kAbsent);
  EXPECT_FALSE(absent_text.IsAvailable());
}

TEST_F(RowsParserTest, ExtractFiltersInvalidTypeConversion) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.columns["count"] = "invalid_number";  // Invalid integer string

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"count", "int", false, false, ""});

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  // Invalid conversion should be skipped (exception caught internally)
  EXPECT_EQ(filters.size(), 0);
}

TEST_F(RowsParserTest, ExtractFiltersDateAndFractionalTimestamp) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.columns["published_on"] = "2024-01-02";
  row_data.columns["updated_at"] = "1704153600.123456";

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"published_on", "date", false, false, ""});
  filter_configs.push_back({"updated_at", "timestamp", false, false, ""});

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  ASSERT_EQ(filters.size(), 2);
  ASSERT_TRUE(std::holds_alternative<int64_t>(filters["published_on"]));
  ASSERT_TRUE(std::holds_alternative<int64_t>(filters["updated_at"]));
  EXPECT_EQ(std::get<int64_t>(filters["published_on"]), 1704153600);
  EXPECT_EQ(std::get<int64_t>(filters["updated_at"]), 1704153600);
}

TEST_F(RowsParserTest, ExtractFiltersPreservesPreEpochDateAsSignedEpoch) {
  RowData row_data;
  row_data.columns["born_on"] = "1960-01-01";
  std::vector<mygramdb::config::FilterConfig> configs = {{"born_on", "date", false, false, ""}};

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, configs, "+00:00", unconverted);

  ASSERT_EQ(filters.size(), 1);
  ASSERT_TRUE(std::holds_alternative<int64_t>(filters["born_on"]));
  EXPECT_EQ(std::get<int64_t>(filters["born_on"]), -315619200);
}

TEST(ValueCanonicalizerTest, TextSanitizationIsSharedBySnapshotAndBinlogInputs) {
  const std::string invalid_utf8 = std::string("left") + static_cast<char>(0xC0) + static_cast<char>(0xAF) + "right";

  EXPECT_EQ(CanonicalizeColumnValue(invalid_utf8, CanonicalValueKind::kText),
            mygram::utils::SanitizeUtf8(invalid_utf8));
  EXPECT_EQ(CanonicalizeColumnValue("valid text", CanonicalValueKind::kText), "valid text");
}

TEST_F(RowsParserTest, ExtractFiltersAllTypes) {
  RowData row_data;
  row_data.primary_key = "123";
  row_data.columns["bool_col"] = "1";
  row_data.columns["tinyint_col"] = "-128";
  row_data.columns["tinyint_u_col"] = "255";
  row_data.columns["smallint_col"] = "-32768";
  row_data.columns["smallint_u_col"] = "65535";
  row_data.columns["int_col"] = "-2147483648";
  row_data.columns["int_u_col"] = "4294967295";
  row_data.columns["bigint_col"] = "-9223372036854775808";
  row_data.columns["bigint_u_col"] = "18446744073709551615";
  row_data.columns["float_col"] = "3.14";
  row_data.columns["string_col"] = "test";

  std::vector<mygramdb::config::FilterConfig> filter_configs;
  filter_configs.push_back({"bool_col", "boolean", false, false, ""});
  filter_configs.push_back({"tinyint_col", "tinyint", false, false, ""});
  filter_configs.push_back({"tinyint_u_col", "tinyint_unsigned", false, false, ""});
  filter_configs.push_back({"smallint_col", "smallint", false, false, ""});
  filter_configs.push_back({"smallint_u_col", "smallint_unsigned", false, false, ""});
  filter_configs.push_back({"int_col", "int", false, false, ""});
  filter_configs.push_back({"int_u_col", "int_unsigned", false, false, ""});
  filter_configs.push_back({"bigint_col", "bigint", false, false, ""});
  filter_configs.push_back({"bigint_u_col", "bigint_unsigned", false, false, ""});
  filter_configs.push_back({"float_col", "float", false, false, ""});
  filter_configs.push_back({"string_col", "string", false, false, ""});

  UnconvertedFilterText unconverted;
  auto filters = ExtractFilters(row_data, filter_configs, "+00:00", unconverted);

  EXPECT_EQ(filters.size(), 11);
  EXPECT_EQ(std::get<bool>(filters["bool_col"]), true);
  EXPECT_EQ(std::get<int8_t>(filters["tinyint_col"]), -128);
  EXPECT_EQ(std::get<uint8_t>(filters["tinyint_u_col"]), 255);
  EXPECT_EQ(std::get<int16_t>(filters["smallint_col"]), -32768);
  EXPECT_EQ(std::get<uint16_t>(filters["smallint_u_col"]), 65535);
  EXPECT_EQ(std::get<int32_t>(filters["int_col"]), -2147483648);
  EXPECT_EQ(std::get<uint32_t>(filters["int_u_col"]), 4294967295U);
  EXPECT_EQ(std::get<int64_t>(filters["bigint_col"]), -9223372036854775807LL - 1);
  EXPECT_EQ(std::get<uint64_t>(filters["bigint_u_col"]), 18446744073709551615ULL);
  EXPECT_NEAR(std::get<double>(filters["float_col"]), 3.14, 0.01);
  EXPECT_EQ(std::get<std::string>(filters["string_col"]), "test");
}

TEST(BitFieldDecodeTest, RejectsMoreThanEightBytes) {
  const std::vector<unsigned char> data(16, 0xFF);
  const auto decode = [&data](uint16_t metadata) {
    return internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kBit), data.data(), metadata, /*is_null=*/false,
                                       data.data() + data.size(), /*is_unsigned=*/false);
  };

  auto widest = decode(8 << 8);  // BIT(64)
  ASSERT_TRUE(widest.has_value());
  EXPECT_EQ("18446744073709551615", *widest);

  for (const uint16_t metadata : {static_cast<uint16_t>(9 << 8), static_cast<uint16_t>((8 << 8) | 1)}) {
    auto rejected = decode(metadata);
    ASSERT_FALSE(rejected.has_value()) << metadata;
    EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, rejected.error().code()) << metadata;
  }
}

TEST(FieldSizeBoundsTest, LengthPrefixPastTheEndIsReportedAsTruncated) {
  const std::vector<unsigned char> data = {0x05, 0x00};
  const unsigned char* end = data.data() + data.size();
  const auto decode = [end](ColumnType type, const unsigned char* start, uint16_t metadata) {
    return internal::DecodeColumnValue(static_cast<uint8_t>(type), start, metadata, /*is_null=*/false, end);
  };

  // A VARCHAR(1000) prefix is two bytes; with one byte left it cannot be read.
  for (const auto& decoded :
       {decode(ColumnType::kVarchar, end - 1, 1000), decode(ColumnType::kBlob, end, 2),
        decode(ColumnType::kLongBlob, data.data(), 4), decode(ColumnType::kBlob, data.data(), 2)}) {
    ASSERT_FALSE(decoded.has_value());
    EXPECT_EQ(mygram::utils::ErrorCode::kMySQLFieldTruncated, decoded.error().code());
  }
}

TEST(FieldSizeBoundsTest, JsonLengthWidthOutsideOneToFourIsRejected) {
  const std::vector<unsigned char> data(8, 0);
  const unsigned char* end = data.data() + data.size();
  for (const uint16_t metadata : {0, 5, 255, 257}) {
    auto decoded = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kJson), data.data(), metadata,
                                               /*is_null=*/false, end, /*is_unsigned=*/false);
    ASSERT_FALSE(decoded.has_value()) << metadata;
    EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, decoded.error().code()) << metadata;
  }
}

TEST(FieldSizeBoundsTest, NewDecimalAcceptsAScaleUpToThirtyEight) {
  // MariaDB DECIMAL(50,35): 15 integer digits (4+3 bytes), 35 fractional digits (3*4+4 bytes)
  std::vector<unsigned char> data(32, 0);
  data[0] = 0x80;  // positive zero
  const auto decode = [&data](uint8_t precision, uint8_t scale) {
    return internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kNewDecimal), data.data(),
                                       static_cast<uint16_t>((precision << 8) | scale),
                                       /*is_null=*/false, data.data() + data.size(), /*is_unsigned=*/false);
  };

  auto decoded = decode(50, 35);
  ASSERT_TRUE(decoded.has_value()) << decoded.error().message();
  auto widest = decode(65, 38);
  EXPECT_TRUE(widest.has_value()) << widest.error().message();
  auto excessive_scale = decode(65, 39);
  ASSERT_FALSE(excessive_scale.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, excessive_scale.error().code());
}

#endif  // USE_MYSQL

/**
 * @brief Only the configured key, text sources and filter columns are decoded
 *
 * A row image carries every column, but nothing reads back a column that is not
 * one of those three, so decoding it copies the whole value — for a large BLOB,
 * once per INSERT or DELETE and twice per UPDATE — for no consumer. The retained
 * columns must still decode exactly as before, and the skipped ones must report
 * as absent rather than as an empty value.
 */
TEST_F(RowsParserTest, UnreferencedColumnsAreNotDecoded) {
  TableMetadata table_meta;
  table_meta.table_id = 900;
  table_meta.database_name = "test_db";
  table_meta.table_name = "wide_table";

  const auto add_column = [&](ColumnType type, const std::string& name, uint16_t metadata) {
    ColumnMetadata column;
    column.type = type;
    column.name = name;
    column.metadata = metadata;
    table_meta.columns.push_back(column);
  };
  add_column(ColumnType::kLong, "id", 0);
  add_column(ColumnType::kVarchar, "body", 255);
  add_column(ColumnType::kVarchar, "payload", 255);
  add_column(ColumnType::kLong, "status", 0);
  add_column(ColumnType::kVarchar, "tail", 255);

  std::vector<std::vector<std::string>> rows = {{"7", "searchable body", "ignored payload", "3", "ignored tail"}};
  auto buffer = CreateWriteRowsEvent(table_meta, rows);

  mygramdb::config::TableConfig table_config;
  table_config.name = "wide_table";
  table_config.primary_key = "id";
  table_config.text_source.column = "body";
  mygramdb::config::FilterConfig status_filter;
  status_filter.name = "status";
  table_config.filters.push_back(status_filter);

  const auto retained = BuildRetainedColumns(table_meta, table_config);
  auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "body",
                                    mybinlog::EventType::kWriteRowsEventV1, &retained);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());
  const auto& row = result->front();

  // Configured columns decode exactly as before, including the columns that sit
  // after a skipped one — the field-size advance must stay correct.
  EXPECT_EQ("7", row.primary_key);
  EXPECT_EQ("searchable body", row.text);
  EXPECT_EQ("searchable body", ColumnText(row, "body"));
  EXPECT_EQ("3", ColumnText(row, "status"));

  // Columns nothing reads are reported as absent rather than as empty values.
  EXPECT_EQ(nullptr, row.FindColumnValue("payload"));
  EXPECT_EQ(nullptr, row.FindColumnValue("tail"));

  // Without a retained mask every column is still decoded.
  auto full = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "body",
                                  mybinlog::EventType::kWriteRowsEventV1);
  ASSERT_TRUE(full.has_value());
  ASSERT_EQ(1, full->size());
  EXPECT_EQ("ignored payload", ColumnText(full->front(), "payload"));
  EXPECT_EQ("ignored tail", ColumnText(full->front(), "tail"));
}

/**
 * @brief Concatenated text sources and required filters are all retained
 */
TEST_F(RowsParserTest, RetainedColumnsCoverConcatSourcesAndRequiredFilters) {
  TableMetadata table_meta;
  table_meta.table_id = 901;
  table_meta.database_name = "test_db";
  table_meta.table_name = "concat_table";

  const auto add_column = [&](ColumnType type, const std::string& name, uint16_t metadata) {
    ColumnMetadata column;
    column.type = type;
    column.name = name;
    column.metadata = metadata;
    table_meta.columns.push_back(column);
  };
  add_column(ColumnType::kLong, "id", 0);
  add_column(ColumnType::kVarchar, "title", 255);
  add_column(ColumnType::kVarchar, "summary", 255);
  add_column(ColumnType::kLong, "deleted", 0);
  add_column(ColumnType::kVarchar, "blob_like", 255);

  mygramdb::config::TableConfig table_config;
  table_config.primary_key = "id";
  table_config.text_source.concat = {"title", "summary"};
  mygramdb::config::RequiredFilterConfig required;
  required.name = "deleted";
  table_config.required_filters.push_back(required);

  const auto retained = BuildRetainedColumns(table_meta, table_config);
  EXPECT_TRUE(retained.Retains(0));   // id
  EXPECT_TRUE(retained.Retains(1));   // title
  EXPECT_TRUE(retained.Retains(2));   // summary
  EXPECT_TRUE(retained.Retains(3));   // deleted
  EXPECT_FALSE(retained.Retains(4));  // blob_like

  // An unresolvable configured name simply contributes no ordinal.
  mygramdb::config::TableConfig unknown_config;
  unknown_config.primary_key = "no_such_column";
  const auto none_retained = BuildRetainedColumns(table_meta, unknown_config);
  for (size_t ordinal = 0; ordinal < table_meta.columns.size(); ++ordinal) {
    EXPECT_FALSE(none_retained.Retains(ordinal)) << ordinal;
  }
}
