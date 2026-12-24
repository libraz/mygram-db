/**
 * @file rows_parser_string_test.cpp
 * @brief Unit tests for the string, BLOB, GEOMETRY and VECTOR columns of a ROWS event
 */

#include <string>
#include <vector>

#include "rows_parser_test_fixture.h"
#include "utils/string_utils.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;

// =============================================================================
// BLOB Edge Cases
// =============================================================================

/**
 * @test A BLOB column whose length-prefix width is zero is rejected
 *
 * MYSQL_TYPE_BLOB carries the width of its length prefix in the column
 * metadata. Zero names no width, so the field cannot be decoded and the event
 * has to be reported as unparseable rather than decoded from uninitialized
 * length and data pointers.
 */
TEST_F(RowsParserTest, BlobInvalidMetadataZero) {
  // Create table with BLOB column having metadata=0 (invalid)
  TableMetadata table_meta;
  table_meta.table_id = 300;
  table_meta.database_name = "test_db";
  table_meta.table_name = "blob_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_blob;
  col_blob.type = ColumnType::kBlob;
  col_blob.name = "data";
  col_blob.metadata = 0;  // Invalid metadata
  table_meta.columns.push_back(col_blob);

  // Create row data: id=1, blob=some data
  std::vector<unsigned char> row_data;

  // id=1 (4 bytes, little-endian)
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // BLOB with metadata=0 - should handle gracefully
  // We'll put some arbitrary data - the parser should handle this without crashing
  row_data.push_back(0x05);  // Some length byte (if it were valid)
  row_data.push_back('h');
  row_data.push_back('e');
  row_data.push_back('l');
  row_data.push_back('l');
  row_data.push_back('o');

  std::vector<unsigned char> null_bitmap = {0x00};  // No NULLs

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_FALSE(result.has_value()) << "a BLOB with no length-prefix width must not decode";
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidMetadata);
}

/**
 * @test A BLOB length-prefix width above four is rejected
 *
 * The widest BLOB length prefix MySQL writes is four bytes, so five names no
 * decodable layout.
 */
TEST_F(RowsParserTest, BlobInvalidMetadataFive) {
  TableMetadata table_meta;
  table_meta.table_id = 301;
  table_meta.database_name = "test_db";
  table_meta.table_name = "blob_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_blob;
  col_blob.type = ColumnType::kBlob;
  col_blob.name = "data";
  col_blob.metadata = 5;  // Invalid - should be 1-4
  table_meta.columns.push_back(col_blob);

  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());
  row_data.push_back(0x05);
  row_data.push_back('h');
  row_data.push_back('e');
  row_data.push_back('l');
  row_data.push_back('l');
  row_data.push_back('o');

  std::vector<unsigned char> null_bitmap = {0x00};

  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_FALSE(result.has_value()) << "a BLOB length-prefix width of five must not decode";
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidMetadata);
}

// =============================================================================
// Character Encoding / UTF-8 Handling
// =============================================================================

/**
 * @test Valid UTF-8 strings should pass through unchanged
 */
TEST_F(RowsParserTest, ValidUtf8PassThrough) {
  TableMetadata table_meta;
  table_meta.table_id = 400;
  table_meta.database_name = "test_db";
  table_meta.table_name = "utf8_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_text;
  col_text.type = ColumnType::kVarchar;
  col_text.name = "content";
  col_text.metadata = 255;  // max length 255, 1-byte length prefix
  table_meta.columns.push_back(col_text);

  // Valid UTF-8 strings to test
  std::vector<std::string> test_strings = {
      "Hello, World!",             // ASCII
      u8"こんにちは",              // Japanese (Hiragana)
      u8"日本語テスト",            // Japanese (Kanji + Katakana)
      u8"你好世界",                // Chinese
      u8"Привет мир",              // Russian
      u8"🎉🚀💻",                  // Emojis (4-byte UTF-8)
      u8"Mixed: Hello 日本語 🎉",  // Mixed content
  };

  for (size_t i = 0; i < test_strings.size(); i++) {
    const auto& test_str = test_strings[i];

    std::vector<unsigned char> row_data;

    // id
    auto id_bytes = EncodeInt32(static_cast<int32_t>(i + 1));
    row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

    // VARCHAR: 1-byte length prefix + data
    row_data.push_back(static_cast<unsigned char>(test_str.size()));
    for (char c : test_str) {
      row_data.push_back(static_cast<unsigned char>(c));
    }

    std::vector<unsigned char> null_bitmap = {0x00};
    auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
    auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "",
                                      mybinlog::EventType::kWriteRowsEventV1);

    ASSERT_TRUE(result.has_value()) << "Failed for string: " << test_str;
    ASSERT_EQ(1, result->size());
    EXPECT_EQ(test_str, ColumnText(result->front(), "content")) << "Mismatch for valid UTF-8 string: " << test_str;
  }
}

/**
 * @test Invalid UTF-8 sequences should be sanitized
 *
 * Invalid bytes should be replaced with U+FFFD (replacement character)
 */
TEST_F(RowsParserTest, InvalidUtf8Sanitized) {
  TableMetadata table_meta;
  table_meta.table_id = 401;
  table_meta.database_name = "test_db";
  table_meta.table_name = "utf8_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_text;
  col_text.type = ColumnType::kVarchar;
  col_text.name = "content";
  col_text.metadata = 255;
  table_meta.columns.push_back(col_text);

  // Invalid UTF-8 sequences
  struct TestCase {
    std::vector<unsigned char> input;
    std::string description;
  };

  std::vector<TestCase> test_cases = {
      // Latin-1 encoded text (non-UTF8)
      {{0xE9}, "Latin-1 é (0xE9)"},
      // Invalid continuation byte
      {{0xC0, 0x80}, "Overlong encoding (0xC0 0x80)"},
      // Invalid start byte
      {{0x80}, "Invalid start byte (0x80)"},
      {{0xFF}, "Invalid byte (0xFF)"},
      // Incomplete multi-byte sequence
      {{0xC2}, "Incomplete 2-byte (0xC2)"},
      {{0xE0, 0xA0}, "Incomplete 3-byte (0xE0 0xA0)"},
      {{0xF0, 0x90, 0x80}, "Incomplete 4-byte (0xF0 0x90 0x80)"},
      // Mixed valid and invalid
      {{'H', 'i', 0xFF, '!'}, "Mixed: Hi + 0xFF + !"},
  };

  // U+FFFD in UTF-8 encoding
  const std::string kReplacementChar = "\xEF\xBF\xBD";

  for (size_t i = 0; i < test_cases.size(); i++) {
    const auto& tc = test_cases[i];

    std::vector<unsigned char> row_data;

    // id
    auto id_bytes = EncodeInt32(static_cast<int32_t>(i + 1));
    row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

    // VARCHAR: 1-byte length prefix + data
    row_data.push_back(static_cast<unsigned char>(tc.input.size()));
    row_data.insert(row_data.end(), tc.input.begin(), tc.input.end());

    std::vector<unsigned char> null_bitmap = {0x00};
    auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
    auto result = ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "",
                                      mybinlog::EventType::kWriteRowsEventV1);

    ASSERT_TRUE(result.has_value()) << "Failed for: " << tc.description;
    ASSERT_EQ(1, result->size());

    const std::string content = ColumnText(result->front(), "content");
    const std::string raw(tc.input.begin(), tc.input.end());

    // The binlog path must produce the same text the snapshot path does.
    EXPECT_EQ(content, mygram::utils::SanitizeUtf8(raw)) << tc.description;
    EXPECT_TRUE(mygram::utils::IsValidUtf8(content)) << tc.description;
    EXPECT_NE(content.find(kReplacementChar), std::string::npos) << tc.description;
  }
}

/**
 * @test BLOB/TEXT types should also sanitize UTF-8
 */
TEST_F(RowsParserTest, BlobTextUtf8Sanitization) {
  TableMetadata table_meta;
  table_meta.table_id = 402;
  table_meta.database_name = "test_db";
  table_meta.table_name = "blob_utf8_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_blob;
  col_blob.type = ColumnType::kBlob;
  col_blob.name = "data";
  col_blob.metadata = 2;  // BLOB/TEXT (2-byte length prefix)
  table_meta.columns.push_back(col_blob);

  // Test with Latin-1 encoded text in BLOB
  std::vector<unsigned char> invalid_text = {0xC0, 0xC1, 0xF5, 0xF6, 0xF7};  // Invalid UTF-8 bytes

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // BLOB: 2-byte length prefix (little-endian) + data
  uint16_t len = static_cast<uint16_t>(invalid_text.size());
  row_data.push_back(len & 0xFF);
  row_data.push_back((len >> 8) & 0xFF);
  row_data.insert(row_data.end(), invalid_text.begin(), invalid_text.end());

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  // The invalid bytes are replaced, so what reaches the index is valid UTF-8.
  std::string content = ColumnText(result->front(), "data");
  EXPECT_FALSE(content.empty()) << "BLOB content should not be empty";
  EXPECT_TRUE(mygram::utils::IsValidUtf8(content)) << "BLOB content was not sanitized: " << content;
}

/**
 * @test Empty string should be handled correctly
 */
TEST_F(RowsParserTest, EmptyStringHandling) {
  TableMetadata table_meta;
  table_meta.table_id = 403;
  table_meta.database_name = "test_db";
  table_meta.table_name = "empty_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_text;
  col_text.type = ColumnType::kVarchar;
  col_text.name = "content";
  col_text.metadata = 255;
  table_meta.columns.push_back(col_text);

  std::vector<unsigned char> row_data;

  // id=1
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // Empty VARCHAR: length=0
  row_data.push_back(0);

  std::vector<unsigned char> null_bitmap = {0x00};
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());
  EXPECT_EQ("", ColumnText(result->front(), "content"));
}

// =============================================================================
// GEOMETRY Type Support
// =============================================================================

/**
 * @test GEOMETRY type should be parsed as WKB hex string
 *
 * GEOMETRY columns store data in WKB (Well-Known Binary) format.
 * The parser should handle this type and return a hex representation.
 */
TEST_F(RowsParserTest, GeometryTypeBasic) {
  TableMetadata table_meta;
  table_meta.table_id = 400;
  table_meta.database_name = "test_db";
  table_meta.table_name = "geo_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_geo;
  col_geo.type = ColumnType::kGeometry;  // col_type = 255
  col_geo.name = "location";
  col_geo.metadata = 4;  // 4 bytes for length prefix (like BLOB)
  table_meta.columns.push_back(col_geo);

  // Create row data: id=1, location=simple WKB point
  std::vector<unsigned char> row_data;

  // id=1 (4 bytes, little-endian)
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // GEOMETRY: 4-byte length prefix + WKB data
  // Simple WKB POINT: byte order (1) + type (1=Point, 4 bytes) + X (8 bytes) + Y (8 bytes)
  // Total: 21 bytes
  std::vector<unsigned char> wkb_point = {
      0x01,                                            // Little-endian byte order
      0x01, 0x00, 0x00, 0x00,                          // Type = 1 (Point)
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40,  // X = 100.0
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x49, 0x40   // Y = 50.0
  };

  // Length prefix (4 bytes, little-endian)
  uint32_t geo_len = wkb_point.size();
  row_data.push_back(geo_len & 0xFF);
  row_data.push_back((geo_len >> 8) & 0xFF);
  row_data.push_back((geo_len >> 16) & 0xFF);
  row_data.push_back((geo_len >> 24) & 0xFF);

  // WKB data
  row_data.insert(row_data.end(), wkb_point.begin(), wkb_point.end());

  std::vector<unsigned char> null_bitmap = {0x00};  // No NULLs
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value()) << "GEOMETRY type should be parsed successfully";
  ASSERT_EQ(1, result->size());

  // The geometry column should exist and not contain [UNSUPPORTED_TYPE:255]
  ASSERT_NE(result->front().FindColumnValue("location"), nullptr);
  std::string geo_value = ColumnText(result->front(), "location");
  EXPECT_TRUE(geo_value.find("UNSUPPORTED") == std::string::npos)
      << "GEOMETRY should not return UNSUPPORTED_TYPE, got: " << geo_value;
}

/**
 * @test Empty GEOMETRY (zero-length) should be handled correctly
 */
TEST_F(RowsParserTest, GeometryTypeEmpty) {
  TableMetadata table_meta;
  table_meta.table_id = 401;
  table_meta.database_name = "test_db";
  table_meta.table_name = "geo_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_geo;
  col_geo.type = ColumnType::kGeometry;
  col_geo.name = "location";
  col_geo.metadata = 4;
  table_meta.columns.push_back(col_geo);

  // Create row data: id=1, location=empty geometry (0 length)
  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // GEOMETRY with length 0 (4-byte length prefix = 0x00000000)
  row_data.push_back(0x00);
  row_data.push_back(0x00);
  row_data.push_back(0x00);
  row_data.push_back(0x00);

  std::vector<unsigned char> null_bitmap = {0x00};  // No NULLs
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  // Empty geometry should result in empty string
  ASSERT_NE(result->front().FindColumnValue("location"), nullptr);
  EXPECT_EQ("", ColumnText(result->front(), "location")) << "Empty GEOMETRY should return empty string";
}

// =============================================================================
// VECTOR Type Support (MySQL 9.0+)
// =============================================================================

/**
 * @test VECTOR type should be parsed as hex string (same encoding as BLOB)
 *
 * VECTOR columns store binary float data with a length prefix.
 * The parser should handle this type and return a hex representation.
 */
TEST_F(RowsParserTest, VectorTypeBasic) {
  TableMetadata table_meta;
  table_meta.table_id = 500;
  table_meta.database_name = "test_db";
  table_meta.table_name = "vec_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_vec;
  col_vec.type = ColumnType::kVector;  // col_type = 242
  col_vec.name = "embedding";
  col_vec.metadata = 4;  // 4 bytes for length prefix
  table_meta.columns.push_back(col_vec);

  // Create row data: id=1, embedding=3-dimensional float32 vector [1.0, 2.0, 3.0]
  std::vector<unsigned char> row_data;

  // id=1 (4 bytes, little-endian)
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // VECTOR: 4-byte length prefix + binary float data
  // 3 x float32 = 12 bytes
  std::vector<unsigned char> vec_data = {
      0x00, 0x00, 0x80, 0x3f,  // 1.0f (little-endian IEEE 754)
      0x00, 0x00, 0x00, 0x40,  // 2.0f
      0x00, 0x00, 0x40, 0x40   // 3.0f
  };

  // Length prefix (4 bytes, little-endian)
  uint32_t vec_len = vec_data.size();
  row_data.push_back(vec_len & 0xFF);
  row_data.push_back((vec_len >> 8) & 0xFF);
  row_data.push_back((vec_len >> 16) & 0xFF);
  row_data.push_back((vec_len >> 24) & 0xFF);

  // Vector binary data
  row_data.insert(row_data.end(), vec_data.begin(), vec_data.end());

  std::vector<unsigned char> null_bitmap = {0x00};  // No NULLs
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value()) << "VECTOR type should be parsed successfully";
  ASSERT_EQ(1, result->size());

  // The vector column should exist and contain hex representation
  ASSERT_NE(result->front().FindColumnValue("embedding"), nullptr);
  std::string vec_value = ColumnText(result->front(), "embedding");
  EXPECT_TRUE(vec_value.find("UNSUPPORTED") == std::string::npos)
      << "VECTOR should not return UNSUPPORTED_TYPE, got: " << vec_value;
  // Verify hex output matches the input bytes
  EXPECT_EQ("0000803f0000004000004040", vec_value) << "VECTOR should return hex-encoded binary float data";
}

/**
 * @test Empty VECTOR (zero-length) should be handled correctly
 */
TEST_F(RowsParserTest, VectorTypeEmpty) {
  TableMetadata table_meta;
  table_meta.table_id = 501;
  table_meta.database_name = "test_db";
  table_meta.table_name = "vec_test";

  ColumnMetadata col_id;
  col_id.type = ColumnType::kLong;
  col_id.name = "id";
  col_id.metadata = 0;
  table_meta.columns.push_back(col_id);

  ColumnMetadata col_vec;
  col_vec.type = ColumnType::kVector;
  col_vec.name = "embedding";
  col_vec.metadata = 4;
  table_meta.columns.push_back(col_vec);

  // Create row data: id=1, embedding=empty vector (0 length)
  std::vector<unsigned char> row_data;
  auto id_bytes = EncodeInt32(1);
  row_data.insert(row_data.end(), id_bytes.begin(), id_bytes.end());

  // VECTOR with length 0 (4-byte length prefix = 0x00000000)
  row_data.push_back(0x00);
  row_data.push_back(0x00);
  row_data.push_back(0x00);
  row_data.push_back(0x00);

  std::vector<unsigned char> null_bitmap = {0x00};  // No NULLs
  auto buffer = CreateWriteRowsEventRaw(table_meta, row_data, null_bitmap);
  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  ASSERT_NE(result->front().FindColumnValue("embedding"), nullptr);
  EXPECT_EQ("", ColumnText(result->front(), "embedding")) << "Empty VECTOR should return empty string";
}

#endif  // USE_MYSQL
