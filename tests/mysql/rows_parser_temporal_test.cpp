/**
 * @file rows_parser_temporal_test.cpp
 * @brief Unit tests for the date and time columns of a ROWS event
 */

#include <array>
#include <string>
#include <vector>

#include "mysql/rows_parser_internal.h"
#include "mysql/value_canonicalizer.h"
#include "rows_parser_test_fixture.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;

// =============================================================================
// Date/Time Type Parsing Tests
// =============================================================================

/**
 * @brief Test fixture for datetime/time parsing
 *
 * Tests the MySQL DATETIME2/TIME2/TIMESTAMP2/DATE parsing implementation
 * based on MySQL 8.4.7 source code (mysys/my_time.cc).
 */
class DateTimeParsingTest : public RowsParserTest {
 protected:
  static uint32_t ScaleMicrosecondsForStoredFraction(uint8_t precision, uint32_t microseconds) {
    static constexpr uint32_t kDivisors[] = {1, 10000, 10000, 100, 100, 1, 1};
    return (precision <= 6) ? microseconds / kDivisors[precision] : microseconds;
  }

  /**
   * @brief Encode DATETIME2 value to MySQL binary format
   *
   * Based on MySQL source mysys/my_time.cc:
   * - DATETIMEF_INT_OFS = 0x8000000000LL
   * - Packed format: (year * 13 + month) << 22 | day << 17 | hour << 12 | minute << 6 | second
   * - 5 bytes, big-endian
   */
  std::vector<unsigned char> EncodeDatetime2(unsigned int year, unsigned int month, unsigned int day, unsigned int hour,
                                             unsigned int minute, unsigned int second, uint8_t precision = 0,
                                             uint32_t microseconds = 0) {
    std::vector<unsigned char> result;

    // Calculate packed datetime value
    int64_t ym = static_cast<int64_t>(year) * 13 + month;
    int64_t ymd = (ym << 5) | day;
    int64_t hms = (static_cast<int64_t>(hour) << 12) | (minute << 6) | second;
    int64_t intpart = (ymd << 17) | hms;

    // Add offset (DATETIMEF_INT_OFS)
    constexpr int64_t kDatetimeIntOfs = 0x8000000000LL;
    uint64_t packed = static_cast<uint64_t>(intpart + kDatetimeIntOfs);

    // Write 5 bytes in big-endian
    result.push_back((packed >> 32) & 0xFF);
    result.push_back((packed >> 24) & 0xFF);
    result.push_back((packed >> 16) & 0xFF);
    result.push_back((packed >> 8) & 0xFF);
    result.push_back(packed & 0xFF);

    // Add fractional seconds if precision > 0
    if (precision > 0) {
      int frac_bytes = (precision + 1) / 2;
      uint32_t frac = ScaleMicrosecondsForStoredFraction(precision, microseconds);
      // Write fractional bytes in big-endian
      for (int i = frac_bytes - 1; i >= 0; i--) {
        result.push_back((frac >> (i * 8)) & 0xFF);
      }
    }

    return result;
  }

  /**
   * @brief Encode TIME2 value to MySQL binary format
   *
   * Based on MySQL source mysys/my_time.cc:
   * - TIMEF_INT_OFS = 0x800000
   * - Packed format: hour << 12 | minute << 6 | second
   * - 3 bytes, big-endian
   */
  std::vector<unsigned char> EncodeTime2(unsigned int hour, unsigned int minute, unsigned int second,
                                         bool negative = false, uint8_t precision = 0, uint32_t microseconds = 0) {
    std::vector<unsigned char> result;

    const int64_t hms = (static_cast<int64_t>(hour) << 12) | (minute << 6) | second;
    int64_t packed_time = (hms << 24) + microseconds;
    if (negative) {
      packed_time = -packed_time;
    }

    constexpr int32_t kTimefIntOfs = 0x800000;
    const int64_t intpart = packed_time >> 24;
    uint32_t packed = static_cast<uint32_t>(intpart + kTimefIntOfs);

    if (precision >= 5) {
      constexpr int64_t kTimefOfs = 0x800000000000LL;
      const uint64_t stored = static_cast<uint64_t>(packed_time + kTimefOfs);
      for (int shift = 40; shift >= 0; shift -= 8) {
        result.push_back(static_cast<unsigned char>((stored >> shift) & 0xFF));
      }
    } else {
      result.push_back((packed >> 16) & 0xFF);
      result.push_back((packed >> 8) & 0xFF);
      result.push_back(packed & 0xFF);
      if (precision > 0) {
        const int frac_bytes = (precision + 1) / 2;
        const int64_t frac = packed_time % (int64_t{1} << 24);
        const int64_t divisor = precision <= 2 ? 10000 : 100;
        const uint32_t mask = (uint32_t{1} << (frac_bytes * 8)) - 1;
        const uint32_t stored_frac = static_cast<uint32_t>(frac / divisor) & mask;
        for (int i = frac_bytes - 1; i >= 0; i--) {
          result.push_back((stored_frac >> (i * 8)) & 0xFF);
        }
      }
    }

    return result;
  }

  /**
   * @brief Encode TIMESTAMP2 value to MySQL binary format
   *
   * 4 bytes for seconds (big-endian) + fractional seconds
   */
  std::vector<unsigned char> EncodeTimestamp2(uint32_t timestamp, uint8_t precision = 0, uint32_t microseconds = 0) {
    std::vector<unsigned char> result;

    // Write 4 bytes in big-endian
    result.push_back((timestamp >> 24) & 0xFF);
    result.push_back((timestamp >> 16) & 0xFF);
    result.push_back((timestamp >> 8) & 0xFF);
    result.push_back(timestamp & 0xFF);

    // Add fractional seconds if precision > 0
    if (precision > 0) {
      int frac_bytes = (precision + 1) / 2;
      uint32_t frac = ScaleMicrosecondsForStoredFraction(precision, microseconds);
      for (int i = frac_bytes - 1; i >= 0; i--) {
        result.push_back((frac >> (i * 8)) & 0xFF);
      }
    }

    return result;
  }

  /**
   * @brief Encode DATE value to MySQL binary format
   *
   * 3 bytes: | year (14 bits) | month (4 bits) | day (5 bits) |
   */
  std::vector<unsigned char> EncodeDate(unsigned int year, unsigned int month, unsigned int day) {
    std::vector<unsigned char> result;

    uint32_t val = (year << 9) | (month << 5) | day;
    result.push_back(val & 0xFF);
    result.push_back((val >> 8) & 0xFF);
    result.push_back((val >> 16) & 0xFF);

    return result;
  }

  /**
   * @brief Encode TIME (old format) value to MySQL binary format
   *
   * 3 bytes: HHMMSS as integer
   */
  std::vector<unsigned char> EncodeTime(unsigned int hour, unsigned int minute, unsigned int second) {
    std::vector<unsigned char> result;

    uint32_t val = hour * 10000 + minute * 100 + second;
    result.push_back(val & 0xFF);
    result.push_back((val >> 8) & 0xFF);
    result.push_back((val >> 16) & 0xFF);

    return result;
  }

  std::vector<unsigned char> EncodeDatetime(unsigned int year, unsigned int month, unsigned int day, unsigned int hour,
                                            unsigned int minute, unsigned int second) {
    std::vector<unsigned char> result;
    uint64_t val =
        (((((static_cast<uint64_t>(year) * 100 + month) * 100 + day) * 100 + hour) * 100 + minute) * 100) + second;
    for (int i = 0; i < 8; i++) {
      result.push_back((val >> (i * 8)) & 0xFF);
    }
    return result;
  }

  /**
   * @brief Create a WRITE_ROWS event with datetime column
   */
  std::vector<unsigned char> CreateDateTimeEvent(const TableMetadata& table_meta,
                                                 const std::vector<unsigned char>& datetime_bytes) {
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

    // Body: column count (packed integer) - 2 columns (id + datetime)
    buffer.push_back(2);

    // Body: columns_present bitmap (all columns present)
    buffer.push_back(0xFF);

    // Row: NULL bitmap (no NULLs)
    buffer.push_back(0x00);

    // Row data: id column (4 bytes INT)
    int32_t id_val = 1;
    buffer.push_back(id_val & 0xFF);
    buffer.push_back((id_val >> 8) & 0xFF);
    buffer.push_back((id_val >> 16) & 0xFF);
    buffer.push_back((id_val >> 24) & 0xFF);

    // Row data: datetime column
    for (unsigned char b : datetime_bytes) {
      buffer.push_back(b);
    }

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

  /**
   * @brief Create table metadata with id + datetime column
   */
  TableMetadata CreateDateTimeTableMeta(ColumnType datetime_type, uint16_t metadata = 0) {
    TableMetadata table_meta;
    table_meta.table_id = 200;
    table_meta.database_name = "test_db";
    table_meta.table_name = "datetime_test";

    ColumnMetadata col_id;
    col_id.type = ColumnType::kLong;
    col_id.name = "id";
    col_id.metadata = 0;
    table_meta.columns.push_back(col_id);

    ColumnMetadata col_dt;
    col_dt.type = datetime_type;
    col_dt.name = "dt_col";
    col_dt.metadata = metadata;
    table_meta.columns.push_back(col_dt);

    return table_meta;
  }
};

/**
 * @test DATETIME2 parsing - basic date parsing
 *
 * Verifies that DATETIME2 values are correctly parsed.
 * This was the main bug fix: the offset subtraction and ym/13 calculation.
 */
TEST_F(DateTimeParsingTest, Datetime2BasicParsing) {
  // Test case: 2025-11-25 14:30:45
  auto datetime_bytes = EncodeDatetime2(2025, 11, 25, 14, 30, 45);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 0);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());

  const auto& row = result->front();
  EXPECT_EQ("2025-11-25 14:30:45", ColumnText(row, "dt_col"));
}

TEST_F(DateTimeParsingTest, Datetime2NegativePackedValueRejected) {
  // DATETIMEF_INT_OFS - 1 decodes to a negative intpart. The decoder must not
  // turn that into an unrelated positive date by taking abs(intpart).
  std::vector<unsigned char> datetime_bytes = {0x7F, 0xFF, 0xFF, 0xFF, 0xFF};
  auto result = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kDatetime2), datetime_bytes.data(), 0,
                                            /*is_null=*/false, datetime_bytes.data() + datetime_bytes.size(),
                                            /*is_unsigned=*/false);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

/**
 * @test DATETIME2 parsing - edge case: year boundary
 */
TEST_F(DateTimeParsingTest, Datetime2YearBoundary) {
  // Test case: 2000-01-01 00:00:00 (Y2K)
  auto datetime_bytes = EncodeDatetime2(2000, 1, 1, 0, 0, 0);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 0);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(1, result->size());
  EXPECT_EQ("2000-01-01 00:00:00", ColumnText(result->front(), "dt_col"));
}

/**
 * @test DATETIME2 parsing - edge case: max time values
 */
TEST_F(DateTimeParsingTest, Datetime2MaxTimeValues) {
  // Test case: 2023-12-31 23:59:59
  auto datetime_bytes = EncodeDatetime2(2023, 12, 31, 23, 59, 59);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 0);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2023-12-31 23:59:59", ColumnText(result->front(), "dt_col"));
}

/**
 * @test DATETIME2 parsing - with fractional seconds (precision 6)
 */
TEST_F(DateTimeParsingTest, Datetime2WithMicroseconds) {
  // Test case: 2025-06-15 10:20:30.123456
  auto datetime_bytes = EncodeDatetime2(2025, 6, 15, 10, 20, 30, 6, 123456);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 6);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2025-06-15 10:20:30.123456", ColumnText(result->front(), "dt_col"));
}

/**
 * @test DATETIME2 parsing - with fractional seconds (precision 3)
 */
TEST_F(DateTimeParsingTest, Datetime2WithMilliseconds) {
  // Test case: 2025-06-15 10:20:30.123 (precision 3 = milliseconds)
  auto datetime_bytes = EncodeDatetime2(2025, 6, 15, 10, 20, 30, 3, 123000);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 3);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2025-06-15 10:20:30.123000", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, Datetime2Precision1UsesMySQLStoredByteScale) {
  auto datetime_bytes = EncodeDatetime2(2025, 6, 15, 10, 20, 30);
  datetime_bytes.push_back(0x0A);  // MySQL stores .1 as 10 in the single fractional byte.
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 1);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2025-06-15 10:20:30.100000", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, Datetime2Precision3UsesMySQLStoredByteScale) {
  auto datetime_bytes = EncodeDatetime2(2025, 6, 15, 10, 20, 30);
  datetime_bytes.push_back(0x04);
  datetime_bytes.push_back(0xD2);  // 1234 stored fractional units => 123400 usec for odd precision 3.
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 3);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2025-06-15 10:20:30.123400", ColumnText(result->front(), "dt_col"));
}

/**
 * @test TIME2 parsing - basic time
 */
TEST_F(DateTimeParsingTest, Time2BasicParsing) {
  // Test case: 14:30:45
  auto time_bytes = EncodeTime2(14, 30, 45);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTime2, 0);
  auto buffer = CreateDateTimeEvent(table_meta, time_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("14:30:45", ColumnText(result->front(), "dt_col"));
}

/**
 * @test TIME2 parsing - with microseconds
 */
TEST_F(DateTimeParsingTest, Time2WithMicroseconds) {
  // Test case: 10:20:30.654321
  auto time_bytes = EncodeTime2(10, 20, 30, false, 6, 654321);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTime2, 6);
  auto buffer = CreateDateTimeEvent(table_meta, time_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("10:20:30.654321", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, Time2NegativeWithMicrosecondsUsesSignedFraction) {
  auto time_bytes = EncodeTime2(10, 20, 30, true, 6, 654321);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTime2, 6);
  auto buffer = CreateDateTimeEvent(table_meta, time_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("-10:20:30.654321", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, Time2Precision5UsesMySQLStoredByteScale) {
  auto time_bytes = EncodeTime2(10, 20, 30);
  time_bytes.push_back(0x01);
  time_bytes.push_back(0xE2);
  time_bytes.push_back(0x3A);  // 123450 stored units => 123450 usec for odd precision 5.
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTime2, 5);
  auto buffer = CreateDateTimeEvent(table_meta, time_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("10:20:30.123450", ColumnText(result->front(), "dt_col"));
}

/**
 * @test TIME2 parsing - max hour value
 */
TEST_F(DateTimeParsingTest, Time2MaxHour) {
  // Test case: 838:59:59 (MySQL TIME max is 838:59:59)
  auto time_bytes = EncodeTime2(838, 59, 59);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTime2, 0);
  auto buffer = CreateDateTimeEvent(table_meta, time_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("838:59:59", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, Time2RejectsOutOfRangeHourWithoutMasking) {
  constexpr int32_t kTimefIntOfs = 0x800000;
  uint32_t packed = static_cast<uint32_t>(kTimefIntOfs + (1100 << 12));
  std::vector<unsigned char> time_bytes = {static_cast<unsigned char>((packed >> 16) & 0xFF),
                                           static_cast<unsigned char>((packed >> 8) & 0xFF),
                                           static_cast<unsigned char>(packed & 0xFF)};

  auto result = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kTime2), time_bytes.data(), 0,
                                            /*is_null=*/false, time_bytes.data() + time_bytes.size(),
                                            /*is_unsigned=*/false);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

/**
 * @test TIME (old format) parsing
 */
TEST_F(DateTimeParsingTest, TimeOldFormat) {
  // Test case: 12:34:56
  auto time_bytes = EncodeTime(12, 34, 56);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTime, 0);
  auto buffer = CreateDateTimeEvent(table_meta, time_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("12:34:56", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, OldTimeRejectsOutOfRangeComponents) {
  auto time_bytes = EncodeTime(12, 60, 0);

  auto result = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kTime), time_bytes.data(), 0,
                                            /*is_null=*/false, time_bytes.data() + time_bytes.size(),
                                            /*is_unsigned=*/false);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

// MariaDB Field_time0 reads the 3 bytes with sint3korr: a negative time is a negative HHMMSS number.
TEST_F(DateTimeParsingTest, OldTimeReadsTheThreeBytesAsSigned) {
  const auto decode = [](std::vector<unsigned char> bytes) {
    return internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kTime), bytes.data(), 0, /*is_null=*/false,
                                       bytes.data() + bytes.size(), /*is_unsigned=*/false);
  };

  auto negative = decode({0xC0, 0x1D, 0xFE});  // -123456
  ASSERT_TRUE(negative.has_value());
  EXPECT_EQ("-12:34:56", *negative);

  auto lowest = decode({0x59, 0x0A, 0x80});  // -8385959
  ASSERT_TRUE(lowest.has_value());
  EXPECT_EQ("-838:59:59", *lowest);

  auto positive = decode({0x40, 0xE2, 0x01});  // 123456
  ASSERT_TRUE(positive.has_value());
  EXPECT_EQ("12:34:56", *positive);

  auto bad_minutes = decode({0xD0, 0x13, 0xFE});  // -126000: 12:60:00
  ASSERT_FALSE(bad_minutes.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, bad_minutes.error().code());
}

TEST_F(DateTimeParsingTest, Datetime2RejectsAFractionOfOneMillionMicrosecondsOrMore) {
  auto datetime_bytes = EncodeDatetime2(2000, 1, 1, 0, 0, 0);
  datetime_bytes.push_back(100);  // precision 2: 100 hundredths of a second

  auto result = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kDatetime2), datetime_bytes.data(), 2,
                                            /*is_null=*/false, datetime_bytes.data() + datetime_bytes.size(),
                                            /*is_unsigned=*/false);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, result.error().code());

  datetime_bytes.back() = 99;
  auto accepted = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kDatetime2), datetime_bytes.data(), 2,
                                              /*is_null=*/false, datetime_bytes.data() + datetime_bytes.size(),
                                              /*is_unsigned=*/false);
  ASSERT_TRUE(accepted.has_value());
  EXPECT_EQ("2000-01-01 00:00:00.990000", *accepted);
}

/**
 * @test TIMESTAMP2 parsing - basic
 */
TEST_F(DateTimeParsingTest, Timestamp2BasicParsing) {
  // Test case: Unix timestamp 1732545600 (2024-11-25 12:00:00 UTC)
  auto timestamp_bytes = EncodeTimestamp2(1732545600);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTimestamp2, 0);
  auto buffer = CreateDateTimeEvent(table_meta, timestamp_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2024-11-25 14:40:00", ColumnText(result->front(), "dt_col"));
}

/**
 * @test TIMESTAMP2 parsing - with microseconds
 */
TEST_F(DateTimeParsingTest, Timestamp2WithMicroseconds) {
  // Test case: 1732545600.123456
  auto timestamp_bytes = EncodeTimestamp2(1732545600, 6, 123456);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTimestamp2, 6);
  auto buffer = CreateDateTimeEvent(table_meta, timestamp_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2024-11-25 14:40:00.123456", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, ZeroTimestampMatchesSnapshotCanonicalText) {
  const std::array<unsigned char, 4> zero_timestamp{};

  auto legacy = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kTimestamp), zero_timestamp.data(), 0,
                                            false, zero_timestamp.data() + zero_timestamp.size(), false);
  ASSERT_TRUE(legacy.has_value()) << legacy.error().message();
  EXPECT_EQ(*legacy, CanonicalizeColumnValue("0000-00-00 00:00:00", CanonicalValueKind::kTemporal));

  std::array<unsigned char, 7> zero_timestamp2{};
  auto modern = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kTimestamp2), zero_timestamp2.data(), 6,
                                            false, zero_timestamp2.data() + zero_timestamp2.size(), false);
  ASSERT_TRUE(modern.has_value()) << modern.error().message();
  EXPECT_EQ(*modern, CanonicalizeColumnValue("0000-00-00 00:00:00.000000", CanonicalValueKind::kTemporal));
}

TEST_F(DateTimeParsingTest, FractionInTheFirstSecondOf1970IsAnInstant) {
  std::array<unsigned char, 7> first_microsecond{};
  first_microsecond.back() = 1;

  auto result = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kTimestamp2), first_microsecond.data(), 6,
                                            false, first_microsecond.data() + first_microsecond.size(), false);

  ASSERT_TRUE(result.has_value()) << result.error().message();
  EXPECT_EQ(*result, CanonicalizeColumnValue("1970-01-01 00:00:00.000001", CanonicalValueKind::kTemporal));
}

TEST_F(DateTimeParsingTest, Timestamp2Precision1UsesMySQLStoredByteScale) {
  auto timestamp_bytes = EncodeTimestamp2(1732545600);
  timestamp_bytes.push_back(0x0A);  // MySQL stores .1 as 10 in the single fractional byte.
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kTimestamp2, 1);
  auto buffer = CreateDateTimeEvent(table_meta, timestamp_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2024-11-25 14:40:00.100000", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, TemporalBinlogValuesMatchCanonicalSnapshotText) {
  struct Case {
    ColumnType type;
    uint16_t metadata;
    std::vector<unsigned char> encoded;
    std::string snapshot;
  };
  const std::vector<Case> cases = {
      {ColumnType::kDatetime2, 6, EncodeDatetime2(1960, 1, 1, 0, 0, 0, 6, 123456), "1960-01-01 00:00:00.123456"},
      {ColumnType::kTimestamp2, 6, EncodeTimestamp2(1704153600, 6, 654321), "2024-01-02 00:00:00.654321"},
      {ColumnType::kTime2, 6, EncodeTime2(10, 20, 30, true, 6, 654321), "-10:20:30.654321"},
  };

  for (const auto& test_case : cases) {
    auto decoded =
        internal::DecodeColumnValue(static_cast<uint8_t>(test_case.type), test_case.encoded.data(), test_case.metadata,
                                    false, test_case.encoded.data() + test_case.encoded.size(), false);
    ASSERT_TRUE(decoded.has_value()) << test_case.snapshot;
    EXPECT_EQ(*decoded, CanonicalizeColumnValue(test_case.snapshot, mygramdb::mysql::CanonicalValueKind::kTemporal));
  }
}

/**
 * @test DATE parsing
 */
TEST_F(DateTimeParsingTest, DateParsing) {
  // Test case: 2025-11-25
  auto date_bytes = EncodeDate(2025, 11, 25);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDate, 0);
  auto buffer = CreateDateTimeEvent(table_meta, date_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2025-11-25", ColumnText(result->front(), "dt_col"));
}

TEST_F(DateTimeParsingTest, DateRejectsOutOfRangeComponents) {
  auto date_bytes = EncodeDate(2025, 13, 1);

  auto result = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kDate), date_bytes.data(), 0,
                                            /*is_null=*/false, date_bytes.data() + date_bytes.size(),
                                            /*is_unsigned=*/false);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

TEST_F(DateTimeParsingTest, OldDatetimeRejectsOutOfRangeComponents) {
  auto datetime_bytes = EncodeDatetime(2025, 13, 1, 12, 0, 0);

  auto result = internal::DecodeColumnValue(static_cast<uint8_t>(ColumnType::kDatetime), datetime_bytes.data(), 0,
                                            /*is_null=*/false, datetime_bytes.data() + datetime_bytes.size(),
                                            /*is_unsigned=*/false);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kMySQLInvalidMetadata, result.error().code());
}

/**
 * @test DATE parsing - leap year
 */
TEST_F(DateTimeParsingTest, DateLeapYear) {
  // Test case: 2024-02-29 (leap year)
  auto date_bytes = EncodeDate(2024, 2, 29);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDate, 0);
  auto buffer = CreateDateTimeEvent(table_meta, date_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("2024-02-29", ColumnText(result->front(), "dt_col"));
}

/**
 * @test DATETIME2 bug reproduction - the original bug case
 *
 * This test reproduces the bug where 2025-11-25 14:30:00 was being
 * parsed as 0110-00-25 14:30:00 due to missing offset and wrong
 * bit extraction (was using bitwise instead of ym/13, ym%13).
 */
TEST_F(DateTimeParsingTest, Datetime2BugReproduction) {
  // The exact case from the bug report
  auto datetime_bytes = EncodeDatetime2(2025, 11, 25, 14, 30, 0);
  auto table_meta = CreateDateTimeTableMeta(ColumnType::kDatetime2, 0);
  auto buffer = CreateDateTimeEvent(table_meta, datetime_bytes);

  auto result =
      ParseWriteRowsEvent(buffer.data(), buffer.size(), &table_meta, "id", "", mybinlog::EventType::kWriteRowsEventV1);

  ASSERT_TRUE(result.has_value());
  // Before fix: was "0110-00-25 14:30:00" (year=110, month=0)
  // After fix: should be "2025-11-25 14:30:00"
  EXPECT_EQ("2025-11-25 14:30:00", ColumnText(result->front(), "dt_col"));
}

#endif  // USE_MYSQL
