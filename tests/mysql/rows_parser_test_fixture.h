/**
 * @file rows_parser_test_fixture.h
 * @brief Fixture that builds WRITE_ROWS events for the rows parser tests
 */

#pragma once

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "mysql/rows_parser.h"
#include "mysql/table_metadata.h"
#include "row_data_test_helpers.h"

#ifdef USE_MYSQL

namespace mygramdb::mysql {

class RowsParserTest : public ::testing::Test {
 protected:
  // Helper function to create a simple WRITE_ROWS event buffer
  std::vector<unsigned char> CreateWriteRowsEvent(const TableMetadata& table_meta,
                                                  const std::vector<std::vector<std::string>>& rows) {
    std::vector<unsigned char> buffer;

    // Common header (19 bytes) - simplified
    // We'll fill in event_size later at bytes [9-12]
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

    // Body: columns_present bitmap (all columns present)
    size_t bitmap_size = (col_count + 7) / 8;
    for (size_t i = 0; i < bitmap_size; i++) {
      buffer.push_back(0xFF);  // All bits set
    }

    // Body: rows
    for (const auto& row : rows) {
      // NULL bitmap (no NULLs for simplicity)
      for (size_t i = 0; i < bitmap_size; i++) {
        buffer.push_back(0x00);
      }

      // Row data
      for (size_t col_idx = 0; col_idx < col_count; col_idx++) {
        const auto& col_meta = table_meta.columns[col_idx];
        const std::string& value = row[col_idx];

        switch (col_meta.type) {
          case ColumnType::kLong: {
            // 4 bytes, little-endian
            int32_t int_val = std::stoi(value);
            buffer.push_back(int_val & 0xFF);
            buffer.push_back((int_val >> 8) & 0xFF);
            buffer.push_back((int_val >> 16) & 0xFF);
            buffer.push_back((int_val >> 24) & 0xFF);
            break;
          }

          case ColumnType::kLongLong: {
            // 8 bytes, little-endian
            int64_t long_val = std::stoll(value);
            for (int i = 0; i < 8; i++) {
              buffer.push_back((long_val >> (i * 8)) & 0xFF);
            }
            break;
          }

          case ColumnType::kVarchar: {
            // Length (1 or 2 bytes) + data
            size_t str_len = value.length();
            if (col_meta.metadata > 255) {
              // 2 byte length
              buffer.push_back(str_len & 0xFF);
              buffer.push_back((str_len >> 8) & 0xFF);
            } else {
              // 1 byte length
              buffer.push_back(static_cast<unsigned char>(str_len));
            }
            for (char c : value) {
              buffer.push_back(static_cast<unsigned char>(c));
            }
            break;
          }

          case ColumnType::kBlob: {
            // Length bytes (1-4) + data
            size_t str_len = value.length();
            switch (col_meta.metadata) {
              case 1:  // TINYTEXT
                buffer.push_back(static_cast<unsigned char>(str_len));
                break;
              case 2:  // TEXT
                buffer.push_back(str_len & 0xFF);
                buffer.push_back((str_len >> 8) & 0xFF);
                break;
              case 3:  // MEDIUMTEXT
                buffer.push_back(str_len & 0xFF);
                buffer.push_back((str_len >> 8) & 0xFF);
                buffer.push_back((str_len >> 16) & 0xFF);
                break;
              case 4:  // LONGTEXT
                buffer.push_back(str_len & 0xFF);
                buffer.push_back((str_len >> 8) & 0xFF);
                buffer.push_back((str_len >> 16) & 0xFF);
                buffer.push_back((str_len >> 24) & 0xFF);
                break;
            }
            for (char c : value) {
              buffer.push_back(static_cast<unsigned char>(c));
            }
            break;
          }

          default:
            // Unsupported type
            break;
        }
      }
    }

    // Add 4-byte checksum placeholder (required even when checksums disabled)
    // Parser expects: event_size = header + data + 4-byte checksum
    buffer.push_back(0);
    buffer.push_back(0);
    buffer.push_back(0);
    buffer.push_back(0);

    // Now fill in event_size at bytes [9-12] (total buffer size)
    uint32_t event_size = buffer.size();
    buffer[9] = event_size & 0xFF;
    buffer[10] = (event_size >> 8) & 0xFF;
    buffer[11] = (event_size >> 16) & 0xFF;
    buffer[12] = (event_size >> 24) & 0xFF;

    return buffer;
  }

  /**
   * @brief Create a WRITE_ROWS event buffer with a single row
   *
   * @param table_meta Table metadata
   * @param row_data Raw row data bytes (already encoded)
   * @param null_bitmap NULL bitmap bytes
   * @return Event buffer
   */
  std::vector<unsigned char> CreateWriteRowsEventRaw(const TableMetadata& table_meta,
                                                     const std::vector<unsigned char>& row_data,
                                                     const std::vector<unsigned char>& null_bitmap) {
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

    // Body: columns_present bitmap (all columns present)
    size_t bitmap_size = (col_count + 7) / 8;
    for (size_t i = 0; i < bitmap_size; i++) {
      buffer.push_back(0xFF);
    }

    // Row: NULL bitmap
    for (unsigned char b : null_bitmap) {
      buffer.push_back(b);
    }

    // Row data
    for (unsigned char b : row_data) {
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
   * @brief Encode a 32-bit integer to little-endian bytes
   */
  std::vector<unsigned char> EncodeInt32(int32_t val) {
    return {static_cast<unsigned char>(val & 0xFF), static_cast<unsigned char>((val >> 8) & 0xFF),
            static_cast<unsigned char>((val >> 16) & 0xFF), static_cast<unsigned char>((val >> 24) & 0xFF)};
  }

  /**
   * @brief Encode a 64-bit integer to little-endian bytes
   */
  std::vector<unsigned char> EncodeInt64(int64_t val) {
    std::vector<unsigned char> result;
    for (int i = 0; i < 8; i++) {
      result.push_back((val >> (i * 8)) & 0xFF);
    }
    return result;
  }

  /**
   * @brief Encode a FLOAT to little-endian bytes
   */
  std::vector<unsigned char> EncodeFloat(float val) {
    std::vector<unsigned char> result(4);
    memcpy(result.data(), &val, 4);
    return result;
  }

  /**
   * @brief Encode a DOUBLE to little-endian bytes
   */
  std::vector<unsigned char> EncodeDouble(double val) {
    std::vector<unsigned char> result(8);
    memcpy(result.data(), &val, 8);
    return result;
  }
};

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
