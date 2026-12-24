/**
 * @file row_data_test_helpers.h
 * @brief Test helper: read a decoded row's column as text
 */

#pragma once

#include <string>

#include "mysql/rows_parser.h"

namespace mygramdb::mysql {

/// A column's decoded text, empty when the row does not carry it.
inline std::string ColumnText(const RowData& row, const std::string& column_name) {
  const std::string* value = row.FindColumnValue(column_name);
  return value == nullptr ? std::string{} : *value;
}

}  // namespace mygramdb::mysql
