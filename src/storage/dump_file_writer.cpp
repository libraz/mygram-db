/**
 * @file dump_file_writer.cpp
 * @brief Steps that saving a dump takes in every format version
 */

#include "storage/dump_file_writer.h"

#include "storage/dump_format_limits.h"

namespace mygramdb::storage::dump_internal {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

Expected<void, Error> ValidateDumpInputs(
    const std::string& gtid,
    const std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts,
    std::string_view format_name) {
  if (gtid.size() > dump_format_limits::container::kMaxGtidLength) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    std::string(format_name) + " GTID length exceeds maximum allowed " +
                                        std::to_string(dump_format_limits::container::kMaxGtidLength)));
  }
  if (table_contexts.size() > dump_format_limits::config::kMaxTableCount) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Serialized table context count " +
                                                         std::to_string(table_contexts.size()) + " exceeds maximum " +
                                                         std::to_string(dump_format_limits::config::kMaxTableCount)));
  }
  for (const auto& [table_name, context] : table_contexts) {
    (void)context;
    if (table_name.size() > dump_format_limits::container::kMaxTableContextNameLength) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                      "Table context name length " + std::to_string(table_name.size()) +
                                          " exceeds maximum " +
                                          std::to_string(dump_format_limits::container::kMaxTableContextNameLength)));
    }
  }
  return {};
}

}  // namespace mygramdb::storage::dump_internal
