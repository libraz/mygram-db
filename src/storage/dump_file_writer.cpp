/**
 * @file dump_file_writer.cpp
 * @brief Steps that saving a dump takes in every format version
 */

#include "storage/dump_file_writer.h"

#include <filesystem>
#include <system_error>

#include "server/log_field_names.h"
#include "storage/dump_format_limits.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_internal {

using mygram::utils::ErrorCode;
using mygram::utils::LogStorageError;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;
using mygram::utils::StructuredLog;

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
    if (context.first == nullptr || context.second == nullptr) {
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageDumpWriteError, "Cannot save null table context: " + table_name));
    }
    if (table_name.size() > dump_format_limits::container::kMaxTableContextNameLength) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                      "Table context name length " + std::to_string(table_name.size()) +
                                          " exceeds maximum " +
                                          std::to_string(dump_format_limits::container::kMaxTableContextNameLength)));
    }
  }
  return {};
}

Expected<int, Error> OpenDumpTempFile(mygram::utils::AtomicFileWriter& writer, const std::string& filepath) {
  const auto& temp_filepath = writer.GetTempPath();

  // Ensure parent directory exists
  std::filesystem::path file_path(filepath);
  std::filesystem::path parent_dir = file_path.parent_path();

  if (!parent_dir.empty() && !std::filesystem::exists(parent_dir)) {
    std::error_code error_code;
    if (!std::filesystem::create_directories(parent_dir, error_code)) {
      LogStorageError("create_directory", parent_dir.string(), error_code.message());
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    StructuredLog()
        .Event("dump_directory_created")
        .Field(server::log_fields::kFieldFilepath, parent_dir.string())
        .Info();
  }

  // SECURITY: Validate dump directory exists and is not itself a symlink
  // Note: We allow symlinks in parent paths (like /var -> /private/var on macOS)
  // but not in the final directory component
  if (!parent_dir.empty() && std::filesystem::exists(parent_dir)) {
    if (std::filesystem::is_symlink(parent_dir)) {
      StructuredLog()
          .Event("storage_security_error")
          .Field("type", "symlink_directory")
          .Field("filepath", parent_dir.string())
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
  }

  // SECURITY: Check if final path is a symlink before opening
  std::error_code error_code;
  // SECURITY: Reject symlinks regardless of whether target exists (prevent TOCTOU attacks)
  // Note: is_symlink() uses symlink_status() which checks the link itself, not the target
  if (std::filesystem::is_symlink(filepath, error_code)) {
    StructuredLog().Event("storage_security_error").Field("type", "symlink_file").Field("filepath", filepath).Error();
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }

  // Remove any existing temp file
  std::filesystem::remove(temp_filepath, error_code);

  // SECURITY: The temp is created O_EXCL | O_NOFOLLOW with mode 600 and verified owned by this user
  auto created_temp = writer.CreateDumpTempFile();
  if (!created_temp) {
    LogStorageError("create_temp_file", temp_filepath, created_temp.error().message());
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }
  return *created_temp;
}

}  // namespace mygramdb::storage::dump_internal
