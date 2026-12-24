/**
 * @file dump_path.h
 * @brief Resolution of dump file paths against the dump directory
 */

#pragma once

#include <filesystem>
#include <string>
#include <system_error>

#include "utils/error.h"
#include "utils/expected.h"
#include "utils/safe_path.h"

namespace mygramdb::server {

/**
 * @brief Resolve the configured dump directory, which may be a symlink
 *
 * @return Canonical path of @p dump_dir, or @p dump_dir unchanged when it does not exist
 */
inline std::string ResolveDumpDirectory(const std::string& dump_dir) {
  std::error_code error;
  const auto resolved = std::filesystem::canonical(dump_dir, error);
  return error ? dump_dir : resolved.string();
}

/**
 * @brief Resolve a dump file path, explicit or the configured default
 *
 * Every path that reads or writes a dump goes through here, so a path one of
 * them reports is a path the others accept.
 *
 * @param filepath Absolute path, or a path relative to @p dump_dir
 * @param dump_dir Dump directory; must exist
 * @return Canonical absolute path inside @p dump_dir, or kInvalidArgument
 */
inline mygram::utils::Expected<std::string, mygram::utils::Error> ResolveDumpFilepath(const std::string& filepath,
                                                                                      const std::string& dump_dir) {
  return mygram::utils::ResolveSafePath(filepath, ResolveDumpDirectory(dump_dir), /*allowed_extensions=*/{},
                                        /*base_dir_label=*/"dump directory");
}

}  // namespace mygramdb::server
