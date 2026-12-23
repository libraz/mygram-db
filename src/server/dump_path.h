/**
 * @file dump_path.h
 * @brief Resolution of dump file paths against the dump directory
 */

#pragma once

#include <string>

#include "utils/error.h"
#include "utils/expected.h"
#include "utils/safe_path.h"

namespace mygramdb::server {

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
  return mygram::utils::ResolveSafePath(filepath, dump_dir, /*allowed_extensions=*/{},
                                        /*base_dir_label=*/"dump directory");
}

}  // namespace mygramdb::server
