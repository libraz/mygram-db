/**
 * @file dump_file_writer.h
 * @brief Steps that saving a dump takes in every format version
 */

#pragma once

#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "index/index.h"
#include "storage/document_store.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::storage::dump_internal {

using mygram::utils::Error;
using mygram::utils::Expected;

/**
 * Refuse a GTID, a table count or a table name that the reader would reject, before any byte reaches the filesystem.
 * @p format_name is the dump format named in the errors.
 */
Expected<void, Error> ValidateDumpInputs(
    const std::string& gtid,
    const std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts,
    std::string_view format_name);

}  // namespace mygramdb::storage::dump_internal
