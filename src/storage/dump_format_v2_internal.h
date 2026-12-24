/**
 * @file dump_format_v2_internal.h
 * @brief Checks shared by the reader and the verifier of dump format V2
 *
 * Not part of the public API.
 */

#pragma once

#include <cstdint>
#include <istream>

#include "storage/dump_format_v2.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::storage::dump_internal {

/**
 * @brief Check the header fields every V2 dump must carry: size, file size, section count and the CRC flag
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateHeaderIntegrityFields(const dump_v2::HeaderV2& header);

/**
 * @brief Check that the last section ends exactly at @p file_size
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateSectionStreamConsumed(std::istream& input_stream,
                                                                                  uint64_t file_size);

}  // namespace mygramdb::storage::dump_internal
