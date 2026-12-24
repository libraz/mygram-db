/**
 * @file binlog_reader_internal.h
 * @brief Internal declarations shared by the reader and the binlog streams
 *
 * This header is not part of the public API. It provides shared constants
 * and helpers between binlog_reader.cpp, binlog_reader_utils.cpp and the
 * binlog stream sources.
 */

#pragma once

#ifdef USE_MYSQL

#include <chrono>
#include <cstdint>

#include "mysql/connection.h"

namespace mygramdb::mysql {

/// MySQL error code: binlog position has been purged
constexpr unsigned int kMySQLErrBinlogPurged = 1236;

namespace internal {

/// Read timeout of the binlog and the metadata connection, in place of mysql.read_timeout_ms. The reader and the
/// worker check for a stop after each read returns, so this bounds how long Stop() waits for them.
constexpr uint32_t kBinlogReadTimeoutSec = 5;

/// The system clock in whole seconds since the Unix epoch.
inline int64_t UnixSecondsNow() {
  return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

/// Create a sub-config from a source, optionally overriding the read timeout.
/// @param src Source connection config
/// @param read_timeout_override If non-zero, overrides the read timeout
inline Connection::Config MakeSubConfig(const Connection::Config& src, uint32_t read_timeout_override = 0) {
  Connection::Config dst = src;
  if (read_timeout_override > 0) {
    dst.read_timeout = read_timeout_override;
  }
  return dst;
}

}  // namespace internal

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
