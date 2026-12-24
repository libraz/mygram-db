/**
 * @file http_server_test_helpers.h
 * @brief Shared helpers of the HTTP server tests
 */

#pragma once

#include <cstdint>
#include <string>

namespace mygramdb {
namespace server {

inline std::string LoopbackUrl(uint16_t port) {
  return "http://127.0.0.1:" + std::to_string(port);
}

}  // namespace server
}  // namespace mygramdb
