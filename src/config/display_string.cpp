/**
 * @file display_string.cpp
 * @brief Escaping for configuration values printed on a line of their own
 */

#include "config/display_string.h"

#include <nlohmann/json.hpp>
#include <string>

namespace mygramdb::config {

std::string EscapeDisplayString(const std::string& value) {
  const std::string quoted = nlohmann::json(value).dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
  return quoted.substr(1, quoted.size() - 2);
}

}  // namespace mygramdb::config
