/**
 * @file display_string.h
 * @brief Escaping for configuration values printed on a line of their own
 */

#pragma once

#include <string>

namespace mygramdb::config {

/**
 * @brief Escape quotes, backslashes and control characters as JSON does, without surrounding quotes.
 *
 * The result never contains a line break; invalid UTF-8 becomes U+FFFD.
 */
[[nodiscard]] std::string EscapeDisplayString(const std::string& value);

}  // namespace mygramdb::config
