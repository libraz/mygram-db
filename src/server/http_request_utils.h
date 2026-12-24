/**
 * @file http_request_utils.h
 * @brief Status codes and request helpers shared by the HTTP server's source files
 */

#pragma once

#include <httplib.h>

#include <cctype>
#include <string>
#include <string_view>

#include "utils/string_utils.h"

namespace mygramdb::server {

// HTTP status codes
inline constexpr int kHttpOk = 200;
inline constexpr int kHttpNoContent = 204;
inline constexpr int kHttpBadRequest = 400;
inline constexpr int kHttpUnauthorized = 401;
inline constexpr int kHttpForbidden = 403;
inline constexpr int kHttpNotFound = 404;
inline constexpr int kHttpUnsupportedMediaType = 415;
inline constexpr int kHttpTooManyRequests = 429;
inline constexpr int kHttpInternalServerError = 500;
inline constexpr int kHttpServiceUnavailable = 503;

inline constexpr std::string_view kTablesPrefix = "/tables/";

// Routes are single-segment `/tables/{identity}/...`, where {identity} is the
// qualified `database.table` or a bare `table` (resolved in single-db
// configs). Parsed from req.path directly rather than from req.matches or
// req.path_params: the search/count/facet routes use cpp-httplib's
// path-param matcher (no captures in req.matches) and the trailing
// primary-key route is dispatched by hand (see
// RouteDescriptor::manually_routed, populates neither), so hand-parsing is
// the one extraction that works the same way for every /tables/ route.
// Callers only reach here once the route's own match/dispatch has already
// confirmed the path starts with kTablesPrefix.
inline std::string ExtractRouteTableKey(const httplib::Request& req) {
  const std::string_view rest = std::string_view(req.path).substr(kTablesPrefix.size());
  const auto slash = rest.find('/');
  return std::string(slash == std::string_view::npos ? rest : rest.substr(0, slash));
}

inline std::string ExtractRoutePrimaryKey(const httplib::Request& req) {
  const std::string_view rest = std::string_view(req.path).substr(kTablesPrefix.size());
  const auto slash = rest.find('/');
  return slash == std::string_view::npos ? std::string() : std::string(rest.substr(slash + 1));
}

inline bool HasJsonContentType(const httplib::Request& req) {
  const std::string content_type = req.get_header_value("Content-Type");
  const auto media_type_end = content_type.find(';');
  const auto media_type_length = media_type_end == std::string::npos ? content_type.size() : media_type_end;
  std::string_view media_type(content_type.data(), media_type_length);
  while (!media_type.empty() && std::isspace(static_cast<unsigned char>(media_type.front()))) {
    media_type.remove_prefix(1);
  }
  while (!media_type.empty() && std::isspace(static_cast<unsigned char>(media_type.back()))) {
    media_type.remove_suffix(1);
  }
  return mygram::utils::EqualsAsciiCaseInsensitive(media_type, "application/json");
}

}  // namespace mygramdb::server
