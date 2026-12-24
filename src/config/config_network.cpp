/**
 * @file config_network.cpp
 * @brief Checks on how far the configured listeners are reachable
 */

#include <arpa/inet.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>

#include "config/config.h"
#include "config/config_internal.h"
#include "utils/network_utils.h"

namespace mygramdb::config {

namespace {

bool IsUniversalCidr(const std::string& cidr_string) {
  const auto cidr = mygram::utils::CIDR::Parse(cidr_string);
  return cidr.has_value() && cidr->prefix_length == 0;
}

bool IsLoopbackBind(const std::string& bind) {
  if (bind == "localhost") {
    return true;
  }

  struct in_addr ipv4 = {};
  if (inet_pton(AF_INET, bind.c_str(), &ipv4) == 1) {
    return (ntohl(ipv4.s_addr) & 0xFF000000U) == 0x7F000000U;
  }

  const auto scope_pos = bind.find('%');
  const std::string ipv6_text = bind.substr(0, scope_pos);
  struct in6_addr ipv6 = {};
  if (inet_pton(AF_INET6, ipv6_text.c_str(), &ipv6) != 1) {
    return false;
  }
  if (IN6_IS_ADDR_LOOPBACK(&ipv6) != 0) {
    return true;
  }

  // Treat an IPv4-mapped loopback address as loopback as well. Dual-stack
  // listeners often use this spelling when IPv4 peers share an IPv6 socket.
  bool is_ipv4_mapped = true;
  for (size_t i = 0; i < 10; ++i) {
    is_ipv4_mapped = is_ipv4_mapped && ipv6.s6_addr[i] == 0;
  }
  is_ipv4_mapped = is_ipv4_mapped && ipv6.s6_addr[10] == 0xFF && ipv6.s6_addr[11] == 0xFF;
  if (!is_ipv4_mapped) {
    return false;
  }

  uint32_t mapped_ipv4 = 0;
  std::memcpy(&mapped_ipv4, &ipv6.s6_addr[12], sizeof(mapped_ipv4));
  return (ntohl(mapped_ipv4) & 0xFF000000U) == 0x7F000000U;
}

}  // namespace

namespace internal {

mygram::utils::Expected<void, mygram::utils::Error> ValidateNetworkExposure(const Config& config) {
  if (config.api.http.enable && config.api.http.enable_cors && config.api.http.cors_allow_origin.empty()) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kConfigInvalidValue,
        "api.http.cors_allow_origin must be set when api.http.enable_cors is true; refusing to default to '*'"));
  }

  if (config.api.admin_token.empty()) {
    // A configured Unix socket replaces the TCP listener, but the HTTP
    // listener is independent: it exposes the same administrative operations
    // and has to clear the token rule on its own.
    const bool tcp_is_public = config.api.unix_socket.path.empty() && !IsLoopbackBind(config.api.tcp.bind);
    const bool http_is_public = config.api.http.enable && !IsLoopbackBind(config.api.http.bind);
    if (tcp_is_public || http_is_public) {
      std::string exposed_fields;
      if (tcp_is_public && http_is_public) {
        exposed_fields = "api.tcp.bind and api.http.bind are";
      } else if (tcp_is_public) {
        exposed_fields = "api.tcp.bind is";
      } else {
        exposed_fields = "api.http.bind is";
      }
      return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
          mygram::utils::ErrorCode::kConfigInvalidValue,
          "api.admin_token must be configured when " + exposed_fields +
              " not loopback; bind every listener to loopback, disable api.http.enable, or use a Unix socket for "
              "local-only administration"));
    }
  }

  const bool allows_everywhere =
      std::any_of(config.network.allow_cidrs.begin(), config.network.allow_cidrs.end(), IsUniversalCidr);
  if (!allows_everywhere) {
    return {};
  }

  const auto reject_public_bind =
      [](const std::string& bind,
         const std::string& field_name) -> mygram::utils::Expected<void, mygram::utils::Error> {
    if (IsLoopbackBind(bind)) {
      return {};
    }
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                 "network.allow_cidrs must not allow every address when " + field_name + " binds to '" +
                                     bind + "'. Bind the API to loopback or configure a restrictive CIDR allow list."));
  };

  // A configured Unix socket replaces the TCP listener, so its TCP bind is
  // not externally reachable.
  if (config.api.unix_socket.path.empty()) {
    if (auto result = reject_public_bind(config.api.tcp.bind, "api.tcp.bind"); !result) {
      return result;
    }
  }
  if (config.api.http.enable) {
    if (auto result = reject_public_bind(config.api.http.bind, "api.http.bind"); !result) {
      return result;
    }
  }
  return {};
}

}  // namespace internal

}  // namespace mygramdb::config
