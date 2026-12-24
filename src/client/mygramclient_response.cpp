/**
 * @file mygramclient_response.cpp
 * @brief Reading the parts of a server reply
 */

#include "client/mygramclient_response.h"

#include <array>
#include <cstdint>

#include "client/wire_quoting.h"
#include "server/protocol_constants.h"
#include "utils/numeric_parse.h"

using namespace mygram::utils;

namespace mygramdb::client {

namespace proto = mygramdb::server::protocol;

std::optional<mygram::utils::Error> ParseServerErrorResponse(std::string_view response) {
  const auto frame = proto::ParseErrorFrame(response);
  if (!frame.has_value()) {
    return std::nullopt;
  }
  if (!frame->code.has_value()) {
    return MakeError(ErrorCode::kClientServerError, std::string(frame->message));
  }
  return MakeError(static_cast<ErrorCode>(*frame->code), std::string(frame->message));
}

namespace internal {

std::string TrimAsciiWhitespace(std::string_view value) {
  while (!value.empty() && detail::IsAsciiSpace(static_cast<unsigned char>(value.front()))) {
    value.remove_prefix(1);
  }
  while (!value.empty() && detail::IsAsciiSpace(static_cast<unsigned char>(value.back()))) {
    value.remove_suffix(1);
  }
  return std::string(value);
}

Expected<void, Error> CheckErrorResponse(const std::string& response) {
  if (auto error = ParseServerErrorResponse(response); error.has_value()) {
    return MakeUnexpected(std::move(*error));
  }
  return {};
}

std::vector<std::pair<std::string, std::string>> ParseColonKeyValueLines(const std::string& str) {
  std::vector<std::pair<std::string, std::string>> pairs;
  size_t pos = 0;
  while (pos < str.size()) {
    size_t end = str.find('\n', pos);
    std::string_view line;
    if (end == std::string::npos) {
      line = std::string_view(str).substr(pos);
      pos = str.size();
    } else {
      line = std::string_view(str).substr(pos, end - pos);
      pos = end + 1;
    }
    // Strip optional trailing '\r'
    if (!line.empty() && line.back() == '\r') {
      line.remove_suffix(1);
    }
    if (line.empty() || line.front() == '#') {
      continue;
    }
    size_t colon = line.find(':');
    if (colon == std::string_view::npos) {
      continue;
    }
    std::string key = TrimAsciiWhitespace(line.substr(0, colon));
    std::string value = TrimAsciiWhitespace(line.substr(colon + 1));
    if (key.empty()) {
      continue;
    }
    pairs.emplace_back(std::move(key), std::move(value));
  }
  return pairs;
}

Expected<CacheStatistics, Error> ParseCacheStatisticsResponse(const std::string& response) {
  CacheStatistics stats;
  bool saw_enabled = false;
  bool saw_total_queries = false;

  auto parse_uint = [](const std::string& key, const std::string& value) -> Expected<uint64_t, Error> {
    auto parsed = mygram::utils::ParseNumeric<uint64_t>(value);
    if (!parsed) {
      return MakeUnexpected(
          MakeError(ErrorCode::kClientInvalidResponse, "Invalid CACHE STATS integer for '" + key + "': " + value));
    }
    return *parsed;
  };
  auto parse_double = [](const std::string& key, const std::string& value) -> Expected<double, Error> {
    auto parsed = mygram::utils::ParseNumeric<double>(value);
    if (!parsed) {
      return MakeUnexpected(
          MakeError(ErrorCode::kClientInvalidResponse, "Invalid CACHE STATS number for '" + key + "': " + value));
    }
    return *parsed;
  };
  using UintField = uint64_t CacheStatistics::*;
  static constexpr std::array<std::pair<std::string_view, UintField>, 20> kUintFields{{
      {"total_queries", &CacheStatistics::total_queries},
      {"cache_hits", &CacheStatistics::cache_hits},
      {"cache_misses", &CacheStatistics::cache_misses},
      {"current_entries", &CacheStatistics::current_entries},
      {"current_memory_bytes", &CacheStatistics::current_memory_bytes},
      {"invalidation_index_memory_bytes", &CacheStatistics::invalidation_index_memory_bytes},
      {"invalidation_queue_memory_bytes", &CacheStatistics::invalidation_queue_memory_bytes},
      {"accounted_memory_bytes", &CacheStatistics::accounted_memory_bytes},
      {"evictions", &CacheStatistics::evictions},
      {"ttl_expirations", &CacheStatistics::ttl_expirations},
      {"rejection_count", &CacheStatistics::rejection_count},
      {"rejection_oversize", &CacheStatistics::rejection_oversize},
      {"rejection_memory_budget", &CacheStatistics::rejection_memory_budget},
      {"rejection_duplicate", &CacheStatistics::rejection_duplicate},
      {"stale_entry_removals", &CacheStatistics::stale_entry_removals},
      {"decompression_failures", &CacheStatistics::decompression_failures},
      {"stale_lru_entries", &CacheStatistics::stale_lru_entries},
      {"invalidations_immediate", &CacheStatistics::invalidations_immediate},
      {"invalidations_deferred", &CacheStatistics::invalidations_deferred},
      {"invalidations_batches", &CacheStatistics::invalidations_batches},
  }};

  for (const auto& [key, value] : ParseColonKeyValueLines(response)) {
    if (key == "enabled") {
      if (value != "true" && value != "false") {
        return MakeUnexpected(
            MakeError(ErrorCode::kClientInvalidResponse, "Invalid CACHE STATS boolean for 'enabled': " + value));
      }
      stats.enabled = value == "true";
      saw_enabled = true;
      continue;
    }

    bool parsed_uint = false;
    for (const auto& [field_name, member] : kUintFields) {
      if (key != field_name) {
        continue;
      }
      auto parsed = parse_uint(key, value);
      if (!parsed) {
        return MakeUnexpected(parsed.error());
      }
      stats.*member = *parsed;
      saw_total_queries = saw_total_queries || key == "total_queries";
      parsed_uint = true;
      break;
    }
    if (parsed_uint) {
      continue;
    }

    if (key == "hit_rate" || key == "avg_cache_hit_time_ms" || key == "avg_cache_miss_time_ms" ||
        key == "total_time_saved_ms") {
      auto parsed = parse_double(key, value);
      if (!parsed) {
        return MakeUnexpected(parsed.error());
      }
      if (key == "hit_rate") {
        stats.hit_rate = *parsed;
      } else if (key == "avg_cache_hit_time_ms") {
        stats.avg_cache_hit_time_ms = *parsed;
      } else if (key == "avg_cache_miss_time_ms") {
        stats.avg_cache_miss_time_ms = *parsed;
      } else {
        stats.total_time_saved_ms = *parsed;
      }
    }
  }

  if (!saw_enabled || !saw_total_queries) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientInvalidResponse, "CACHE STATS response is missing required fields"));
  }
  return stats;
}

namespace {

/**
 * @brief Strip a trailing "ms" suffix from a numeric time string
 *
 * The server emits time-valued debug fields as "1.234ms"; this helper
 * removes the suffix so the remainder can be parsed by ParseNumeric<double>.
 */
std::string StripMillisecondSuffix(const std::string& value) {
  constexpr std::string_view kMs = "ms";
  if (value.size() >= kMs.size() && value.compare(value.size() - kMs.size(), kMs.size(), kMs) == 0) {
    return TrimAsciiWhitespace(std::string_view(value).substr(0, value.size() - kMs.size()));
  }
  return value;
}

}  // namespace

std::optional<DebugInfo> ParseDebugInfo(const std::string& debug_block) {
  auto pairs = ParseColonKeyValueLines(debug_block);
  if (pairs.empty()) {
    return std::nullopt;
  }

  DebugInfo info;
  for (const auto& [key, value] : pairs) {
    if (key == "query_time") {
      info.query_time_ms = mygram::utils::ParseNumeric<double>(StripMillisecondSuffix(value)).value_or(0.0);
    } else if (key == "index_time") {
      info.index_time_ms = mygram::utils::ParseNumeric<double>(StripMillisecondSuffix(value)).value_or(0.0);
    } else if (key == "filter_time") {
      info.filter_time_ms = mygram::utils::ParseNumeric<double>(StripMillisecondSuffix(value)).value_or(0.0);
    } else if (key == "terms") {
      info.terms = mygram::utils::ParseNumeric<uint32_t>(value).value_or(0);
    } else if (key == "ngrams") {
      info.ngrams = mygram::utils::ParseNumeric<uint32_t>(value).value_or(0);
    } else if (key == "candidates") {
      info.candidates = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "after_intersection") {
      info.after_intersection = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "after_not") {
      info.after_not = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "after_filters") {
      info.after_filters = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "final") {
      info.final = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "optimization") {
      info.optimization = value;
    }
    // Unknown keys (e.g. sort, limit, offset, cache_*, highlight) are ignored.
  }

  return info;
}

std::pair<std::string, std::string> SplitDebugBlock(const std::string& response) {
  size_t pos = response.find("\r\n\r\n");
  if (pos == std::string::npos) {
    return {response, std::string()};
  }
  return {response.substr(0, pos), response.substr(pos + 4)};
}

std::optional<std::vector<std::pair<std::string, std::string>>> ParseKeyValuePairs(std::string_view str) {
  std::vector<std::pair<std::string, std::string>> pairs;
  size_t pos = 0;
  while (pos < str.size()) {
    while (pos < str.size() && detail::IsAsciiSpace(static_cast<unsigned char>(str[pos]))) {
      ++pos;
    }
    const size_t key_start = pos;
    while (pos < str.size() && str[pos] != '=' && !detail::IsAsciiSpace(static_cast<unsigned char>(str[pos]))) {
      ++pos;
    }
    if (pos >= str.size() || str[pos] != '=') {
      continue;
    }

    std::string key(str.substr(key_start, pos - key_start));
    ++pos;  // skip '='

    std::string value;
    // An empty value is always quoted on the wire, so a bare '=' before whitespace is an empty bare token.
    if (pos < str.size() && !detail::IsAsciiSpace(static_cast<unsigned char>(str[pos])) &&
        !detail::ParseWireToken(str, pos, value)) {
      return std::nullopt;
    }

    if (!key.empty()) {
      pairs.emplace_back(std::move(key), std::move(value));
    }
  }

  return pairs;
}

}  // namespace internal
}  // namespace mygramdb::client
