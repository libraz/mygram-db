/**
 * @file structured_log.h
 * @brief Structured logging utilities for JSON-formatted logs
 *
 * Provides helper functions for logging events in structured JSON format,
 * making it easier to parse logs programmatically for monitoring and analysis.
 */

#pragma once

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "utils/error.h"
#include "utils/namespace_compat.h"
#include "utils/string_utils.h"

namespace mygramdb::utils {

/**
 * @brief Maximum query / request length to log.
 *
 * Untrusted client input is truncated to this many bytes before being
 * placed into structured log fields. This bounds log volume on long requests
 * and limits the blast radius of log-injection sequences embedded in queries.
 */
constexpr size_t kMaxQueryLogLength = 200;

inline bool IsDebugLogEnabled() {
  return spdlog::should_log(spdlog::level::debug);
}

/**
 * @brief Log output format
 */
enum class LogFormat : std::uint8_t {
  JSON,  // {"event":"name","field":"value"} after the timestamp and level prefix
  TEXT,  // event=name field=value after the timestamp and level prefix
  JSONL  // The whole line is one object: {"time":...,"level":...,"event":"name","field":"value"}
};

/**
 * @brief Structured log builder for JSON or text-formatted logs
 *
 * Example usage:
 * @code
 * StructuredLog()
 *   .Event("binlog_error")
 *   .Field("type", "connection_lost")
 *   .Field("gtid", current_gtid)
 *   .Field("retry_count", retry_count)
 *   .Error();
 * @endcode
 *
 * Format can be changed globally via SetFormat():
 * @code
 * StructuredLog::SetFormat(LogFormat::TEXT);  // Switch to text format
 * @endcode
 */
class StructuredLog {
 public:
  StructuredLog() = default;

  /**
   * @brief Set global log format
   * Thread-safe: Uses atomic store with relaxed memory order
   */
  static void SetFormat(LogFormat format) { format_.store(format, std::memory_order_relaxed); }

  /**
   * @brief Get current log format
   * Thread-safe: Uses atomic load with relaxed memory order
   */
  static LogFormat GetFormat() { return format_.load(std::memory_order_relaxed); }

  /**
   * @brief Parse format string to LogFormat enum
   * @param format_str Format string ("json", "text" or "jsonl")
   * @return LogFormat enum value (defaults to JSON for unknown values)
   */
  static LogFormat ParseFormat(const std::string& format_str) {
    if (format_str == "text") {
      return LogFormat::TEXT;
    }
    if (format_str == "jsonl") {
      return LogFormat::JSONL;
    }
    return LogFormat::JSON;  // Default to JSON
  }

  /**
   * @brief Set event type
   */
  StructuredLog& Event(const std::string& event) {
    event_ = event;
    return *this;
  }

  /**
   * @brief Add string field (const char*)
   */
  StructuredLog& Field(std::string_view key, const char* value) {
    const char* safe_value = value != nullptr ? value : "";
    if (IsJsonBody()) {
      AddField(key, MakeJSONField(key, Escape(std::string(safe_value))));
    } else {
      AddField(key, MakeTextField(key, std::string(safe_value)));
    }
    return *this;
  }

  /**
   * @brief Add string field (std::string)
   */
  StructuredLog& Field(std::string_view key, const std::string& value) {
    if (IsJsonBody()) {
      AddField(key, MakeJSONField(key, Escape(value)));
    } else {
      AddField(key, MakeTextField(key, value));
    }
    return *this;
  }

  /**
   * @brief Add string field (std::string_view)
   */
  StructuredLog& Field(std::string_view key, std::string_view value) {
    if (IsJsonBody()) {
      AddField(key, MakeJSONField(key, Escape(std::string(value))));
    } else {
      AddField(key, MakeTextField(key, std::string(value)));
    }
    return *this;
  }

  /**
   * @brief Add signed integer field
   */
  template <typename T,
            typename std::enable_if_t<
                std::is_integral_v<T> && std::is_signed_v<T> && !std::is_same_v<std::remove_cv_t<T>, bool>, int> = 0>
  StructuredLog& Field(std::string_view key, T value) {
    std::string val_str = std::to_string(value);
    if (IsJsonBody()) {
      AddField(key, MakeJSONField(key, val_str, false));
    } else {
      AddField(key, MakeRawTextField(key, val_str));
    }
    return *this;
  }

  /**
   * @brief Add unsigned integer field
   */
  template <typename T,
            typename std::enable_if_t<
                std::is_integral_v<T> && std::is_unsigned_v<T> && !std::is_same_v<std::remove_cv_t<T>, bool>, int> = 0>
  StructuredLog& Field(std::string_view key, T value) {
    std::string val_str = std::to_string(value);
    if (IsJsonBody()) {
      AddField(key, MakeJSONField(key, val_str, false));
    } else {
      AddField(key, MakeRawTextField(key, val_str));
    }
    return *this;
  }

  /**
   * @brief Add double field
   */
  StructuredLog& Field(std::string_view key, double value) {
    // JSON has no literal for NaN or infinity; null is what the HTTP responses emit too.
    const bool json_null = IsJsonBody() && !std::isfinite(value);
    std::string val_str = json_null ? "null" : std::to_string(value);
    if (IsJsonBody()) {
      AddField(key, MakeJSONField(key, val_str, false));
    } else {
      AddField(key, MakeRawTextField(key, val_str));
    }
    return *this;
  }

  /**
   * @brief Add boolean field
   */
  StructuredLog& Field(std::string_view key, bool value) {
    std::string val_str = value ? "true" : "false";
    if (IsJsonBody()) {
      AddField(key, MakeJSONField(key, val_str, false));
    } else {
      AddField(key, MakeRawTextField(key, val_str));
    }
    return *this;
  }

  /**
   * @brief Add an Error object as two fields: "error" (message) and "error_code" (numeric).
   *
   * Shortcut for `.Field("error", err.message()).Field("error_code", static_cast<int64_t>(err.code()))`.
   * Pairs the human-readable error message with its numeric code so log aggregators can
   * group/filter on `error_code` even when message text varies.
   *
   * @param err Error object to log
   * @return Reference to *this for chaining
   */
  StructuredLog& FieldError(const mygram::utils::Error& err) {
    Field("error", err.message());
    Field("error_code", static_cast<int64_t>(err.code()));
    return *this;
  }

  /**
   * @brief Add message field (optional, for human-readable context)
   *
   * Shares its key with Field("message", ...); a line takes one of the two.
   */
  StructuredLog& Message(const std::string& message) {
    if (ClaimKey(kMessageKey)) {
      message_ = message;
    }
    return *this;
  }

  /**
   * @brief Log as error level
   */
  void Error() { Emit(spdlog::level::err); }

  /**
   * @brief Log as warning level
   */
  void Warn() { Emit(spdlog::level::warn); }

  /**
   * @brief Log as info level
   */
  void Info() { Emit(spdlog::level::info); }

  /**
   * @brief Log as debug level
   */
  void Debug() { Emit(spdlog::level::debug); }

  /**
   * @brief Log as trace level
   */
  void Trace() { Emit(spdlog::level::trace); }

  /**
   * @brief Log as critical level
   */
  void Critical() { Emit(spdlog::level::critical); }

  /**
   * @brief Whether a log message is a JSON object rather than plain text
   *
   * The line formatter merges such an object into a JSONL line and wraps any
   * other message as a string.
   */
  static bool IsJsonObject(const spdlog::source_loc& source) {
    return source.empty() && source.filename == kJsonObjectTag;
  }

  /**
   * @brief Rewrite a JSON body into the bytes the text format would have built
   *
   * For a line built before the text format came into force. The one loss is a
   * non-finite number, which the JSON body already holds as null.
   *
   * @param source Location of the message, as Emit() tagged it
   * @return nullopt when the message or its body is not what the builder produces
   */
  static std::optional<std::string> TextFromJsonBody(const spdlog::source_loc& source, std::string_view body) {
    if (!IsJsonObject(source)) {
      return std::nullopt;
    }
    if (body == "{}") {
      return std::string();
    }
    if (body.empty() || body.front() != '{') {
      return std::nullopt;
    }
    std::string text;
    size_t pos = 0;
    do {
      ++pos;  // The opening brace or a comma
      const auto key = TakeQuoted(body, pos);
      if (!key || pos >= body.size() || body[pos] != ':') {
        return std::nullopt;
      }
      ++pos;
      std::optional<std::string> field;
      if (pos < body.size() && body[pos] == '"') {
        const auto escaped = TakeQuoted(body, pos);
        const auto value = escaped ? Unescape(*escaped) : std::nullopt;
        if (value) {
          field = TextFromString(source, *key, *value);
        }
      } else {
        const size_t end = std::min(body.find_first_of(",}", pos), body.size());
        const std::string value(body.substr(pos, end - pos));
        pos = end;
        if (IsRawValue(value)) {
          field = MakeRawTextField(*key, value);
        }
      }
      if (!field) {
        return std::nullopt;
      }
      text += text.empty() ? "" : " ";
      text += *field;
    } while (pos < body.size() && body[pos] == ',');
    if (pos + 1 != body.size() || body[pos] != '}') {
      return std::nullopt;
    }
    return text;
  }

 private:
  static inline const char kJsonObjectTag[] = "json";        // NOLINT(modernize-avoid-c-arrays)
  static inline const char kMessageSetterTag[] = "message";  // NOLINT(modernize-avoid-c-arrays)

  /// The source location only tags the message for the formatter; line 0 keeps every spdlog pattern from printing it.
  spdlog::source_loc MakeTag() const {
    return {IsJsonBody() ? kJsonObjectTag : nullptr, 0, message_.empty() ? nullptr : kMessageSetterTag};
  }

  /// Whether Message() gave the message, which the text format always quotes, rather than Field().
  static bool HasSetterMessage(const spdlog::source_loc& source) { return source.funcname == kMessageSetterTag; }

  std::string event_;
  std::string message_;
  bool has_message_ = false;
  LogFormat format_snapshot_{GetFormat()};
  std::vector<std::string> fields_;
  static inline std::atomic<LogFormat> format_{LogFormat::JSON};  // Default to JSON (thread-safe)

  static constexpr std::string_view kMessageKey = "message";

  void AddField(std::string_view key, std::string rendered) {
    if (ClaimKey(key)) {
      fields_.push_back(std::move(rendered));
    }
  }

  /**
   * @brief Keep the keys that the line itself uses unique
   *
   * A repeated key is a caller's mistake: it asserts in a debug build, and in
   * a release build the later value is dropped so that the object stays valid.
   */
  bool ClaimKey(std::string_view key) {
    if (key == "time" || key == "level" || key == "event" || (key == kMessageKey && has_message_)) {
      assert(false && "log field repeats a key of the line");
      return false;
    }
    has_message_ = has_message_ || key == kMessageKey;
    return true;
  }

  bool IsJsonBody() const { return format_snapshot_ != LogFormat::TEXT; }

  /// Contents of the string literal at @p pos, still escaped; moves @p pos past its closing quote.
  static std::optional<std::string_view> TakeQuoted(std::string_view body, size_t& pos) {
    if (pos >= body.size() || body[pos] != '"') {
      return std::nullopt;
    }
    const size_t begin = pos + 1;
    for (size_t end = begin; end < body.size(); ++end) {
      if (body[end] == '\\') {
        ++end;
      } else if (body[end] == '"') {
        pos = end + 1;
        return body.substr(begin, end - begin);
      }
    }
    return std::nullopt;
  }

  /// Inverse of Escape(); nullopt for a string that Escape() does not produce.
  static std::optional<std::string> Unescape(std::string_view escaped) {
    constexpr size_t kHexDigits = 4;
    constexpr int kHexBase = 16;
    std::string value;
    value.reserve(escaped.size());
    for (size_t i = 0; i < escaped.size(); ++i) {
      if (escaped[i] != '\\') {
        value += escaped[i];
        continue;
      }
      if (++i == escaped.size()) {
        return std::nullopt;
      }
      switch (escaped[i]) {
        case 'b':
          value += '\b';
          break;
        case 'f':
          value += '\f';
          break;
        case 'n':
          value += '\n';
          break;
        case 'r':
          value += '\r';
          break;
        case 't':
          value += '\t';
          break;
        case 'u': {
          const std::string digits(escaped.substr(i + 1, kHexDigits));
          value += static_cast<char>(std::strtoul(digits.c_str(), nullptr, kHexBase));
          i += digits.size();
          break;
        }
        default:
          value += escaped[i];
      }
    }
    // Rejects every escape and byte that the switch above accepted too freely.
    if (Escape(value) != escaped) {
      return std::nullopt;
    }
    return value;
  }

  static bool IsRawValue(const std::string& value) {
    return value == "true" || value == "false" || value == "null" ||
           (!value.empty() && value.find_first_not_of("-.0123456789") == std::string::npos);
  }

  static std::string TextFromString(const spdlog::source_loc& source, std::string_view key, const std::string& value) {
    if (key == "event") {
      return MakeRawTextField(key, Escape(value));
    }
    if (key == kMessageKey && HasSetterMessage(source)) {
      return MakeQuotedTextField(key, value);
    }
    return MakeTextField(key, value);
  }

  void Emit(spdlog::level::level_enum level) const {
    if (!spdlog::should_log(level)) {
      return;
    }
    spdlog::log(MakeTag(), level, "{}", Build());
  }

  /**
   * @brief Build log string in selected format
   * Uses the format captured when this builder was constructed.
   */
  std::string Build() const {
    if (format_snapshot_ == LogFormat::TEXT) {
      return BuildText();
    }
    return BuildJSON();
  }

  /**
   * @brief Build JSON string
   */
  std::string BuildJSON() const {
    std::string json;
    json += '{';

    bool first = true;

    // Add event type
    if (!event_.empty()) {
      json += R"("event":")";
      json += Escape(event_);
      json += '"';
      first = false;
    }

    // Add message if present
    if (!message_.empty()) {
      if (!first) {
        json += ',';
      }
      json += R"("message":")";
      json += Escape(message_);
      json += '"';
      first = false;
    }

    // Add custom fields
    for (const auto& field : fields_) {
      if (!first) {
        json += ',';
      }
      json += field;
      first = false;
    }

    json += '}';
    return json;
  }

  /**
   * @brief Build text string (key=value format)
   */
  std::string BuildText() const {
    std::string text;

    bool first = true;

    // Add event type
    if (!event_.empty()) {
      text += "event=";
      text += Escape(event_);
      first = false;
    }

    // Add message if present
    if (!message_.empty()) {
      if (!first) {
        text += ' ';
      }
      text += MakeQuotedTextField(kMessageKey, message_);
      first = false;
    }

    // Add custom fields
    for (const auto& field : fields_) {
      if (!first) {
        text += ' ';
      }
      text += field;
      first = false;
    }

    return text;
  }

  /**
   * @brief Create a JSON field
   */
  static std::string MakeJSONField(std::string_view key, const std::string& value, bool quoted = true) {
    std::string result;
    if (quoted) {
      result.reserve(key.size() + value.size() + 5);  // "key":"value"
      result += '"';
      result += key;
      result += "\":\"";
      result += value;
      result += '"';
    } else {
      result.reserve(key.size() + value.size() + 3);  // "key":value
      result += '"';
      result += key;
      result += "\":";
      result += value;
    }
    return result;
  }

  /**
   * @brief Create a text field (key=value or key="value")
   *
   * Quoted whenever the bare value would be empty, span more than one token,
   * or hold a byte that the quoting itself uses.
   */
  static std::string MakeTextField(std::string_view key, const std::string& value) {
    const bool quoted = value.empty() || std::any_of(value.begin(), value.end(), [](char chr) {
                          return chr == ' ' || chr == '=' || chr == '"' || IsControlByte(chr);
                        });
    return quoted ? MakeQuotedTextField(key, value) : MakeRawTextField(key, mygram::utils::SanitizeUtf8(value));
  }

  static std::string MakeQuotedTextField(std::string_view key, const std::string& value) {
    return MakeRawTextField(key, '"' + Escape(value) + '"');
  }

  static std::string MakeRawTextField(std::string_view key, const std::string& value) {
    std::string result;
    result.reserve(key.size() + value.size() + 1);
    result.append(key);
    result += '=';
    result += value;
    return result;
  }

 public:
  static std::string TruncateUtf8Prefix(std::string_view value, size_t max_bytes) {
    if (value.size() <= max_bytes) {
      return std::string(value);
    }

    size_t length = max_bytes;
    while (length > 0) {
      const auto byte = static_cast<unsigned char>(value[length]);
      if ((byte & 0xC0u) != 0x80u) {
        break;
      }
      --length;
    }
    return std::string(value.substr(0, length));
  }

 private:
  static bool IsControlByte(char chr) {
    constexpr unsigned char kFirstPrintable = 0x20;
    constexpr unsigned char kDelete = 0x7F;
    const auto byte = static_cast<unsigned char>(chr);
    return byte < kFirstPrintable || byte == kDelete;
  }

 public:
  /**
   * @brief Escape a string for a double-quoted value, in either format
   *
   * The result is valid inside a JSON string: control bytes are escaped and
   * invalid UTF-8 is replaced with U+FFFD.
   */
  static std::string Escape(const std::string& str) {
    std::string escaped;
    escaped.reserve(str.size());
    for (char chr : mygram::utils::SanitizeUtf8(str)) {
      switch (chr) {
        case '"':
          escaped += R"(\")";
          break;
        case '\\':
          escaped += R"(\\)";
          break;
        case '\b':
          escaped += R"(\b)";
          break;
        case '\f':
          escaped += R"(\f)";
          break;
        case '\n':
          escaped += R"(\n)";
          break;
        case '\r':
          escaped += R"(\r)";
          break;
        case '\t':
          escaped += R"(\t)";
          break;
        default:
          if (IsControlByte(chr)) {
            char buf[7];  // NOLINT(modernize-avoid-c-arrays)
            std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned char>(chr));
            escaped += buf;
          } else {
            escaped += chr;
          }
      }
    }
    return escaped;
  }
};

/**
 * @brief Log MySQL connection error in structured format
 */
inline void LogMySQLConnectionError(const std::string& host, int port, const std::string& error_msg) {
  StructuredLog()
      .Event("mysql_connection_error")
      .Field("host", host)
      .Field("port", static_cast<int64_t>(port))
      .Field("error", error_msg)
      .Error();
}

/**
 * @brief Log MySQL query error in structured format
 */
inline void LogMySQLQueryError(const std::string& query, const std::string& error_msg) {
  StructuredLog()
      .Event("mysql_query_error")
      .Field("query", StructuredLog::TruncateUtf8Prefix(query, kMaxQueryLogLength))
      .Field("error", error_msg)
      .Error();
}

/**
 * @brief Log binlog replication error in structured format
 */
inline void LogBinlogError(const std::string& error_type, const std::string& gtid, const std::string& error_msg,
                           int retry_count = 0) {
  StructuredLog()
      .Event("binlog_error")
      .Field("type", error_type)
      .Field("gtid", gtid)
      .Field("retry_count", static_cast<int64_t>(retry_count))
      .Field("error", error_msg)
      .Error();
}

/**
 * @brief Log storage error in structured format
 */
inline void LogStorageError(const std::string& operation, const std::string& filepath, const std::string& error_msg) {
  StructuredLog()
      .Event("storage_error")
      .Field("operation", operation)
      .Field("filepath", filepath)
      .Field("error", error_msg)
      .Error();
}

/**
 * @brief Log query parsing error in structured format
 */
inline void LogQueryParseError(const std::string& query, const std::string& error_msg, size_t error_position = 0) {
  StructuredLog()
      .Event("query_parse_error")
      .Field("query", StructuredLog::TruncateUtf8Prefix(query, kMaxQueryLogLength))
      .Field("error", error_msg)
      .Field("position", static_cast<int64_t>(error_position))
      .Error();
}

}  // namespace mygramdb::utils
