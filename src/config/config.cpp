/**
 * @file config.cpp
 * @brief Configuration parser implementation with JSON Schema validation
 */

#include "config/config.h"

#include <spdlog/spdlog.h>

#include <cstdint>
#include <nlohmann/json.hpp>
#include <optional>
#include <set>
#include <sstream>

#include "config/config_internal.h"
#include "mybinlog/mariadb_gtid.h"
#include "mybinlog/mysql_gtid.h"
#include "utils/constants.h"
#include "utils/memory_utils.h"
#include "utils/network_utils.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::config {

size_t DistinctDatabaseCount(const Config& cfg) {
  std::set<std::string> databases;
  for (const auto& table : cfg.tables) {
    databases.insert(table.database);
  }
  return databases.size();
}

bool RequiresQualifiedTableReferences(const Config& cfg) {
  return DistinctDatabaseCount(cfg) >= 2;
}

bool RequiresQualifiedTableReferences(const Config* cfg) {
  return cfg != nullptr && RequiresQualifiedTableReferences(*cfg);
}

namespace {

using json = nlohmann::json;

constexpr size_t kGtidPrefixLength = mygram::constants::kGtidPrefixLength;

/**
 * @brief Why a start position is neither a MySQL GTID set nor a MariaDB GTID list
 * @return nullopt when it is one of them; empty or separator-only text holds no position
 */
std::optional<std::string> InvalidGtidPositionReason(std::string_view position) {
  if (mygramdb::utils::TrimAsciiWhitespaceView(position).empty()) {
    return "GTID position is empty";
  }
  mybinlog::MariaDbGtidPosition mariadb_position;
  if (mybinlog::MariaDbGtidPosition::Parse(position, &mariadb_position) == mybinlog::Status::kOk) {
    return std::nullopt;
  }
  mybinlog::GtidSet mysql_set;
  switch (mybinlog::GtidSet::Parse(position, &mysql_set)) {
    case mybinlog::Status::kOk:
      return std::nullopt;
    case mybinlog::Status::kLimitExceeded:
      return "Too many intervals for one GTID source";
    default:
      return "Neither a MySQL GTID set nor a MariaDB GTID list";
  }
}

mygram::utils::Expected<void, mygram::utils::Error> ValidateBasenameOnly(const std::string& filename,
                                                                         const std::string& field_name) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (filename.empty()) {
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, "'" + field_name + "' must not be empty."));
  }
  if (filename.find('/') != std::string::npos || filename.find('\\') != std::string::npos) {
    return MakeUnexpected(
        MakeError(ErrorCode::kConfigInvalidValue, "'" + field_name + "' must be a basename, not a path."));
  }
  return internal::ValidatePathNoTraversal(filename, field_name);
}

/**
 * @brief Parse configuration from JSON object
 */
mygram::utils::Expected<Config, mygram::utils::Error> ParseConfigFromJsonImpl(const json& root,
                                                                              bool apply_environment_overrides) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  Config config;

  // Parse MySQL config. Called unconditionally (an absent mysql: key uses an
  // empty object) so MYGRAM_MYSQL_HOST/PORT/USER/PASSWORD/DATABASE still take
  // effect when the config file has no mysql: block at all -- the same
  // "credentials stay out of the file" setup admin_token's env override
  // supports below.
  {
    auto mysql_result = internal::ParseMysqlConfig(root.contains("mysql") ? root["mysql"] : json::object(),
                                                   apply_environment_overrides);
    if (!mysql_result) {
      return MakeUnexpected(mysql_result.error());
    }
    config.mysql = std::move(*mysql_result);
  }

  // Parse global index config (legacy format)
  int global_ngram_size = 2;  // default
  if (root.contains("index") && root["index"].contains("ngram_size")) {
    global_ngram_size = root["index"]["ngram_size"].get<int>();
  }

  // Parse tables
  if (root.contains("tables")) {
    for (const auto& table_json : root["tables"]) {
      auto table_result = internal::ParseTableConfig(table_json);
      if (!table_result) {
        return MakeUnexpected(table_result.error());
      }
      auto& table = *table_result;
      if (table.database.empty()) {
        table.database = config.mysql.database;
      }
      // Apply global ngram_size if not set per-table
      if (!table_json.contains("ngram_size")) {
        table.ngram_size = global_ngram_size;
      }
      // Resolve the kanji inheritance only after the legacy global ngram size
      // has been applied. An explicit zero means "inherit", not "use the
      // TableConfig construction-time default".
      if (!table_json.contains("kanji_ngram_size") || table_json["kanji_ngram_size"].get<int>() == 0) {
        table.kanji_ngram_size = table.ngram_size;
      }
      config.tables.push_back(std::move(table));
    }

    std::set<std::string> table_keys;
    for (const auto& table : config.tables) {
      const auto key = QualifiedTableName(table);
      if (!table_keys.insert(key).second) {
        return MakeUnexpected(MakeError(
            ErrorCode::kConfigValidationError,
            "Configuration error: duplicate table identity '" + key + "'. Table identity is (database, name)."));
      }
    }
  }

  // Parse build config
  if (root.contains("build")) {
    const auto& build = root["build"];
    if (build.contains("mode")) {
      config.build.mode = build["mode"].get<std::string>();
    }
    if (build.contains("batch_size")) {
      config.build.batch_size = build["batch_size"].get<int>();
    }
    if (build.contains("parallelism")) {
      config.build.parallelism = build["parallelism"].get<int>();
    }
    if (build.contains("throttle_ms")) {
      config.build.throttle_ms = build["throttle_ms"].get<int>();
    }
  }

  // Parse replication config
  if (root.contains("replication")) {
    const auto& repl = root["replication"];
    if (repl.contains("enable")) {
      config.replication.enable = repl["enable"].get<bool>();
    }
    if (repl.contains("auto_initial_snapshot")) {
      config.replication.auto_initial_snapshot = repl["auto_initial_snapshot"].get<bool>();
    }
    if (repl.contains("server_id")) {
      config.replication.server_id = repl["server_id"].get<uint32_t>();
    }
    if (repl.contains("start_from")) {
      config.replication.start_from = repl["start_from"].get<std::string>();
    }
    if (repl.contains("queue_size")) {
      config.replication.queue_size = repl["queue_size"].get<int>();
    }
    if (repl.contains("reconnect_backoff_min_ms")) {
      config.replication.reconnect_backoff_min_ms = repl["reconnect_backoff_min_ms"].get<int>();
    }
    if (repl.contains("reconnect_backoff_max_ms")) {
      config.replication.reconnect_backoff_max_ms = repl["reconnect_backoff_max_ms"].get<int>();
    }

    // Validate start_from
    if (config.replication.enable) {
      const auto& start = config.replication.start_from;

      // Lambda to check if start_from value is valid
      auto is_valid_start_from = [&start]() -> bool {
        return start == "snapshot" || start == "latest" || start.find("gtid=") == 0;
      };

      if (!is_valid_start_from()) {
        std::stringstream err_msg;
        err_msg << "Replication configuration error: Invalid start_from value: '" << start << "'\n";
        err_msg << "  Valid options:\n";
        err_msg << "    - snapshot    : Start from snapshot GTID\n";
        err_msg << "    - latest      : Start from current GTID\n";
        err_msg << "    - gtid=<position> : Start from a MySQL UUID:txn set or a MariaDB domain-server-seq list\n";
        err_msg << "  Example:\n";
        err_msg << "    replication:\n";
        err_msg << "      start_from: snapshot";
        return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
      }

      // If gtid= format, validate the GTID format
      if (start.find("gtid=") == 0) {
        std::string gtid_str = start.substr(kGtidPrefixLength);  // Remove "gtid=" prefix
        if (auto reason = InvalidGtidPositionReason(gtid_str); reason.has_value()) {
          std::stringstream err_msg;
          err_msg << "Replication configuration error: Invalid GTID format: '" << gtid_str << "'\n";
          err_msg << "  " << *reason << "\n";
          err_msg << "  Expected format: gtid=UUID:transaction_id (MySQL) or gtid=domain-server-seq (MariaDB)\n";
          err_msg << "  Example: gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1 or gtid=0-1-5,1-1-3";
          return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
        }
      }

      if (config.replication.auto_initial_snapshot && start != "snapshot") {
        std::stringstream err_msg;
        err_msg << "Replication configuration error: auto_initial_snapshot requires start_from: snapshot\n";
        err_msg << "  start_from '" << start
                << "' would ignore the position the initial load establishes and can skip binlog events.\n";
        err_msg << "  Use start_from: snapshot, or disable auto_initial_snapshot and run SYNC/DUMP LOAD explicitly.";
        return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
      }
    }
  }

  // Parse memory config
  if (root.contains("memory")) {
    const auto& mem = root["memory"];
    if (mem.contains("hard_limit_mb")) {
      config.memory.hard_limit_mb = mem["hard_limit_mb"].get<int>();
    }
    if (mem.contains("soft_target_mb")) {
      config.memory.soft_target_mb = mem["soft_target_mb"].get<int>();
    }
    if (mem.contains("arena_chunk_mb")) {
      config.memory.arena_chunk_mb = mem["arena_chunk_mb"].get<int>();
    }
    if (mem.contains("roaring_threshold")) {
      config.memory.roaring_threshold = mem["roaring_threshold"].get<double>();
    }
    if (mem.contains("minute_epoch")) {
      config.memory.minute_epoch = mem["minute_epoch"].get<bool>();
    }

    if (mem.contains("normalize")) {
      const auto& norm = mem["normalize"];
      if (norm.contains("nfkc")) {
        config.memory.normalize.nfkc = norm["nfkc"].get<bool>();
      }
      if (norm.contains("width")) {
        config.memory.normalize.width = norm["width"].get<std::string>();
      }
      if (norm.contains("lower")) {
        config.memory.normalize.lower = norm["lower"].get<bool>();
      }
    }
    if (mem.contains("verify_text")) {
      config.memory.verify_text = mem["verify_text"].get<std::string>();
    }
  }

  // Parse dump config
  if (root.contains("dump")) {
    const auto& dmp = root["dump"];
    if (dmp.contains("dir")) {
      config.dump.dir = dmp["dir"].get<std::string>();
      if (auto v = internal::ValidatePathNoTraversal(config.dump.dir, "dump.dir"); !v) {
        return MakeUnexpected(v.error());
      }
    }
    if (dmp.contains("default_filename")) {
      config.dump.default_filename = dmp["default_filename"].get<std::string>();
      if (auto v = ValidateBasenameOnly(config.dump.default_filename, "dump.default_filename"); !v) {
        return MakeUnexpected(v.error());
      }
    }
    if (dmp.contains("load_on_startup")) {
      config.dump.load_on_startup = dmp["load_on_startup"].get<bool>();
    }
    if (dmp.contains("interval_sec")) {
      config.dump.interval_sec = dmp["interval_sec"].get<int>();
    }
    if (dmp.contains("retain")) {
      config.dump.retain = dmp["retain"].get<int>();
    }
    if (dmp.contains("restore_memory_budget_mb")) {
      config.dump.restore_memory_budget_mb = dmp["restore_memory_budget_mb"].get<int>();
    }
    if (dmp.contains("restore_max_section_mb")) {
      config.dump.restore_max_section_mb = dmp["restore_max_section_mb"].get<int>();
    }
  }

  // A restored dump sets its own snapshot GTID (ServerOrchestrator's
  // RestoreStartupDump), independently of auto_initial_snapshot's MySQL
  // snapshot. start_from: latest/gtid=... ignores that restored GTID and
  // resumes from a position of its own choosing, silently skipping every
  // binlog event between the dump's GTID and that position.
  if (config.replication.enable && config.dump.load_on_startup && config.replication.start_from != "snapshot") {
    std::stringstream err_msg;
    err_msg << "Replication configuration error: dump.load_on_startup requires start_from: snapshot\n";
    err_msg << "  start_from '" << config.replication.start_from
            << "' would ignore the GTID restored from the startup dump and can skip binlog events.\n";
    err_msg << "  Use start_from: snapshot, or disable dump.load_on_startup and run SYNC/DUMP LOAD explicitly.";
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
  }

  // Parse API config (both old "server" format and new "api" format)
  if (root.contains("server")) {
    // Legacy format: server.host, server.port
    const auto& server = root["server"];
    if (server.contains("host")) {
      config.api.tcp.bind = server["host"].get<std::string>();
      if (auto v = internal::ValidateBindAddress(config.api.tcp.bind, "server.host"); !v) {
        return MakeUnexpected(v.error());
      }
    }
    if (server.contains("port")) {
      config.api.tcp.port = server["port"].get<int>();
    }
  }
  if (root.contains("api")) {
    const auto& api = root["api"];
    if (api.contains("tcp")) {
      const auto& tcp = api["tcp"];
      if (tcp.contains("bind")) {
        config.api.tcp.bind = tcp["bind"].get<std::string>();
        if (auto v = internal::ValidateBindAddress(config.api.tcp.bind, "api.tcp.bind"); !v) {
          return MakeUnexpected(v.error());
        }
      }
      if (tcp.contains("port")) {
        config.api.tcp.port = tcp["port"].get<int>();
      }
      if (tcp.contains("max_connections")) {
        config.api.tcp.max_connections = tcp["max_connections"].get<int>();
      }
      if (tcp.contains("worker_threads")) {
        config.api.tcp.worker_threads = tcp["worker_threads"].get<int>();
      }
      if (tcp.contains("recv_timeout_sec")) {
        config.api.tcp.recv_timeout_sec = tcp["recv_timeout_sec"].get<int>();
      }
      if (tcp.contains("idle_timeout_sec")) {
        config.api.tcp.idle_timeout_sec = tcp["idle_timeout_sec"].get<int>();
      }
      if (tcp.contains("reaper_interval_sec")) {
        config.api.tcp.reaper_interval_sec = tcp["reaper_interval_sec"].get<int>();
      }
      if (tcp.contains("thread_pool_queue_size")) {
        config.api.tcp.thread_pool_queue_size = tcp["thread_pool_queue_size"].get<int>();
      }
      if (tcp.contains("keepalive")) {
        const auto& ka = tcp["keepalive"];
        if (ka.contains("enabled")) {
          config.api.tcp.keepalive.enabled = ka["enabled"].get<bool>();
        }
        if (ka.contains("idle_sec")) {
          config.api.tcp.keepalive.idle_sec = ka["idle_sec"].get<int>();
        }
        if (ka.contains("interval_sec")) {
          config.api.tcp.keepalive.interval_sec = ka["interval_sec"].get<int>();
        }
        if (ka.contains("probe_count")) {
          config.api.tcp.keepalive.probe_count = ka["probe_count"].get<int>();
        }
      }
      if (tcp.contains("max_write_queue_bytes")) {
        config.api.tcp.max_write_queue_bytes = tcp["max_write_queue_bytes"].get<int64_t>();
      }
      if (tcp.contains("max_total_buffered_bytes")) {
        config.api.tcp.max_total_buffered_bytes = tcp["max_total_buffered_bytes"].get<int64_t>();
      }
      if (tcp.contains("max_pending_frames")) {
        config.api.tcp.max_pending_frames = tcp["max_pending_frames"].get<int>();
      }
      if (tcp.contains("max_pending_frame_bytes")) {
        config.api.tcp.max_pending_frame_bytes = tcp["max_pending_frame_bytes"].get<int64_t>();
      }
    }
    if (api.contains("http")) {
      const auto& http = api["http"];
      if (http.contains("enable")) {
        config.api.http.enable = http["enable"].get<bool>();
      }
      if (http.contains("bind")) {
        config.api.http.bind = http["bind"].get<std::string>();
        if (auto v = internal::ValidateBindAddress(config.api.http.bind, "api.http.bind"); !v) {
          return MakeUnexpected(v.error());
        }
      }
      if (http.contains("port")) {
        config.api.http.port = http["port"].get<int>();
      }
      if (http.contains("max_connections")) {
        config.api.http.max_connections = http["max_connections"].get<int>();
      }
      if (http.contains("trusted_proxies")) {
        config.api.http.trusted_proxies = http["trusted_proxies"].get<std::vector<std::string>>();
        for (const auto& proxy : config.api.http.trusted_proxies) {
          if (!internal::IsNumericIpAddress(proxy)) {
            return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                            "api.http.trusted_proxies entries must be numeric IP addresses"));
          }
        }
      }
      if (http.contains("enable_cors")) {
        config.api.http.enable_cors = http["enable_cors"].get<bool>();
      }
      if (http.contains("cors_allow_origin")) {
        config.api.http.cors_allow_origin = http["cors_allow_origin"].get<std::string>();
      }
      if (http.contains("read_timeout_sec")) {
        config.api.http.read_timeout_sec = http["read_timeout_sec"].get<int>();
      }
      if (http.contains("write_timeout_sec")) {
        config.api.http.write_timeout_sec = http["write_timeout_sec"].get<int>();
      }
      if (http.contains("max_body_bytes")) {
        config.api.http.max_body_bytes = http["max_body_bytes"].get<int64_t>();
      }
    }
    if (api.contains("default_limit")) {
      config.api.default_limit = api["default_limit"].get<int>();
    }
    if (api.contains("max_query_length")) {
      config.api.max_query_length = api["max_query_length"].get<int>();
    }
    if (api.contains("rate_limiting")) {
      const auto& rate_limiting = api["rate_limiting"];
      if (rate_limiting.contains("enable")) {
        config.api.rate_limiting.enable = rate_limiting["enable"].get<bool>();
      }
      if (rate_limiting.contains("capacity")) {
        config.api.rate_limiting.capacity = rate_limiting["capacity"].get<int>();
      }
      if (rate_limiting.contains("refill_rate")) {
        config.api.rate_limiting.refill_rate = rate_limiting["refill_rate"].get<int>();
      }
      if (rate_limiting.contains("max_clients")) {
        config.api.rate_limiting.max_clients = rate_limiting["max_clients"].get<int>();
      }
    }
    if (api.contains("unix_socket")) {
      const auto& unix_socket = api["unix_socket"];
      if (unix_socket.contains("path")) {
        config.api.unix_socket.path = unix_socket["path"].get<std::string>();
        if (auto v = internal::ValidatePathNoTraversal(config.api.unix_socket.path, "api.unix_socket.path"); !v) {
          return MakeUnexpected(v.error());
        }
      }
    }
  }

  // Resolved unconditionally (not nested inside `if (root.contains("api"))`)
  // so MYGRAM_API_ADMIN_TOKEN still takes effect when the config file has no
  // api: block at all -- exactly the "credentials stay out of the file"
  // setup the env-var override exists for.
  {
    std::optional<std::string> json_value;
    if (root.contains("api") && root["api"].contains("admin_token")) {
      json_value = root["api"]["admin_token"].get<std::string>();
    }
    config.api.admin_token = apply_environment_overrides
                                 ? internal::GetConfigValueWithEnvOverride(json_value, "MYGRAM_API_ADMIN_TOKEN")
                                 : json_value.value_or(config.api.admin_token);
  }

  // Parse network config
  if (root.contains("network")) {
    const auto& net = root["network"];
    if (net.contains("allow_cidrs")) {
      config.network.allow_cidrs = net["allow_cidrs"].get<std::vector<std::string>>();
      for (const auto& cidr : config.network.allow_cidrs) {
        if (!mygram::utils::CIDR::Parse(cidr).has_value()) {
          return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue,
                                          "network.allow_cidrs contains invalid IPv4 or IPv6 CIDR: '" + cidr + "'"));
        }
      }
    }
  }

  if (auto v = internal::ValidateNetworkExposure(config); !v) {
    return MakeUnexpected(v.error());
  }

  // Parse logging config
  if (root.contains("logging")) {
    const auto& log = root["logging"];
    if (log.contains("level")) {
      config.logging.level = log["level"].get<std::string>();
    }
    if (log.contains("format")) {
      config.logging.format = log["format"].get<std::string>();
    }
    if (log.contains("file")) {
      config.logging.file = log["file"].get<std::string>();
      if (auto v = internal::ValidatePathNoTraversal(config.logging.file, "logging.file"); !v) {
        return MakeUnexpected(v.error());
      }
    }
  }

  // Parse cache config
  if (root.contains("cache")) {
    const auto& cache = root["cache"];
    if (cache.contains("enabled")) {
      config.cache.enabled = cache["enabled"].get<bool>();
    }
    if (cache.contains("max_memory_mb")) {
      constexpr size_t kBytesPerMB = mygram::constants::kBytesPerMegabyte;
      constexpr int64_t kMaxMemoryMB = 1024 * 1024;  // 1TB max (reasonable upper limit)
      int64_t max_memory_mb = cache["max_memory_mb"].get<int64_t>();

      // Validate to prevent integer overflow
      if (max_memory_mb < 0) {
        return MakeUnexpected(MakeError(
            ErrorCode::kConfigInvalidValue,
            "Configuration error: cache.max_memory_mb cannot be negative (got " + std::to_string(max_memory_mb) + ")"));
      }
      if (max_memory_mb > kMaxMemoryMB) {
        return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue,
                                        "Configuration error: cache.max_memory_mb exceeds maximum allowed value (" +
                                            std::to_string(kMaxMemoryMB) +
                                            " MB). Got: " + std::to_string(max_memory_mb) + " MB"));
      }

      config.cache.max_memory_bytes = static_cast<size_t>(max_memory_mb) * kBytesPerMB;
    }
    if (cache.contains("min_query_cost_ms")) {
      config.cache.min_query_cost_ms = cache["min_query_cost_ms"].get<double>();
    }
    if (cache.contains("ttl_seconds")) {
      config.cache.ttl_seconds = cache["ttl_seconds"].get<int>();
    }
    if (cache.contains("invalidation_strategy")) {
      config.cache.invalidation_strategy = cache["invalidation_strategy"].get<std::string>();
    }
    if (cache.contains("compression_enabled")) {
      config.cache.compression_enabled = cache["compression_enabled"].get<bool>();
    }
    if (cache.contains("eviction_batch_size")) {
      config.cache.eviction_batch_size = cache["eviction_batch_size"].get<int>();
    }
    if (cache.contains("invalidation")) {
      const auto& invalidation = cache["invalidation"];
      if (invalidation.contains("batch_size")) {
        config.cache.invalidation.batch_size = invalidation["batch_size"].get<int>();
      }
      if (invalidation.contains("max_delay_ms")) {
        config.cache.invalidation.max_delay_ms = invalidation["max_delay_ms"].get<int>();
      }
      if (invalidation.contains("max_queue_size")) {
        config.cache.invalidation.max_queue_size = invalidation["max_queue_size"].get<size_t>();
      }
    }
  }

  // BM25 scoring configuration
  if (root.contains("bm25")) {
    const auto& bm25 = root["bm25"];
    if (bm25.contains("enable")) {
      config.bm25.enable = bm25["enable"].get<bool>();
    }
    if (bm25.contains("k1")) {
      config.bm25.k1 = bm25["k1"].get<double>();
    }
    if (bm25.contains("b")) {
      config.bm25.b = bm25["b"].get<double>();
    }
  }

  std::optional<uint64_t> physical_memory_bytes;
  if (config.cache.enabled && config.cache.max_memory_bytes > 0) {
    const auto system_info = mygram::utils::GetSystemMemoryInfo();
    if (system_info.has_value()) {
      physical_memory_bytes = system_info->total_physical_bytes;
    }
  }
  if (auto validation = internal::ValidateFinalConfigState(config, physical_memory_bytes); !validation) {
    return MakeUnexpected(validation.error());
  }
  if (config.cache.enabled && config.cache.max_memory_bytes > 0 && !physical_memory_bytes.has_value()) {
    mygram::utils::StructuredLog()
        .Event("config_warning")
        .Field("type", "cache_memory_validation_skipped")
        .Field("reason", "system_memory_info_unavailable")
        .Warn();
  }

  return config;
}

}  // namespace

// ValidateConfigJson is defined in config_validator.cpp
// LoadConfigJson, LoadConfigYaml, LoadConfig are defined in config_loader.cpp

namespace internal {

// Forwards to the anonymous-namespace implementation above.
mygram::utils::Expected<Config, mygram::utils::Error> ParseConfigFromJson(const nlohmann::json& root,
                                                                          bool apply_environment_overrides) {
  return ParseConfigFromJsonImpl(root, apply_environment_overrides);
}

}  // namespace internal

}  // namespace mygramdb::config
