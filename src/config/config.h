/**
 * @file config.h
 * @brief Configuration structures and YAML parser
 */

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "utils/constants.h"
#include "utils/error.h"
#include "utils/expected.h"

// Forward declarations
namespace mygramdb::utils {
class DateTimeProcessor;
}

namespace mygramdb::config {

// Default values for configuration
namespace defaults {

// MySQL connection defaults
constexpr int kMysqlPort = 3306;
constexpr int kMysqlConnectTimeoutMs = 3000;
constexpr int kMysqlReadTimeoutMs = 3600000;   // 1 hour; the binlog connection has its own
constexpr int kMysqlWriteTimeoutMs = 3600000;  // 1 hour
constexpr int kMysqlSessionTimeoutSec = 3600;  // 1 hour (prevents disconnection during snapshot building)

// Posting list defaults
constexpr int kPostingBlockSize = 128;

// Build defaults
constexpr int kBuildBatchSize = 5000;

// Replication defaults
constexpr int kReplicationQueueSize = 10000;
constexpr int kReconnectBackoffMinMs = 500;
constexpr int kReconnectBackoffMaxMs = 10000;

// Memory defaults
constexpr int kMemoryHardLimitMb = 8192;
constexpr int kMemorySoftTargetMb = 4096;
constexpr int kMemoryArenaChunkMb = 64;
constexpr double kRoaringThreshold = 0.18;

// Dump defaults
constexpr int kDumpIntervalSec = 0;  // 0 = disabled by default (set to 7200 for 120-minute intervals)
constexpr const char* kDumpDefaultFilename = "mygramdb.dmp";

// API defaults
constexpr int kTcpPort = 11016;
constexpr int kHttpPort = 8080;
constexpr int kHttpTimeoutSec = 5;  ///< Default httplib read/write timeout (seconds)

// Query defaults
constexpr int kDefaultLimit = 100;
constexpr int kMinLimit = 5;
constexpr int kMaxLimit = 1000;
constexpr int kDefaultQueryLengthLimit = 128;

}  // namespace defaults

/**
 * @brief Supported filter type names in configuration schema order.
 */
[[nodiscard]] const std::vector<std::string_view>& SupportedFilterTypes();

/**
 * @brief MySQL connection configuration
 */
struct MysqlConfig {
  std::string host = "127.0.0.1";
  int port = defaults::kMysqlPort;
  std::string user;
  std::string password;
  std::string database;
  /// Kept in dump metadata for backward compatibility. GTID replication is
  /// mandatory, and configuration loading rejects false.
  bool use_gtid = true;
  std::string binlog_format = "ROW";
  std::string binlog_row_image = "FULL";
  int connect_timeout_ms = defaults::kMysqlConnectTimeoutMs;
  int read_timeout_ms = defaults::kMysqlReadTimeoutMs;
  int write_timeout_ms = defaults::kMysqlWriteTimeoutMs;
  int session_timeout_sec = defaults::kMysqlSessionTimeoutSec;
  // SSL/TLS settings
  bool ssl_enable = false;
  std::string ssl_ca;
  std::string ssl_cert;
  std::string ssl_key;
  bool ssl_verify_server_cert = true;

  // Explicit, DDL-only prefixes whose standalone QUERY_EVENT may advance the
  // GTID when MygramDB does not otherwise recognize the statement.
  std::vector<std::string> ignored_ddl_prefixes;

  // Timezone for interpreting DATETIME columns (default: UTC)
  // TIMESTAMP columns are always in UTC regardless of this setting
  // Note: This is stored as string for YAML/JSON serialization, but converted to
  // TimezoneOffset during initialization
  std::string datetime_timezone = "+00:00";

  /**
   * @brief Create DateTimeProcessor from configured timezone
   * @return DateTimeProcessor or Error if timezone is invalid
   */
  mygram::utils::Expected<mygram::utils::DateTimeProcessor, mygram::utils::Error> CreateDateTimeProcessor() const;
};

/**
 * @brief Required filter configuration (data existence condition)
 *
 * Required filters define conditions that data must satisfy to be indexed.
 * Data that does not match these conditions will not be indexed at all.
 * During binlog replication, data that transitions out of these conditions
 * will be removed from the index, and data that transitions into these
 * conditions will be added to the index.
 */
struct RequiredFilterConfig {
  std::string name;           // Column name
  std::string type;           // Type options (same as FilterConfig)
  std::string op;             // Operator: "=", "!=", "<", ">", "<=", ">=", "IS NULL", "IS NOT NULL"
  std::string value;          // Value (empty for IS NULL/IS NOT NULL operators)
  bool bitmap_index = false;  // Reserved / not yet enforced
};

/**
 * @brief Optional filter configuration (search-time filtering)
 *
 * Optional filters are used for filtering during searches.
 * They do not affect which data is indexed.
 */
struct FilterConfig {
  std::string name;
  std::string type;            // Type options:
                               // Integer: "tinyint", "tinyint_unsigned", "smallint", "smallint_unsigned",
                               //          "mediumint", "mediumint_unsigned", "int", "int_unsigned",
                               //          "bigint", "bigint_unsigned"
                               // Approximate numeric: "double"
                               // String: "string", "varchar", "text"
                               // Date/time: "datetime", "date", "timestamp", "time"
                               // Boolean: "boolean"
  bool dict_compress = false;  // Reserved / not yet enforced
  bool bitmap_index = false;   // Reserved / not yet enforced
  std::string bucket;          // Reserved / not yet enforced
};

/**
 * @brief Convert RequiredFilterConfig to FilterConfig
 * @param req Required filter configuration
 * @return FilterConfig with dict_compress=false and matching name/type/bitmap_index
 */
inline FilterConfig ToFilterConfig(const RequiredFilterConfig& req) {
  FilterConfig filter;
  filter.name = req.name;
  filter.type = req.type;
  filter.dict_compress = false;
  filter.bitmap_index = req.bitmap_index;
  return filter;
}

/**
 * @brief Convert a vector of RequiredFilterConfig to FilterConfig
 * @param required_filters Vector of required filter configurations
 * @return Vector of FilterConfig
 */
inline std::vector<FilterConfig> ToFilterConfigs(const std::vector<RequiredFilterConfig>& required_filters) {
  std::vector<FilterConfig> result;
  result.reserve(required_filters.size());
  for (const auto& req : required_filters) {
    result.push_back(ToFilterConfig(req));
  }
  return result;
}

/**
 * @brief Text source configuration
 */
struct TextSourceConfig {
  std::string column;               // Single column
  std::vector<std::string> concat;  // Multiple columns to concatenate
  std::string delimiter = " ";
};

/**
 * @brief Posting list configuration
 */
struct PostingConfig {
  int block_size = defaults::kPostingBlockSize;  // Reserved / not yet enforced
  int freq_bits = 0;                             // Reserved / not yet enforced
  std::string use_roaring = "auto";              // Reserved / not yet enforced
};

/**
 * @brief Synonym dictionary configuration
 */
struct SynonymConfig {
  bool enable = false;  ///< Enable synonym expansion; startup fails if the configured TSV cannot be loaded
  std::string file;     ///< Required non-empty TSV path when enable=true (one tab-separated group per line)
};

/**
 * @brief Table configuration
 */
struct TableConfig {
  std::string name;
  std::string database;
  std::string primary_key = "id";
  TextSourceConfig text_source;
  std::vector<RequiredFilterConfig> required_filters;  // Data existence conditions
  std::vector<FilterConfig> filters;                   // Optional filters for search-time filtering
  int ngram_size = 2;                                  // N-gram size for ASCII/alphanumeric characters
  /// N-gram size for CJK ideographs. 0 uses ngram_size; kana and other scripts
  /// always use ngram_size.
  int kanji_ngram_size = 0;
  bool cross_boundary_ngrams = true;  // Generate N-grams that span CJK/non-CJK boundaries
  PostingConfig posting;
  SynonymConfig synonyms;
};

/**
 * Build the single filter-column schema shared by snapshot loading and
 * binlog extraction. Required-filter columns are included in stored metadata;
 * an optional definition of the same (validated-compatible) column supplies
 * its search-time options without creating a second value definition.
 */
inline std::vector<FilterConfig> BuildUnifiedFilterConfigs(const TableConfig& table) {
  std::vector<FilterConfig> result;
  result.reserve(table.required_filters.size() + table.filters.size());
  std::unordered_map<std::string, size_t> column_indexes;

  for (const auto& required : table.required_filters) {
    auto [it, inserted] = column_indexes.emplace(required.name, result.size());
    if (inserted) {
      result.push_back(ToFilterConfig(required));
    }
  }
  for (const auto& optional : table.filters) {
    auto [it, inserted] = column_indexes.emplace(optional.name, result.size());
    if (inserted) {
      result.push_back(optional);
    } else {
      result[it->second] = optional;
    }
  }
  return result;
}

inline std::string QualifiedTableName(const std::string& database, const std::string& table) {
  return database.empty() ? table : database + "." + table;
}

inline std::string QualifiedTableName(const TableConfig& table) {
  return QualifiedTableName(table.database, table.name);
}

// Forward declaration; full definition appears after the Config struct.
struct Config;

/**
 * @brief Count the distinct effective databases across all configured tables.
 *
 * Each table's `database` field is defaulted to `mysql.database` at config
 * load time, so every table has a non-empty database. This counts how many
 * unique database names appear across `cfg.tables`.
 *
 * @param cfg Application configuration.
 * @return Number of distinct databases (0 when no tables are configured).
 */
size_t DistinctDatabaseCount(const Config& cfg);

/**
 * @brief Determine whether table references must be database-qualified.
 *
 * A configuration is "multi-database" when it spans two or more distinct
 * databases. In that case bare table identifiers are ambiguous and callers
 * must qualify them as `<database>.<table>`. Single-database configurations
 * (zero or one distinct database) accept bare identifiers, which resolve to
 * the unique `<database>.<table>` key.
 *
 * @param cfg Application configuration.
 * @return true if the configuration spans two or more databases.
 */
bool RequiresQualifiedTableReferences(const Config& cfg);

/**
 * @brief Pointer-friendly overload of RequiresQualifiedTableReferences.
 *
 * @param cfg Application configuration (may be null).
 * @return false when @p cfg is null, otherwise the value-overload result.
 */
bool RequiresQualifiedTableReferences(const Config* cfg);

/**
 * @brief Build configuration
 */
struct BuildConfig {
  std::string mode = "select_snapshot";
  int batch_size = defaults::kBuildBatchSize;
  int parallelism = 2;  // Reserved / not yet enforced
  int throttle_ms = 0;  // Reserved / not yet enforced
};

/**
 * @brief Replication configuration
 */
struct ReplicationConfig {
  bool enable = true;
  bool auto_initial_snapshot = false;  // Automatically build snapshots on server startup (default: false)
  // MySQL server ID for replication (must be unique; 0 is valid only when replication is disabled)
  uint32_t server_id = 0;
  // "snapshot", "latest", "gtid=<MySQL GTID set | MariaDB GTID list>"
  std::string start_from = "snapshot";
  int queue_size = defaults::kReplicationQueueSize;
  int reconnect_backoff_min_ms = defaults::kReconnectBackoffMinMs;  // Reserved / not yet enforced
  int reconnect_backoff_max_ms = defaults::kReconnectBackoffMaxMs;  // Reserved / not yet enforced
};

/**
 * @brief Position that a `gtid=<position>` start_from names; nullopt for every other value
 * @return View into @p start_from
 */
[[nodiscard]] std::optional<std::string_view> ExplicitStartPosition(std::string_view start_from);

/**
 * @brief Memory configuration
 */
struct MemoryConfig {
  int hard_limit_mb = defaults::kMemoryHardLimitMb;    // Reserved / not yet enforced
  int soft_target_mb = defaults::kMemorySoftTargetMb;  // Reserved / not yet enforced
  int arena_chunk_mb = defaults::kMemoryArenaChunkMb;  // Reserved / not yet enforced
  double roaring_threshold = defaults::kRoaringThreshold;
  bool minute_epoch = true;  // Reserved / not yet enforced

  struct {
    bool nfkc = true;
    std::string width = "narrow";
    bool lower = false;
  } normalize;
  std::string verify_text = "off";  ///< Substring post-filter mode: "off", "ascii", "all"
};

/**
 * @brief Dump configuration
 */
struct DumpConfig {
  std::string dir = "/var/lib/mygramdb/dumps";
  std::string default_filename = defaults::kDumpDefaultFilename;
  bool load_on_startup = false;  ///< Restore the default dump before falling back to a MySQL snapshot
  int interval_sec = defaults::kDumpIntervalSec;
  int retain = 3;
  int restore_memory_budget_mb = 4096;  ///< Maximum aggregate memory of staged V2 restore data
  int restore_max_section_mb = 2048;    ///< Maximum encoded size of one V2 section
};

/**
 * @brief API configuration
 */
struct ApiConfig {
  // Rate limiting defaults
  static constexpr int kDefaultRateLimitCapacity = 100;      ///< Default burst size
  static constexpr int kDefaultRateLimitRefillRate = 10;     ///< Default tokens per second
  static constexpr int kDefaultRateLimitMaxClients = 10000;  ///< Default max tracked clients
  static constexpr int kMaxRateLimitCapacity = 10000;        ///< Schema maximum burst size
  static constexpr int kMaxRateLimitRefillRate = 1000;       ///< Schema maximum tokens/second
  static constexpr int kDefaultMaxConnections = 10000;       ///< Default maximum concurrent connections

  struct {
    std::string bind = "127.0.0.1";
    int port = defaults::kTcpPort;
    int max_connections = kDefaultMaxConnections;  ///< Maximum concurrent connections
    /// Number of worker threads in the TCP thread pool. Reactor connections do
    /// not hold workers while idle. 0 = auto: max(2 * CPU count, 4); if CPU
    /// detection fails, the pool assumes 4 CPUs.
    int worker_threads = 0;

    /// Initial TCP read timeout (seconds).
    /// In the reactor I/O path, a connection must complete its first
    /// CRLF-delimited frame within this duration or the reaper closes it.
    /// This prevents handshake-only / slow-drip clients from occupying
    /// connection slots until the longer general idle timeout. Default: 60.
    int recv_timeout_sec = 60;  // NOLINT(readability-magic-numbers)

    /// Application-level idle connection timeout. 0 disables idle reaping.
    int idle_timeout_sec = 300;  // NOLINT(readability-magic-numbers)

    /// Interval between idle-connection sweeps.
    int reaper_interval_sec = 5;  // NOLINT(readability-magic-numbers)

    /// Thread pool task queue size. Once a connection is accepted but cannot
    /// be dispatched (all workers busy, queue full), the server responds with
    /// SERVER_BUSY and closes. 0 means genuinely unbounded; use it only when
    /// another admission limit bounds producer growth. Default: 1000.
    int thread_pool_queue_size = 1000;  // NOLINT(readability-magic-numbers)

    /// Per-connection soft cap on unsent response bytes.
    /// When a single connection's write queue exceeds this cap, the reactor
    /// forcibly closes the connection to protect the server from slow-reader
    /// OOM. Default: 16 MiB. A production operator who sees
    /// `reactor_write_queue_overflow` warnings in steady state should either
    /// raise this cap (if the responses are legitimately large) or
    /// investigate the client(s) that are failing to drain their socket.
    int64_t max_write_queue_bytes = 16LL * static_cast<int64_t>(mygram::constants::kBytesPerMegabyte);  // 16 MiB

    /// Shared cap across all pending request frames and unsent responses.
    int64_t max_total_buffered_bytes = 256LL * static_cast<int64_t>(mygram::constants::kBytesPerMegabyte);  // 256 MiB

    /// Per-connection completed-frame queue limits. Reads are paused at 75%
    /// of either limit and resumed after the queue drains to 50%.
    int max_pending_frames = 1024;  // NOLINT(readability-magic-numbers)
    int64_t max_pending_frame_bytes = 4LL * static_cast<int64_t>(mygram::constants::kBytesPerMegabyte);  // 4 MiB

    /// Per-connection TCP keepalive (applied to accepted client sockets).
    ///
    /// TCP keepalive handles dead-peer detection after connection setup. It is
    /// separate from `recv_timeout_sec`, which enforces the application-level
    /// first-frame deadline in the reactor.
    struct {
      bool enabled = true;
      int idle_sec = 60;      ///< TCP_KEEPIDLE: start probing after N seconds idle
      int interval_sec = 20;  ///< TCP_KEEPINTVL: seconds between probes
      int probe_count = 3;    ///< TCP_KEEPCNT: probes before declaring dead
    } keepalive;

  } tcp;

  struct {
    bool enable = false;  // Disabled by default (set to true to enable HTTP API)
    std::string bind = "127.0.0.1";
    int port = defaults::kHttpPort;
    /// Maximum number of concurrently admitted HTTP connections. This counts
    /// both sockets currently being handled and sockets waiting for the HTTP
    /// worker pool, so idle clients cannot exhaust file descriptors.
    int max_connections = kDefaultMaxConnections;
    /// Numeric IP addresses of reverse proxies allowed to supply
    /// X-Forwarded-For. Headers from all other peers are ignored.
    std::vector<std::string> trusted_proxies;
    bool enable_cors = false;
    std::string cors_allow_origin;

    /// Read timeout in seconds, plumbed into `httplib::Server::set_read_timeout`.
    /// Bounds how long the HTTP server waits for the client to finish sending
    /// a request before closing the socket. Defaults to `kHttpTimeoutSec` (5s);
    /// matched by `HttpServerConfig::read_timeout_sec`.
    int read_timeout_sec = defaults::kHttpTimeoutSec;

    /// Write timeout in seconds, plumbed into `httplib::Server::set_write_timeout`.
    /// Bounds how long the HTTP server waits while sending a response before
    /// declaring the peer unresponsive. Defaults to `kHttpTimeoutSec` (5s);
    /// matched by `HttpServerConfig::write_timeout_sec`.
    int write_timeout_sec = defaults::kHttpTimeoutSec;

    /// Maximum HTTP request body size in bytes. Bodies larger than this are
    /// rejected with HTTP 413 (Payload Too Large) by cpp-httplib before any
    /// handler runs. Default: 16 MiB. This is independent from the TCP
    /// per-connection write queue cap and from the query parser's
    /// `max_query_length`; it is a coarse network-level guard against memory
    /// exhaustion via giant POST bodies.
    int64_t max_body_bytes = 16LL * static_cast<int64_t>(mygram::constants::kBytesPerMegabyte);  // 16 MiB
  } http;

  struct {
    std::string path;  // Unix socket path (empty = disabled)
  } unix_socket;

  /// Shared secret required by TCP clients before issuing administration
  /// commands. Empty keeps loopback-only development deployments usable, but
  /// public TCP binds are rejected at configuration load time.
  std::string admin_token;

  /**
   * @brief Default LIMIT for SEARCH queries when not explicitly specified
   * Valid range: 5-1000 (enforced by validation)
   */
  int default_limit = defaults::kDefaultLimit;

  /**
   * @brief Maximum length (in characters) allowed for query expressions (search text + conditions)
   */
  int max_query_length = defaults::kDefaultQueryLengthLimit;

  /**
   * @brief Rate limiting configuration (token bucket algorithm)
   */
  struct {
    bool enable = false;                            ///< Enable rate limiting (default: false)
    int capacity = kDefaultRateLimitCapacity;       ///< Maximum tokens per client (burst size)
    int refill_rate = kDefaultRateLimitRefillRate;  ///< Tokens added per second per client
    int max_clients = kDefaultRateLimitMaxClients;  ///< Maximum number of tracked clients
  } rate_limiting;
};

/**
 * @brief Network security configuration
 */
struct NetworkConfig {
  std::vector<std::string> allow_cidrs;
};

/**
 * @brief Logging configuration
 */
struct LoggingConfig {
  std::string level = "info";
  std::string format = "json";  ///< Log line format: "json", "text" or "jsonl"
  std::string file;             ///< Log file path (empty = stdout, path = file output)
};

/**
 * @brief Query cache configuration
 */
struct CacheConfig {
  bool enabled = true;  ///< Enable/disable cache (default: true)
  size_t max_memory_bytes =
      32 * mygram::constants::kBytesPerMegabyte;  ///< Shared entry/index/container budget (default: 32MB)  // NOLINT
  double min_query_cost_ms = 10.0;                ///< Minimum query cost to cache (default: 10ms)  // NOLINT
  int ttl_seconds = 3600;                         ///< Cache entry TTL (default: 1 hour, 0 = no TTL)  // NOLINT
  std::string invalidation_strategy = "ngram";    ///< "ngram" precise invalidation or "table" coarse invalidation

  // Advanced tuning
  bool compression_enabled = true;  ///< Enable LZ4 compression (default: true)
  int eviction_batch_size = 10;     ///< Minimum entries evicted per capacity pass  // NOLINT

  // Invalidation queue settings
  struct {
    int batch_size = 1000;           ///< Process after N unique cache-entry identities  // NOLINT
    int max_delay_ms = 100;          ///< Max delay before processing (ms)  // NOLINT
    size_t max_queue_size = 100000;  ///< Maximum pending identities before backpressure  // NOLINT
  } invalidation;
};

/**
 * @brief BM25 relevance scoring configuration
 */
struct BM25Config {
  bool enable = false;  ///< Enable BM25 scoring (default: off)
  double k1 = 1.2;      ///< Term frequency saturation parameter
  double b = 0.75;      ///< Document length normalization parameter
};

/**
 * @brief Root configuration
 */
struct Config {
  // Absolute path of the file this runtime configuration was loaded from.
  // Loader metadata only: it is not a schema/configuration key and is omitted
  // from CONFIG SHOW and dump serialization.
  std::string source_path;
  // Text of the operator --schema document the loader validated against, empty
  // when only the built-in schema applies. Loader metadata like source_path;
  // runtime SET validates against it as well.
  std::string custom_schema;
  // JSON text of the document custom_schema was applied to, kept current by
  // runtime SET; null without a --schema. Holds secrets as written, so it is never
  // printed or dumped, and copies of Config share it.
  std::shared_ptr<const std::string> source_document;
  MysqlConfig mysql;
  std::vector<TableConfig> tables;
  BuildConfig build;
  ReplicationConfig replication;
  MemoryConfig memory;
  DumpConfig dump;
  ApiConfig api;
  NetworkConfig network;
  LoggingConfig logging;
  CacheConfig cache;
  BM25Config bm25;
};

/**
 * @brief Load configuration from YAML or JSON file
 *
 * Automatically detects file format based on extension (.yaml, .yml, .json).
 * Validates configuration against JSON Schema if available.
 *
 * @param path Path to configuration file (YAML or JSON)
 * @param schema_path Optional path to JSON Schema file for validation
 * @return Expected<Config, Error> with configuration or error
 */
mygram::utils::Expected<Config, mygram::utils::Error> LoadConfig(const std::string& path,
                                                                 const std::string& schema_path = "");

/**
 * @brief Parse and validate a configuration without runtime side effects
 *
 * Environment overrides are intentionally ignored and no config-loaded event
 * is emitted. Used by CONFIG VERIFY to inspect the supplied file itself.
 */
mygram::utils::Expected<Config, mygram::utils::Error> LoadConfigForValidation(const std::string& path,
                                                                              const std::string& schema_path = "");

/**
 * @brief LoadConfigForValidation() against an already-loaded operator schema document
 *
 * @param path Path to configuration file (YAML or JSON)
 * @param custom_schema Text of the --schema document (Config::custom_schema); empty = built-in schema only
 */
mygram::utils::Expected<Config, mygram::utils::Error> LoadConfigForValidationWithSchemaText(
    const std::string& path, const std::string& custom_schema);

/**
 * @brief Load configuration from YAML file (legacy compatibility)
 *
 * @param path Path to YAML configuration file
 * @return Expected<Config, Error> with configuration or error
 * @deprecated Use LoadConfig() which auto-detects format
 */
mygram::utils::Expected<Config, mygram::utils::Error> LoadConfigYaml(const std::string& path);

/**
 * @brief Load configuration from JSON file
 *
 * @param path Path to JSON configuration file
 * @param schema_path Optional path to JSON Schema file for validation
 * @return Expected<Config, Error> with configuration or error
 */
mygram::utils::Expected<Config, mygram::utils::Error> LoadConfigJson(const std::string& path,
                                                                     const std::string& schema_path = "");

/**
 * @brief Validate JSON configuration against schema
 *
 * @param config_json_str JSON configuration string
 * @param schema_json_str JSON Schema string
 * @return Expected<void, Error> with success or validation error
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateConfigJson(const std::string& config_json_str,
                                                                       const std::string& schema_json_str);

}  // namespace mygramdb::config
