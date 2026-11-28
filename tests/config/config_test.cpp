/**
 * @file config_test.cpp
 * @brief Unit tests for configuration parser
 */

#include "config/config.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <nlohmann/json.hpp>

#include "config/config_help.h"
#include "config/config_internal.h"
#include "utils/error.h"
#include "utils/memory_utils.h"
#include "utils/network_utils.h"

using namespace mygramdb::config;
using json = nlohmann::json;

namespace {

const std::filesystem::path& ConfigTestDirectory() {
  static const auto dir = std::filesystem::temp_directory_path() / "mygramdb_config_test" / std::to_string(::getpid());
  return dir;
}

std::string TempConfigPath(const std::string& filename) {
  std::filesystem::create_directories(ConfigTestDirectory());
  return (ConfigTestDirectory() / filename).string();
}

std::string SourcePath(const std::string& relative_path) {
#ifdef MYGRAMDB_SOURCE_DIR
  return (std::filesystem::path(MYGRAMDB_SOURCE_DIR) / relative_path).string();
#else
  return relative_path;
#endif
}

/// True for the bind addresses that keep a listener off every external interface.
bool BindsLoopbackOnly(const std::string& bind) {
  return bind == "localhost" || bind == "::1" || bind.rfind("127.", 0) == 0;
}

class ConfigTestEnvironment : public ::testing::Environment {
 public:
  void SetUp() override {
    original_directory_ = std::filesystem::current_path();

    std::error_code error;
    std::filesystem::remove_all(ConfigTestDirectory(), error);
    ASSERT_FALSE(error) << error.message();
    std::filesystem::create_directories(ConfigTestDirectory(), error);
    ASSERT_FALSE(error) << error.message();
    std::filesystem::current_path(ConfigTestDirectory(), error);
    ASSERT_FALSE(error) << error.message();
  }

  void TearDown() override {
    std::error_code error;
    std::filesystem::current_path(original_directory_, error);
    EXPECT_FALSE(error) << error.message();
    std::filesystem::remove_all(ConfigTestDirectory(), error);
    EXPECT_FALSE(error) << error.message();
  }

 private:
  std::filesystem::path original_directory_;
};

[[maybe_unused]] auto* const kConfigTestEnvironment = ::testing::AddGlobalTestEnvironment(new ConfigTestEnvironment());

mygram::utils::Expected<Config, mygram::utils::Error> ParseConfigWithReplicationDisabledByDefault(json config_json) {
  if (!config_json.contains("replication")) {
    config_json["replication"] = {{"enable", false}};
  }
  return internal::ParseConfigFromJson(config_json);
}

}  // namespace

/**
 * @brief Test loading valid configuration file
 */
TEST(ConfigTest, LoadValidConfig) {
  const auto path = TempConfigPath("test_config.yaml");
  std::ofstream f(path);
  f << "mysql:\n"
    << "  host: \"127.0.0.1\"\n"
    << "  port: 3306\n"
    << "  user: \"test_user\"\n"
    << "  password: \"test_pass\"\n"
    << "  database: \"test_db\"\n"
    << "  use_gtid: true\n"
    << "  binlog_format: \"ROW\"\n"
    << "  binlog_row_image: \"FULL\"\n"
    << "  connect_timeout_ms: 5000\n"
    << "  read_timeout_ms: 7200000\n"
    << "  write_timeout_ms: 7200000\n"
    << "tables:\n"
    << "  - name: \"test_table\"\n"
    << "    primary_key: \"id\"\n"
    << "    text_source:\n"
    << "      column: \"content\"\n"
    << "    ngram_size: 1\n"
    << "    filters:\n"
    << "      - name: \"status\"\n"
    << "        type: \"int\"\n"
    << "        dict_compress: true\n"
    << "        bitmap_index: true\n"
    << "      - name: \"created_at\"\n"
    << "        type: \"datetime\"\n"
    << "        bucket: \"hour\"\n"
    << "    posting:\n"
    << "      block_size: 64\n"
    << "      freq_bits: 0\n"
    << "      use_roaring: \"auto\"\n"
    << "build:\n"
    << "  mode: \"select_snapshot\"\n"
    << "  batch_size: 1000\n"
    << "  parallelism: 1\n"
    << "  throttle_ms: 0\n"
    << "replication:\n"
    << "  enable: true\n"
    << "  server_id: 100\n"
    << "  start_from: \"snapshot\"\n"
    << "memory:\n"
    << "  hard_limit_mb: 1024\n"
    << "  soft_target_mb: 512\n"
    << "  arena_chunk_mb: 32\n"
    << "  roaring_threshold: 0.2\n"
    << "  minute_epoch: true\n"
    << "  normalize:\n"
    << "    nfkc: true\n"
    << "    width: \"narrow\"\n"
    << "    lower: false\n"
    << "dump:\n"
    << "  dir: \"/tmp/test_dumps\"\n"
    << "  load_on_startup: true\n"
    << "  interval_sec: 300\n"
    << "  retain: 2\n"
    << "api:\n"
    << "  tcp:\n"
    << "    bind: \"127.0.0.1\"\n"
    << "    port: 11016\n"
    << "  http:\n"
    << "    enable: false\n"
    << "    bind: \"127.0.0.1\"\n"
    << "    port: 8080\n"
    << "network:\n"
    << "  allow_cidrs:\n"
    << "    - \"127.0.0.1/32\"\n"
    << "logging:\n"
    << "  level: \"debug\"\n"
    << "  format: \"text\"\n";
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;
  EXPECT_EQ(config.source_path, std::filesystem::canonical(path).string());

  // MySQL config
  EXPECT_EQ(config.mysql.host, "127.0.0.1");
  EXPECT_EQ(config.mysql.port, 3306);
  EXPECT_EQ(config.mysql.user, "test_user");
  EXPECT_EQ(config.mysql.password, "test_pass");
  EXPECT_TRUE(config.mysql.use_gtid);
  EXPECT_EQ(config.mysql.binlog_format, "ROW");
  EXPECT_EQ(config.mysql.binlog_row_image, "FULL");
  EXPECT_EQ(config.mysql.connect_timeout_ms, 5000);
  EXPECT_EQ(config.mysql.read_timeout_ms, 7200000);
  EXPECT_EQ(config.mysql.write_timeout_ms, 7200000);
  EXPECT_EQ(config.mysql.session_timeout_sec, 3600);  // Default value

  // Tables
  ASSERT_EQ(config.tables.size(), 1);
  const auto& table = config.tables[0];
  EXPECT_EQ(table.name, "test_table");
  EXPECT_EQ(table.primary_key, "id");
  EXPECT_EQ(table.text_source.column, "content");
  EXPECT_EQ(table.ngram_size, 1);

  // Filters
  ASSERT_EQ(table.filters.size(), 2);
  EXPECT_EQ(table.filters[0].name, "status");
  EXPECT_EQ(table.filters[0].type, "int");
  EXPECT_TRUE(table.filters[0].dict_compress);
  EXPECT_TRUE(table.filters[0].bitmap_index);

  EXPECT_EQ(table.filters[1].name, "created_at");
  EXPECT_EQ(table.filters[1].type, "datetime");
  EXPECT_EQ(table.filters[1].bucket, "hour");

  // Posting config
  EXPECT_EQ(table.posting.block_size, 64);
  EXPECT_EQ(table.posting.freq_bits, 0);
  EXPECT_EQ(table.posting.use_roaring, "auto");

  // Build config
  EXPECT_EQ(config.build.mode, "select_snapshot");
  EXPECT_EQ(config.build.batch_size, 1000);
  EXPECT_EQ(config.build.parallelism, 1);
  EXPECT_EQ(config.build.throttle_ms, 0);

  // Replication config
  EXPECT_TRUE(config.replication.enable);
  EXPECT_EQ(config.replication.server_id, 100U);
  EXPECT_EQ(config.replication.start_from, "snapshot");

  // Memory config
  EXPECT_EQ(config.memory.hard_limit_mb, 1024);
  EXPECT_EQ(config.memory.soft_target_mb, 512);
  EXPECT_EQ(config.memory.arena_chunk_mb, 32);
  EXPECT_DOUBLE_EQ(config.memory.roaring_threshold, 0.2);
  EXPECT_TRUE(config.memory.minute_epoch);
  EXPECT_TRUE(config.memory.normalize.nfkc);
  EXPECT_EQ(config.memory.normalize.width, "narrow");
  EXPECT_FALSE(config.memory.normalize.lower);

  // Dump config
  EXPECT_EQ(config.dump.dir, "/tmp/test_dumps");
  EXPECT_TRUE(config.dump.load_on_startup);
  EXPECT_EQ(config.dump.interval_sec, 300);
  EXPECT_EQ(config.dump.retain, 2);

  // API config
  EXPECT_EQ(config.api.tcp.bind, "127.0.0.1");
  EXPECT_EQ(config.api.tcp.port, 11016);
  EXPECT_FALSE(config.api.http.enable);
  EXPECT_EQ(config.api.http.bind, "127.0.0.1");
  EXPECT_EQ(config.api.http.port, 8080);

  // Network config
  ASSERT_EQ(config.network.allow_cidrs.size(), 1);
  EXPECT_EQ(config.network.allow_cidrs[0], "127.0.0.1/32");

  // Logging config
  EXPECT_EQ(config.logging.level, "debug");
  EXPECT_EQ(config.logging.format, "text");
}

/**
 * @brief Test loading non-existent file
 */
TEST(ConfigTest, LoadNonExistentFile) {
  auto result = LoadConfig("non_existent.yaml");
  EXPECT_FALSE(result);
}

/**
 * @brief Test loading invalid YAML
 */
TEST(ConfigTest, LoadInvalidYAML) {
  // Create invalid YAML file
  std::ofstream f("invalid.yaml");
  f << "invalid: yaml: content: [\n";
  f.close();

  auto result = LoadConfig("invalid.yaml");
  EXPECT_FALSE(result);
}

/**
 * @brief Test default values
 */
TEST(ConfigTest, DefaultValues) {
  // Create minimal config
  std::ofstream f("minimal.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfig("minimal.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // Check defaults
  EXPECT_EQ(config.mysql.port, 3306);
  EXPECT_TRUE(config.mysql.use_gtid);
  EXPECT_EQ(config.mysql.connect_timeout_ms, 3000);   // Default: 3 seconds
  EXPECT_EQ(config.mysql.read_timeout_ms, 3600000);   // Default: 1 hour
  EXPECT_EQ(config.mysql.write_timeout_ms, 3600000);  // Default: 1 hour
  EXPECT_EQ(config.build.batch_size, 5000);
  EXPECT_EQ(config.memory.hard_limit_mb, 8192);
  EXPECT_EQ(config.memory.normalize.width, "narrow");
  EXPECT_FALSE(config.memory.normalize.lower);
  EXPECT_EQ(config.api.tcp.port, 11016);
  EXPECT_FALSE(config.api.http.enable);
  // HTTP read/write timeouts default to kHttpTimeoutSec when not specified in the YAML.
  EXPECT_EQ(config.api.http.read_timeout_sec, defaults::kHttpTimeoutSec);
  EXPECT_EQ(config.api.http.write_timeout_sec, defaults::kHttpTimeoutSec);
}

TEST(ConfigTest, ReplicationDefaultsEnabledAndRequiresServerId) {
  const json base_config = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"tables", json::array({{{"name", "docs"}, {"text_source", {{"column", "body"}}}}})},
      {"cache", {{"enabled", false}}},
  };

  const auto omitted_replication = internal::ParseConfigFromJson(base_config);
  ASSERT_FALSE(omitted_replication);
  EXPECT_NE(omitted_replication.error().message().find("server_id"), std::string::npos);

  json disabled_config = base_config;
  disabled_config["replication"] = {{"enable", false}, {"server_id", 0}};
  const auto disabled = internal::ParseConfigFromJson(disabled_config);
  ASSERT_TRUE(disabled) << disabled.error().to_string();
  EXPECT_FALSE(disabled->replication.enable);
  EXPECT_EQ(disabled->replication.server_id, 0U);
}

/**
 * @brief Cache int fields above INT32_MAX must be rejected at load time.
 *
 * These fields are read with json_obj[...].get<int>(), which narrows without
 * a range check, so a schema without a maximum lets an out-of-range value
 * silently wrap to a negative int (e.g. ttl_seconds=3000000000 becomes
 * negative, which query_cache.cpp then treats as "no expiration").
 */
TEST(ConfigTest, RejectsCacheIntFieldsAboveInt32RangeAtLoadTime) {
  const std::vector<std::pair<std::string, std::string>> overflow_fields = {
      {"cache:\n  ttl_seconds: 3000000000\n", "ttl_seconds"},
      {"cache:\n  eviction_batch_size: 3000000000\n", "eviction_batch_size"},
      {"cache:\n  invalidation:\n    batch_size: 3000000000\n", "batch_size"},
      {"cache:\n  invalidation:\n    max_delay_ms: 3000000000\n", "max_delay_ms"},
  };

  for (const auto& [yaml_fragment, field_name] : overflow_fields) {
    const auto path = TempConfigPath("cache_overflow_" + field_name + ".yaml");
    std::ofstream f(path);
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << yaml_fragment;
    f.close();

    auto config_result = LoadConfig(path);
    ASSERT_FALSE(config_result) << field_name;
    EXPECT_NE(config_result.error().message().find(field_name), std::string::npos)
        << field_name << ": " << config_result.error().to_string();
  }
}

/**
 * @brief The double-backed cache.min_query_cost_ms rejects nan/inf at load.
 *
 * ParseYamlScalar only recognizes strict digit-and-dot numeric literals, so
 * a YAML "nan"/"inf" scalar (unlike a language that maps .nan/.inf to a
 * native double) is carried through as the JSON string "nan"/"inf" -- which
 * the schema's `type: number` then rejects as a type mismatch. This
 * documents that the load path already independently rejects the value the
 * runtime SET path rejects via std::isfinite(), even though the two paths
 * reject it through different mechanisms.
 */
TEST(ConfigTest, RejectsNonFiniteCacheMinQueryCostAtLoadTime) {
  for (const std::string& literal : {"nan", "-nan", "inf", "-inf"}) {
    const auto path = TempConfigPath("cache_cost_" + literal + ".yaml");
    std::ofstream f(path);
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "cache:\n";
    f << "  min_query_cost_ms: " << literal << "\n";
    f.close();

    auto config_result = LoadConfig(path);
    EXPECT_FALSE(config_result) << literal;
  }
}

TEST(ConfigTest, SchemaExposedConfigKeysAreParsedFromYaml) {
  std::ofstream f("schema_exposed_keys.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "index:\n";
  f << "  ngram_size: 3\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f << "    synonyms:\n";
  f << "      enable: true\n";
  f << "      file: synonyms.tsv\n";
  f << "dump:\n";
  f << "  default_filename: custom.dmp\n";
  f << "  load_on_startup: true\n";
  f << "  restore_memory_budget_mb: 8192\n";
  f << "  restore_max_section_mb: 1024\n";
  f << "api:\n";
  f << "  tcp:\n";
  f << "    idle_timeout_sec: 45\n";
  f << "    reaper_interval_sec: 3\n";
  f << "    max_pending_frames: 2048\n";
  f << "    max_pending_frame_bytes: 8388608\n";
  f << "  http:\n";
  f << "    enable: true\n";
  f << "    max_connections: 123\n";
  f << "    trusted_proxies: [127.0.0.1, '2001:db8::1']\n";
  f << "    max_body_bytes: 1048576\n";
  f << "  unix_socket:\n";
  f << "    path: /tmp/mygramdb-test.sock\n";
  f << "  max_query_length: 0\n";
  f << "bm25:\n";
  f << "  enable: true\n";
  f << "  k1: 1.7\n";
  f << "  b: 0.6\n";
  f.close();

  auto config_result = LoadConfig("schema_exposed_keys.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  const Config& config = *config_result;

  ASSERT_EQ(config.tables.size(), 1);
  EXPECT_EQ(config.tables[0].ngram_size, 3);
  EXPECT_TRUE(config.tables[0].synonyms.enable);
  EXPECT_EQ(config.tables[0].synonyms.file, "synonyms.tsv");
  EXPECT_EQ(config.dump.default_filename, "custom.dmp");
  EXPECT_TRUE(config.dump.load_on_startup);
  EXPECT_EQ(config.dump.restore_memory_budget_mb, 8192);
  EXPECT_EQ(config.dump.restore_max_section_mb, 1024);
  EXPECT_EQ(config.api.tcp.idle_timeout_sec, 45);
  EXPECT_EQ(config.api.tcp.reaper_interval_sec, 3);
  EXPECT_EQ(config.api.tcp.max_pending_frames, 2048);
  EXPECT_EQ(config.api.tcp.max_pending_frame_bytes, 8388608);
  EXPECT_TRUE(config.api.http.enable);
  EXPECT_EQ(config.api.http.max_connections, 123);
  EXPECT_EQ(config.api.http.trusted_proxies, (std::vector<std::string>{"127.0.0.1", "2001:db8::1"}));
  EXPECT_EQ(config.api.http.max_body_bytes, 1048576);
  EXPECT_EQ(config.api.unix_socket.path, "/tmp/mygramdb-test.sock");
  EXPECT_EQ(config.api.max_query_length, 0);
  EXPECT_TRUE(config.bm25.enable);
  EXPECT_DOUBLE_EQ(config.bm25.k1, 1.7);
  EXPECT_DOUBLE_EQ(config.bm25.b, 0.6);
}

TEST(ConfigTest, SynonymsEnabledRequiresNonEmptyFile) {
  json no_file = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"tables",
       json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}, {"synonyms", {{"enable", true}}}}})}};
  auto missing = ParseConfigWithReplicationDisabledByDefault(no_file);
  ASSERT_FALSE(missing);
  EXPECT_NE(missing.error().message().find("synonyms.file"), std::string::npos);

  no_file["tables"][0]["synonyms"]["file"] = "";
  auto empty = ParseConfigWithReplicationDisabledByDefault(no_file);
  ASSERT_FALSE(empty);
  EXPECT_NE(empty.error().message().find("synonyms.file"), std::string::npos);
}

TEST(ConfigTest, GlobalNgramSizeAlsoAppliesToImplicitKanjiNgramSize) {
  json config_json = {{"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
                      {"index", {{"ngram_size", 3}}},
                      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 3);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 3);
}

TEST(ConfigTest, ImplicitGlobalNgramSizeMatchesSchemaDefault) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1U);
  EXPECT_EQ(config_result->tables[0].ngram_size, 2);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 2);
}

TEST(ConfigTest, ExplicitKanjiNgramSizeOverridesGlobalNgramSize) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"index", {{"ngram_size", 3}}},
      {"tables", json::array({{{"name", "test"}, {"kanji_ngram_size", 1}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 3);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 1);
}

TEST(ConfigTest, ExplicitZeroKanjiNgramSizeInheritsLegacyGlobalNgramSize) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"index", {{"ngram_size", 3}}},
      {"tables", json::array({{{"name", "test"}, {"kanji_ngram_size", 0}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 3);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 3);
}

TEST(ConfigTest, OmittedGlobalNgramSizeDefaultsToBigram) {
  json config_json = {{"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
                      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 2);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 2);
}

TEST(ConfigTest, InvalidNetworkAllowCidrIsRejectedSemantically) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"network", {{"allow_cidrs", json::array({"127.0.0.1/32", "999.0.0.1/24"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("network.allow_cidrs"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("999.0.0.1/24"), std::string::npos);
}

TEST(ConfigTest, IPv6NetworkAllowCidrsAreAcceptedSemantically) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"network", {{"allow_cidrs", json::array({"::1/128", "2001:db8::/32"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
  EXPECT_EQ(config_result->network.allow_cidrs, (std::vector<std::string>{"::1/128", "2001:db8::/32"}));
}

TEST(ConfigTest, RejectsEnabledCorsWithoutExplicitOrigin) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"http", {{"enable", true}, {"enable_cors", true}}}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.http.cors_allow_origin"), std::string::npos);
}

TEST(ConfigTest, RejectsNonNumericTrustedProxyAddress) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"http", {{"trusted_proxies", json::array({"proxy.internal"})}}}}},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("trusted_proxies"), std::string::npos);
}

TEST(ConfigTest, RejectsDisabledGtidReplicationMode) {
  json config_json = {
      {"mysql", {{"use_gtid", false}}},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
}

TEST(ConfigTest, AcceptsSmallPendingFrameBudgetWithLargerQueryLimit) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"max_query_length", 65536}, {"tcp", {{"max_pending_frame_bytes", 4096}}}}},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
  EXPECT_EQ(config_result->api.max_query_length, 65536U);
  EXPECT_EQ(config_result->api.tcp.max_pending_frame_bytes, 4096);
}

TEST(ConfigTest, AllowsPendingFrameLimitEqualToQueryLimit) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"max_query_length", 65536}, {"tcp", {{"max_pending_frame_bytes", 65536}}}}},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, RejectsUniversalAclWithPublicTcpBind) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}, {"admin_token", "test-admin-token"}}},
      {"network", {{"allow_cidrs", json::array({"0.0.0.0/0"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("network.allow_cidrs"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.tcp.bind"), std::string::npos);
}

TEST(ConfigTest, RejectsUniversalIpv6AclWithPublicHttpBind) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"http", {{"enable", true}, {"bind", "::"}}}, {"admin_token", "test-admin-token"}}},
      {"network", {{"allow_cidrs", json::array({"::/0"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("network.allow_cidrs"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.http.bind"), std::string::npos);
}

TEST(ConfigTest, AllowsUniversalAclForLoopbackBinds) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "127.0.0.1"}}}, {"http", {{"enable", true}, {"bind", "::1"}}}}},
      {"network", {{"allow_cidrs", json::array({"0.0.0.0/0", "::/0"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, AllowsPublicBindWithRestrictiveAcl) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}, {"admin_token", "test-admin-token"}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, RejectsPublicTcpBindWithoutAdminToken) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
}

TEST(ConfigTest, RejectsPublicHttpBindWithoutAdminToken) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "127.0.0.1"}}}, {"http", {{"enable", true}, {"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.http.bind"), std::string::npos);
}

TEST(ConfigTest, RejectsPublicHttpBindWithoutAdminTokenBehindUnixSocket) {
  // A Unix socket removes the TCP listener but leaves the HTTP listener in
  // place, so it must not exempt a public HTTP bind from the token rule.
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"unix_socket", {{"path", "/tmp/mygramdb.sock"}}}, {"http", {{"enable", true}, {"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.http.bind"), std::string::npos);
}

TEST(ConfigTest, RejectsPublicTcpBindWithoutAdminTokenWhenHttpIsLoopback) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}, {"http", {{"enable", true}, {"bind", "127.0.0.1"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.tcp.bind"), std::string::npos);
}

TEST(ConfigTest, AllowsMissingAdminTokenWhenBothListenersAreLocal) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "127.0.0.1"}}}, {"http", {{"enable", true}, {"bind", "::1"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, AllowsMissingAdminTokenWhenHttpIsDisabledBehindUnixSocket) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"unix_socket", {{"path", "/tmp/mygramdb.sock"}}}, {"tcp", {{"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, TableDatabaseDefaultsToMysqlDatabaseAndCanOverride) {
  json config_json = {
      {"mysql", {{"user", "root"}, {"database", "app_db"}}},
      {"tables", json::array({
                     {{"name", "articles"}, {"text_source", {{"column", "body"}}}},
                     {{"name", "archive"}, {"database", "archive_db"}, {"text_source", {{"column", "body"}}}},
                 })}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 2);
  EXPECT_EQ(config_result->tables[0].database, "app_db");
  EXPECT_EQ(config_result->tables[1].database, "archive_db");
}

TEST(ConfigTest, DuplicateQualifiedTableIdentityIsRejected) {
  std::ofstream file("duplicate_qualified_tables.yaml");
  file << "mysql:\n"
       << "  host: 127.0.0.1\n"
       << "  user: test\n"
       << "  database: app_db\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: articles\n"
       << "    database: archive_db\n"
       << "    text_source:\n"
       << "      column: body\n"
       << "  - name: articles\n"
       << "    database: archive_db\n"
       << "    text_source:\n"
       << "      column: body\n";
  file.close();

  auto result = LoadConfig("duplicate_qualified_tables.yaml");
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(result.error().message().find("duplicate table identity 'archive_db.articles'"), std::string::npos);
}

TEST(ConfigTest, SameTableNameInDifferentDatabasesIsAccepted) {
  std::ofstream file("same_table_name_different_databases.yaml");
  file << "mysql:\n"
       << "  host: 127.0.0.1\n"
       << "  user: test\n"
       << "  database: app_db\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: articles\n"
       << "    database: archive_db\n"
       << "    text_source:\n"
       << "      column: body\n"
       << "  - name: articles\n"
       << "    database: live_db\n"
       << "    text_source:\n"
       << "      column: body\n";
  file.close();

  auto result = LoadConfig("same_table_name_different_databases.yaml");
  ASSERT_TRUE(result) << result.error().message();
  ASSERT_EQ(result->tables.size(), 2);
  EXPECT_EQ(QualifiedTableName(result->tables[0]), "archive_db.articles");
  EXPECT_EQ(QualifiedTableName(result->tables[1]), "live_db.articles");
}

/**
 * @brief api.http.read_timeout_sec / write_timeout_sec propagate from YAML into Config.
 *
 * An operator that sets these keys must see them on the parsed Config struct.
 */
TEST(ConfigTest, HttpTimeoutsParsedFromYaml) {
  std::ofstream f("http_timeout.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f << "api:\n";
  f << "  http:\n";
  f << "    enable: true\n";
  f << "    read_timeout_sec: 30\n";
  f << "    write_timeout_sec: 45\n";
  f.close();

  auto config_result = LoadConfig("http_timeout.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  EXPECT_TRUE(config.api.http.enable);
  EXPECT_EQ(config.api.http.read_timeout_sec, 30);
  EXPECT_EQ(config.api.http.write_timeout_sec, 45);
}

/**
 * @brief Test table with concatenated text source
 */
TEST(ConfigTest, ConcatenatedTextSource) {
  std::ofstream f("concat.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      concat: [\"title\", \"body\"]\n";
  f << "      delimiter: \" | \"\n";
  f.close();

  auto config_result = LoadConfig("concat.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  ASSERT_EQ(config.tables.size(), 1);
  const auto& table = config.tables[0];
  EXPECT_TRUE(table.text_source.column.empty());
  ASSERT_EQ(table.text_source.concat.size(), 2);
  EXPECT_EQ(table.text_source.concat[0], "title");
  EXPECT_EQ(table.text_source.concat[1], "body");
  EXPECT_EQ(table.text_source.delimiter, " | ");
}

/**
 * @brief Test invalid server_id (0 with replication enabled)
 */
TEST(ConfigTest, InvalidServerId) {
  std::ofstream f("invalid_server_id.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  start_from: snapshot\n";
  f.close();

  auto result = LoadConfig("invalid_server_id.yaml");
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    // Schema validation happens first, so check for schema error or server_id error
    bool valid_error = (error_msg.find("replication.server_id must be set to a non-zero value") != std::string::npos) ||
                       (error_msg.find("server_id") != std::string::npos) ||
                       (error_msg.find("required property") != std::string::npos);
    EXPECT_TRUE(valid_error) << "Actual error: " << error_msg;
  }
}

/**
 * @brief Test invalid GTID format
 */
TEST(ConfigTest, InvalidGTIDFormat) {
  std::ofstream f("invalid_gtid.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: gtid=invalid-format\n";
  f.close();

  auto result = LoadConfig("invalid_gtid.yaml");
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("Invalid GTID format") != std::string::npos);
  }
}

/**
 * @brief Test invalid start_from value
 */
TEST(ConfigTest, InvalidStartFrom) {
  std::ofstream f("invalid_start_from.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: invalid_option\n";
  f.close();

  auto result = LoadConfig("invalid_start_from.yaml");
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("Replication configuration error") != std::string::npos);
    EXPECT_TRUE(error_msg.find("Invalid start_from value") != std::string::npos);
  }
}

namespace {

/** Writes a minimal valid config whose replication.start_from is @p start_from. */
std::string WriteStartFromConfig(const std::string& file_name, const std::string& start_from) {
  const auto path = TempConfigPath(file_name);
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: " << start_from << "\n";
  return path;
}

}  // namespace

/**
 * @brief A MariaDB GTID list is a valid start_from position
 */
TEST(ConfigTest, StartFromAcceptsMariaDbGtidList) {
  const auto path = WriteStartFromConfig("mariadb_gtid_start_from.yaml", "gtid=0-1-5,1-1-3");

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_EQ(result->replication.start_from, "gtid=0-1-5,1-1-3");
}

/**
 * @brief A gtid= value that is neither a MySQL GTID set nor a MariaDB GTID list is rejected
 */
TEST(ConfigTest, StartFromRejectsMalformedGtid) {
  const auto path = WriteStartFromConfig("garbage_gtid_start_from.yaml", "gtid=0-1-5,not-a-gtid");

  auto result = LoadConfig(path);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("Invalid GTID format"), std::string::npos) << result.error().message();
}

/**
 * @brief A gtid= value holding only a separator names no position and is a configuration error
 */
TEST(ConfigTest, StartFromRejectsSeparatorOnlyGtid) {
  const auto path = WriteStartFromConfig("separator_gtid_start_from.yaml", "gtid=,");

  auto result = LoadConfig(path);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
  EXPECT_NE(result.error().message().find("Invalid GTID format"), std::string::npos) << result.error().message();
}

/**
 * @brief A tagged MySQL GTID set is a valid start_from position
 */
TEST(ConfigTest, StartFromAcceptsTaggedGtid) {
  const auto path =
      WriteStartFromConfig("tagged_gtid_start_from.yaml", "gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5:mytag:1-2");

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
}

TEST(ConfigTest, MultiTableAutoInitialSnapshotRejectsLatestStartFrom) {
  const auto path = TempConfigPath("multi_table_latest_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "  - name: comments\n";
  f << "    text_source:\n";
  f << "      column: body\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: latest\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("auto_initial_snapshot requires start_from: snapshot") != std::string::npos)
        << error_msg;
    EXPECT_TRUE(error_msg.find("the position the initial load establishes") != std::string::npos) << error_msg;
  }
}

TEST(ConfigTest, MultiTableAutoInitialSnapshotRejectsExplicitGtidStartFrom) {
  const auto path = TempConfigPath("multi_table_gtid_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "  - name: comments\n";
  f << "    text_source:\n";
  f << "      column: body\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("auto_initial_snapshot requires start_from: snapshot") != std::string::npos)
        << error_msg;
  }
}

TEST(ConfigTest, SingleTableAutoInitialSnapshotRejectsLatestStartFrom) {
  const auto path = TempConfigPath("single_table_latest_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: latest\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("auto_initial_snapshot requires start_from: snapshot") != std::string::npos)
        << error_msg;
    EXPECT_TRUE(error_msg.find("the position the initial load establishes") != std::string::npos) << error_msg;
  }
}

TEST(ConfigTest, MultiTableAutoInitialSnapshotAllowsSnapshotStartFrom) {
  const auto path = TempConfigPath("multi_table_snapshot_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "  - name: comments\n";
  f << "    text_source:\n";
  f << "      column: body\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: snapshot\n";
  f.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_EQ(result->replication.start_from, "snapshot");
}

/**
 * @brief dump.load_on_startup restores its own snapshot GTID; start_from
 * must not bypass it.
 *
 * ServerOrchestrator's dump-restore path sets snapshot_gtid_ from the dump's
 * embedded GTID independently of auto_initial_snapshot's fresh MySQL
 * snapshot. start_from: latest resumes from MySQL's current GTID instead,
 * silently skipping every binlog event between the dump's GTID and that
 * later position.
 */
TEST(ConfigTest, DumpLoadOnStartupRejectsLatestStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_latest_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: latest\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("dump.load_on_startup requires start_from: snapshot") != std::string::npos) << error_msg;
    EXPECT_TRUE(error_msg.find("restored from the startup dump") != std::string::npos) << error_msg;
  }
}

TEST(ConfigTest, DumpLoadOnStartupRejectsExplicitGtidStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_gtid_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: \"gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1\"\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
}

TEST(ConfigTest, DumpLoadOnStartupAllowsSnapshotStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_snapshot_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: snapshot\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_EQ(result->replication.start_from, "snapshot");
  EXPECT_TRUE(result->dump.load_on_startup);
}

/**
 * @brief dump.load_on_startup with replication disabled needs no GTID guard.
 *
 * Without replication there is no binlog stream to resume, so start_from's
 * value is irrelevant and must not block a config that only restores a dump.
 */
TEST(ConfigTest, DumpLoadOnStartupWithoutReplicationIgnoresStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_no_replication.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "  start_from: latest\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
}

TEST(ConfigTest, UnimplementedConfigKnobsAreMarkedNotYetEnforcedInSchema) {
  std::ifstream f(SourcePath("src/config/config-schema.json"));
  ASSERT_TRUE(f.is_open());
  json schema = json::parse(f);

  auto expect_reserved = [&](const std::vector<std::string>& path) {
    const json* node = &schema;
    for (const auto& key : path) {
      ASSERT_TRUE(node->contains(key)) << key;
      node = &(*node)[key];
    }
    ASSERT_TRUE(node->contains("description"));
    const std::string description = (*node)["description"].get<std::string>();
    EXPECT_NE(description.find("Reserved / not yet enforced"), std::string::npos) << description;
  };

  expect_reserved({"properties", "build", "properties", "parallelism"});
  expect_reserved({"properties", "build", "properties", "throttle_ms"});
  expect_reserved({"properties", "replication", "properties", "reconnect_backoff_min_ms"});
  expect_reserved({"properties", "replication", "properties", "reconnect_backoff_max_ms"});
  expect_reserved({"properties", "memory", "properties", "hard_limit_mb"});
  expect_reserved({"properties", "memory", "properties", "soft_target_mb"});
  expect_reserved({"properties", "memory", "properties", "arena_chunk_mb"});
  expect_reserved({"properties", "memory", "properties", "minute_epoch"});
}

TEST(ConfigTest, BinlogSchemaAllowsOnlyRequiredValues) {
  std::ifstream f(SourcePath("src/config/config-schema.json"));
  ASSERT_TRUE(f.is_open());
  json schema = json::parse(f);

  const auto& binlog_format = schema["properties"]["mysql"]["properties"]["binlog_format"];
  ASSERT_TRUE(binlog_format.contains("enum"));
  ASSERT_EQ(binlog_format["enum"].size(), 1u);
  EXPECT_EQ(binlog_format["enum"][0].get<std::string>(), "ROW");

  const auto& row_image = schema["properties"]["mysql"]["properties"]["binlog_row_image"];
  ASSERT_TRUE(row_image.contains("enum"));
  ASSERT_EQ(row_image["enum"].size(), 1u);
  EXPECT_EQ(row_image["enum"][0].get<std::string>(), "FULL");
}

TEST(ConfigTest, NetworkAclSchemaDoesNotExcludeIpv6Cidrs) {
  std::ifstream schema_file(SourcePath("src/config/config-schema.json"));
  ASSERT_TRUE(schema_file.is_open());
  const json schema = json::parse(schema_file);

  const auto& cidr_items = schema["properties"]["network"]["properties"]["allow_cidrs"]["items"];
  EXPECT_EQ(cidr_items["type"], "string");
  EXPECT_FALSE(cidr_items.contains("pattern"));
  EXPECT_NE(schema["properties"]["network"]["properties"]["allow_cidrs"]["description"].get<std::string>().find("IPv6"),
            std::string::npos);
}

TEST(ConfigTest, CMakeRequiresIcuWhenEnabled) {
  std::ifstream f(SourcePath("CMakeLists.txt"));
  ASSERT_TRUE(f.is_open());
  const std::string cmake((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());

  EXPECT_NE(cmake.find("message(FATAL_ERROR"), std::string::npos);
  EXPECT_NE(cmake.find("ICU not found"), std::string::npos);
  EXPECT_NE(cmake.find("-DUSE_ICU=OFF"), std::string::npos);
}

/**
 * @brief Test loading valid JSON configuration file
 */
TEST(ConfigTest, LoadValidJSONConfig) {
  // Create JSON config file
  json j = {{"mysql",
             {{"host", "127.0.0.1"},
              {"port", 3306},
              {"user", "json_user"},
              {"password", "json_pass"},
              {"database", "json_db"},
              {"use_gtid", true},
              {"binlog_format", "ROW"},
              {"binlog_row_image", "FULL"},
              {"connect_timeout_ms", 5000}}},
            {"tables",
             {{{"name", "json_table"},
               {"primary_key", "id"},
               {"text_source", {{"column", "content"}}},
               {"ngram_size", 2},
               {"posting", {{"block_size", 256}, {"freq_bits", 8}, {"use_roaring", "always"}}}}}},
            {"replication", {{"enable", true}, {"server_id", 200}, {"start_from", "latest"}}},
            {"logging", {{"level", "info"}, {"format", "json"}}}};

  const auto path = TempConfigPath("test_config.json");
  std::ofstream f(path);
  f << j.dump(2);
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // MySQL config
  EXPECT_EQ(config.mysql.host, "127.0.0.1");
  EXPECT_EQ(config.mysql.port, 3306);
  EXPECT_EQ(config.mysql.user, "json_user");
  EXPECT_EQ(config.mysql.password, "json_pass");
  EXPECT_EQ(config.mysql.database, "json_db");

  // Tables
  ASSERT_EQ(config.tables.size(), 1);
  const auto& table = config.tables[0];
  EXPECT_EQ(table.name, "json_table");
  EXPECT_EQ(table.primary_key, "id");
  EXPECT_EQ(table.text_source.column, "content");
  EXPECT_EQ(table.ngram_size, 2);

  // Posting config
  EXPECT_EQ(table.posting.block_size, 256);
  EXPECT_EQ(table.posting.freq_bits, 8);
  EXPECT_EQ(table.posting.use_roaring, "always");

  // Replication config
  EXPECT_TRUE(config.replication.enable);
  EXPECT_EQ(config.replication.server_id, 200U);
  EXPECT_EQ(config.replication.start_from, "latest");

  // Logging config
  EXPECT_EQ(config.logging.level, "info");
  EXPECT_EQ(config.logging.format, "json");
}

TEST(ConfigTest, RejectsUnsupportedBinlogRowImage) {
  json j = {
      {"mysql",
       {{"host", "127.0.0.1"},
        {"port", 3306},
        {"user", "json_user"},
        {"password", "json_pass"},
        {"database", "json_db"},
        {"use_gtid", true},
        {"binlog_format", "ROW"},
        {"binlog_row_image", "MINIMAL"}}},
      {"tables",
       {{{"name", "json_table"}, {"primary_key", "id"}, {"text_source", {{"column", "content"}}}, {"ngram_size", 2}}}}};

  const auto path = TempConfigPath("test_invalid_row_image.json");
  std::ofstream f(path);
  f << j.dump(2);
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_FALSE(config_result);
  EXPECT_EQ(config_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(config_result.error().message().find("binlog_row_image"), std::string::npos);
}

TEST(ConfigTest, RejectsUnsupportedBinlogFormatFromJsonSchema) {
  json j = {
      {"mysql",
       {{"host", "127.0.0.1"},
        {"port", 3306},
        {"user", "json_user"},
        {"password", "json_pass"},
        {"database", "json_db"},
        {"use_gtid", true},
        {"binlog_format", "MIXED"},
        {"binlog_row_image", "FULL"}}},
      {"tables",
       {{{"name", "json_table"}, {"primary_key", "id"}, {"text_source", {{"column", "content"}}}, {"ngram_size", 2}}}}};

  const auto path = TempConfigPath("test_invalid_binlog_format.json");
  std::ofstream f(path);
  f << j.dump(2);
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_FALSE(config_result);
  EXPECT_EQ(config_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(config_result.error().message().find("binlog_format"), std::string::npos);
}

TEST(ConfigTest, RejectsUnsupportedBinlogFormatFromYamlSchema) {
  const auto path = TempConfigPath("test_invalid_binlog_format.yaml");
  std::ofstream f(path);
  f << "mysql:\n"
    << "  host: 127.0.0.1\n"
    << "  port: 3306\n"
    << "  user: yaml_user\n"
    << "  password: yaml_pass\n"
    << "  database: yaml_db\n"
    << "  binlog_format: MIXED\n"
    << "  binlog_row_image: FULL\n"
    << "tables:\n"
    << "  - name: yaml_table\n"
    << "    primary_key: id\n"
    << "    text_source:\n"
    << "      column: content\n";
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_FALSE(config_result);
  EXPECT_EQ(config_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(config_result.error().message().find("binlog_format"), std::string::npos);
}

/**
 * @brief Test loading JSON config with built-in schema validation
 */
TEST(ConfigTest, LoadJSONConfigWithSchemaValidation) {
  // Create valid JSON config
  json config_json = {{"mysql", {{"user", "test_user"}, {"password", "test_pass"}, {"database", "test_db"}}},
                      {"tables", {{{"name", "test_table"}, {"text_source", {{"column", "content"}}}}}},
                      {"replication", {{"server_id", 100}}}};

  std::ofstream f("valid_config.json");
  f << config_json.dump(2);
  f.close();

  // Should load successfully with built-in schema validation
  auto config_result = LoadConfig("valid_config.json");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;
  EXPECT_EQ(config.mysql.user, "test_user");
  EXPECT_EQ(config.tables.size(), 1);
}

/**
 * @brief Test JSON config with invalid data against built-in schema
 */
TEST(ConfigTest, LoadInvalidJSONWithSchemaValidation) {
  // Create invalid JSON config (missing required "user" field)
  json config_json = {{"mysql", {{"password", "test_pass"}, {"database", "test_db"}}},
                      {"tables", {{{"name", "test_table"}, {"text_source", {{"column", "content"}}}}}}};

  std::ofstream f("invalid_config.json");
  f << config_json.dump(2);
  f.close();

  // Should throw validation error (built-in schema requires "user" field)
  auto result = LoadConfig("invalid_config.json");
  EXPECT_FALSE(result);
}

/**
 * @brief Test auto-detection of file format
 */
TEST(ConfigTest, AutoDetectFormat) {
  // Create YAML file without .yaml extension
  std::ofstream yaml_file("config_no_ext");
  yaml_file << "mysql:\n";
  yaml_file << "  host: localhost\n";
  yaml_file << "  user: root\n";
  yaml_file << "  password: pass\n";
  yaml_file << "  database: testdb\n";
  yaml_file << "replication:\n";
  yaml_file << "  enable: false\n";
  yaml_file << "tables:\n";
  yaml_file << "  - name: test\n";
  yaml_file << "    text_source:\n";
  yaml_file << "      column: text\n";
  yaml_file.close();

  // Should auto-detect as YAML and load successfully
  auto config_result = LoadConfig("config_no_ext");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;
  EXPECT_EQ(config.mysql.user, "root");
}

TEST(ConfigTest, UnknownExtensionYamlFallbackHonorsCustomSchema) {
  const auto config_path = TempConfigPath("config_custom_schema_ext");
  std::ofstream yaml_file(config_path);
  yaml_file << "mysql:\n";
  yaml_file << "  host: forbidden-host\n";
  yaml_file << "  user: root\n";
  yaml_file << "  password: pass\n";
  yaml_file << "  database: testdb\n";
  yaml_file << "replication:\n";
  yaml_file << "  enable: false\n";
  yaml_file << "tables:\n";
  yaml_file << "  - name: test\n";
  yaml_file << "    text_source:\n";
  yaml_file << "      column: text\n";
  yaml_file.close();

  const auto schema_path = TempConfigPath("custom_host_schema.json");
  json schema = {
      {"type", "object"},
      {"properties",
       {{"mysql", {{"type", "object"}, {"properties", {{"host", {{"type", "string"}, {"const", "allowed-host"}}}}}}}}}};
  std::ofstream schema_file(schema_path);
  schema_file << schema.dump(2);
  schema_file.close();

  auto result = LoadConfig(config_path, schema_path);

  EXPECT_FALSE(result) << "Unknown-extension YAML fallback must apply the provided schema";
  EXPECT_NE(result.error().message().find("schema"), std::string::npos);
}

/**
 * @brief Test loading invalid JSON
 */
TEST(ConfigTest, LoadInvalidJSON) {
  // Create invalid JSON file
  std::ofstream f("invalid.json");
  f << "{\"mysql\": {\"user\": \"test\",}}\n";  // trailing comma is invalid
  f.close();

  auto result = LoadConfig("invalid.json");
  EXPECT_FALSE(result);
}

/**
 * @brief Test JSON config with unknown keys (should fail with schema validation)
 */
TEST(ConfigTest, JSONConfigWithUnknownKeys) {
  // Create JSON config with unknown field
  json config_json = {{"mysql",
                       {{"user", "test_user"},
                        {"password", "test_pass"},
                        {"database", "test_db"},
                        {"unknown_field", "should_be_rejected"}}},
                      {"tables", {{{"name", "test_table"}, {"text_source", {{"column", "content"}}}}}},
                      {"replication", {{"server_id", 100}}}};

  std::ofstream f("unknown_keys.json");
  f << config_json.dump(2);
  f.close();

  // With built-in schema validation, unknown keys should be rejected
  auto result = LoadConfig("unknown_keys.json");
  EXPECT_FALSE(result);
}

/**
 * @brief Test LoadConfigYaml legacy function
 */
TEST(ConfigTest, LoadConfigYamlLegacy) {
  std::ofstream f("legacy.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: legacy_user\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfigYaml("legacy.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;
  EXPECT_EQ(config.mysql.user, "legacy_user");
}

/**
 * @brief Test LoadConfigJson function
 */
TEST(ConfigTest, LoadConfigJsonFunction) {
  json config_json = {{"mysql", {{"user", "json_func_user"}, {"password", "pass"}, {"database", "db"}}},
                      {"tables", {{{"name", "test"}, {"text_source", {{"column", "content"}}}}}},
                      {"replication", {{"server_id", 300}}}};

  std::ofstream f("func_test.json");
  f << config_json.dump(2);
  f.close();

  auto config_result = LoadConfigJson("func_test.json");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;
  EXPECT_EQ(config.mysql.user, "json_func_user");
  EXPECT_EQ(config.replication.server_id, 300U);
}

/**
 * @brief Test MySQL SSL/TLS configuration defaults
 */
TEST(ConfigTest, MysqlSslDefaults) {
  std::ofstream f("ssl_defaults.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfig("ssl_defaults.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // Check SSL defaults
  EXPECT_FALSE(config.mysql.ssl_enable);
  EXPECT_TRUE(config.mysql.ssl_ca.empty());
  EXPECT_TRUE(config.mysql.ssl_cert.empty());
  EXPECT_TRUE(config.mysql.ssl_key.empty());
  EXPECT_TRUE(config.mysql.ssl_verify_server_cert);
}

/**
 * @brief Test MySQL SSL/TLS configuration with all options
 */
TEST(ConfigTest, MysqlSslConfiguration) {
  std::ofstream f("ssl_config.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "  ssl_enable: true\n";
  f << "  ssl_ca: /path/to/ca-cert.pem\n";
  f << "  ssl_cert: /path/to/client-cert.pem\n";
  f << "  ssl_key: /path/to/client-key.pem\n";
  f << "  ssl_verify_server_cert: false\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfig("ssl_config.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  EXPECT_TRUE(config.mysql.ssl_enable);
  EXPECT_EQ(config.mysql.ssl_ca, "/path/to/ca-cert.pem");
  EXPECT_EQ(config.mysql.ssl_cert, "/path/to/client-cert.pem");
  EXPECT_EQ(config.mysql.ssl_key, "/path/to/client-key.pem");
  EXPECT_FALSE(config.mysql.ssl_verify_server_cert);
}

TEST(ConfigTest, MysqlIgnoredDdlPrefixesRejectDml) {
  std::ofstream valid("ignored_ddl_prefixes.yaml");
  valid << "mysql:\n  host: localhost\n  user: root\n  password: pass\n  database: testdb\n";
  valid << "  ignored_ddl_prefixes: [\"CREATE OR REPLACE TABLE\", \"ANALYZE TABLE\"]\n";
  valid << "replication:\n  enable: false\n";
  valid << "tables:\n  - name: test\n    text_source:\n      column: text\n";
  valid.close();
  auto valid_result = LoadConfig("ignored_ddl_prefixes.yaml");
  ASSERT_TRUE(valid_result) << valid_result.error().to_string();
  EXPECT_EQ(valid_result->mysql.ignored_ddl_prefixes.size(), 2U);

  std::ofstream invalid("ignored_ddl_prefixes_dml.yaml");
  invalid << "mysql:\n  host: localhost\n  user: root\n  password: pass\n  database: testdb\n";
  invalid << "  ignored_ddl_prefixes: [\"UPDATE posts\"]\n";
  invalid << "replication:\n  enable: false\n";
  invalid << "tables:\n  - name: test\n    text_source:\n      column: text\n";
  invalid.close();
  auto invalid_result = LoadConfig("ignored_ddl_prefixes_dml.yaml");
  ASSERT_FALSE(invalid_result);
  EXPECT_EQ(invalid_result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
}

/**
 * @brief Test MySQL SSL/TLS with partial configuration
 */
TEST(ConfigTest, MysqlSslPartialConfiguration) {
  std::ofstream f("ssl_partial.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "  ssl_enable: true\n";
  f << "  ssl_ca: /path/to/ca-cert.pem\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfig("ssl_partial.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  EXPECT_TRUE(config.mysql.ssl_enable);
  EXPECT_EQ(config.mysql.ssl_ca, "/path/to/ca-cert.pem");
  EXPECT_TRUE(config.mysql.ssl_cert.empty());
  EXPECT_TRUE(config.mysql.ssl_key.empty());
  EXPECT_TRUE(config.mysql.ssl_verify_server_cert);  // default
}

TEST(ConfigTest, MysqlTlsVerificationRequiresCaCertificate) {
  std::ofstream f("ssl_missing_ca.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "  ssl_enable: true\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto result = LoadConfig("ssl_missing_ca.yaml");
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
}

/**
 * @brief Test cache memory exceeding 50% of physical memory
 */
TEST(ConfigTest, CacheMemoryExceedsPhysicalMemoryLimit) {
  auto system_info = mygram::utils::GetSystemMemoryInfo();
  if (!system_info) {
    GTEST_SKIP() << "Cannot get system memory info, skipping test";
  }

  // Calculate more than 50% of physical memory in MB
  uint64_t physical_memory_mb = system_info->total_physical_bytes / 1024 / 1024;
  uint64_t excessive_cache_mb = static_cast<uint64_t>(physical_memory_mb * 0.6);  // 60% > 50%

  std::ofstream f("cache_excessive.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f << "cache:\n";
  f << "  enabled: true\n";
  f << "  max_memory_mb: " << excessive_cache_mb << "\n";
  f.close();

  auto result = LoadConfig("cache_excessive.yaml");
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("Cache configuration error") != std::string::npos);
    EXPECT_TRUE(error_msg.find("exceeds safe limit") != std::string::npos);
  }
}

/**
 * @brief Test cache memory within 50% of physical memory
 */
TEST(ConfigTest, CacheMemoryWithinPhysicalMemoryLimit) {
  auto system_info = mygram::utils::GetSystemMemoryInfo();
  if (!system_info) {
    GTEST_SKIP() << "Cannot get system memory info, skipping test";
  }

  // Calculate less than 50% of physical memory in MB
  uint64_t physical_memory_mb = system_info->total_physical_bytes / 1024 / 1024;
  uint64_t safe_cache_mb = static_cast<uint64_t>(physical_memory_mb * 0.3);  // 30% < 50%

  std::ofstream f("cache_safe.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f << "cache:\n";
  f << "  enabled: true\n";
  f << "  max_memory_mb: " << safe_cache_mb << "\n";
  f.close();

  // Should load successfully
  auto config_result = LoadConfig("cache_safe.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;
  EXPECT_TRUE(config.cache.enabled);
  EXPECT_EQ(config.cache.max_memory_bytes, safe_cache_mb * 1024 * 1024);
}

/**
 * @brief Test cache disabled does not trigger memory validation
 */
TEST(ConfigTest, CacheDisabledNoMemoryValidation) {
  auto system_info = mygram::utils::GetSystemMemoryInfo();
  if (!system_info) {
    GTEST_SKIP() << "Cannot get system memory info, skipping test";
  }

  // Even with excessive memory setting, disabled cache should not fail
  uint64_t physical_memory_mb = system_info->total_physical_bytes / 1024 / 1024;
  uint64_t excessive_cache_mb = static_cast<uint64_t>(physical_memory_mb * 0.9);  // 90% > 50%

  std::ofstream f("cache_disabled.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f << "cache:\n";
  f << "  enabled: false\n";
  f << "  max_memory_mb: " << excessive_cache_mb << "\n";
  f.close();

  // Should load successfully because cache is disabled
  auto config_result = LoadConfig("cache_disabled.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;
  EXPECT_FALSE(config.cache.enabled);
}

/**
 * @brief Test session_timeout_sec default value
 */
TEST(ConfigTest, SessionTimeoutDefault) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_default.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_default.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // Should use default value (3600 seconds = 1 hour)
  EXPECT_EQ(config.mysql.session_timeout_sec, 3600);

  std::remove("test_session_timeout_default.yaml");
}

/**
 * @brief Test session_timeout_sec custom value
 */
TEST(ConfigTest, SessionTimeoutCustomValue) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
  session_timeout_sec: 7200
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_custom.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_custom.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // Should use custom value (7200 seconds = 2 hours)
  EXPECT_EQ(config.mysql.session_timeout_sec, 7200);

  std::remove("test_session_timeout_custom.yaml");
}

/**
 * @brief Test session_timeout_sec validation (minimum)
 */
TEST(ConfigTest, SessionTimeoutValidationMin) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
  session_timeout_sec: 30
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_min.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_min.yaml");
  // Should fail validation (minimum is 60)
  EXPECT_FALSE(config_result);
  if (!config_result) {
    EXPECT_TRUE(config_result.error().message().find("session_timeout_sec") != std::string::npos);
  }

  std::remove("test_session_timeout_min.yaml");
}

/**
 * @brief Test session_timeout_sec validation (maximum)
 */
TEST(ConfigTest, SessionTimeoutValidationMax) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
  session_timeout_sec: 90000
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_max.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_max.yaml");
  // Should fail validation (maximum is 86400 = 24 hours)
  EXPECT_FALSE(config_result);
  if (!config_result) {
    EXPECT_TRUE(config_result.error().message().find("session_timeout_sec") != std::string::npos);
  }

  std::remove("test_session_timeout_max.yaml");
}

/**
 * @brief Test MySQL port range validation rejects out-of-range ports
 */
TEST(ConfigTest, MysqlPortRangeValidation) {
  // Port 0 should be rejected
  {
    std::ofstream f("port_zero.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "  port: 0\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("port_zero.yaml");
    EXPECT_FALSE(result) << "Port 0 should be rejected";
    std::remove("port_zero.yaml");
  }

  // Negative port should be rejected
  {
    std::ofstream f("port_negative.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "  port: -1\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("port_negative.yaml");
    EXPECT_FALSE(result) << "Port -1 should be rejected";
    std::remove("port_negative.yaml");
  }

  // Port exceeding 65535 should be rejected
  {
    std::ofstream f("port_too_large.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "  port: 99999\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("port_too_large.yaml");
    EXPECT_FALSE(result) << "Port 99999 should be rejected";
    std::remove("port_too_large.yaml");
  }
}

TEST(ConfigTest, QuotedNumericYamlScalarsRemainStrings) {
  const std::string path = TempConfigPath("quoted_numeric_strings.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  user: \"12345\"\n"
       << "  password: \"67890\"\n"
       << "  database: \"24680\"\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: \"13579\"\n"
       << "    primary_key: \"123\"\n"
       << "    text_source:\n"
       << "      column: \"456\"\n";
  file.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->mysql.user, "12345");
  EXPECT_EQ(result->mysql.password, "67890");
  EXPECT_EQ(result->mysql.database, "24680");
  EXPECT_EQ(result->tables[0].name, "13579");
  EXPECT_EQ(result->tables[0].primary_key, "123");
  EXPECT_EQ(result->tables[0].text_source.column, "456");
  std::filesystem::remove(path);
}

TEST(ConfigTest, MediumintFilterTypesPassSchemaAndParser) {
  const std::string path = TempConfigPath("mediumint_filters.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  user: test\n"
       << "  database: test\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source:\n"
       << "      column: body\n"
       << "    required_filters:\n"
       << "      - {name: status, type: mediumint, op: '=', value: 1}\n"
       << "    filters:\n"
       << "      - {name: score, type: mediumint_unsigned}\n";
  file.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->tables[0].required_filters[0].type, "mediumint");
  EXPECT_EQ(result->tables[0].filters[0].type, "mediumint_unsigned");
  std::filesystem::remove(path);
}

TEST(ConfigTest, TableWithoutTextSourceIsRejected) {
  const std::string path = TempConfigPath("missing_text_source.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  user: test\n"
       << "  database: test\n"
       << "tables:\n"
       << "  - name: docs\n";
  file.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  std::filesystem::remove(path);
}

TEST(ConfigTest, MysqlPortEnvironmentOverrideEnforcesSchemaRange) {
  const std::string path = TempConfigPath("env_port_range.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  user: test\n"
       << "  database: test\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PORT", "999999", 1), 0);
  auto result = LoadConfig(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PORT"), 0);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
  std::filesystem::remove(path);
}

/**
 * @brief MYGRAM_API_ADMIN_TOKEN must apply even without an api: block.
 *
 * The env-var override exists precisely so credentials can stay out of the
 * config file; admin_token resolution is independent of the api: section, so a
 * file without it still consults the environment.
 */
TEST(ConfigTest, AdminTokenEnvironmentOverrideAppliesWithoutApiBlock) {
  const std::string path = TempConfigPath("env_admin_token_no_api_block.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  host: localhost\n"
       << "  user: test\n"
       << "  password: pass\n"
       << "  database: test\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_API_ADMIN_TOKEN", "env-admin-token", 1), 0);
  auto result = LoadConfig(path);
  ASSERT_EQ(::unsetenv("MYGRAM_API_ADMIN_TOKEN"), 0);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->api.admin_token, "env-admin-token");
}

/**
 * @brief MYGRAM_MYSQL_* env overrides must apply even without a mysql: block.
 *
 * The same "credentials stay out of the file" contract MYGRAM_API_ADMIN_TOKEN
 * relies on: ParseMysqlConfig runs even without a mysql: section, so the
 * environment is still consulted for the mysql.* fields.
 */
TEST(ConfigTest, MysqlEnvironmentOverridesApplyWithoutMysqlBlock) {
  const std::string path = TempConfigPath("env_mysql_no_mysql_block.yaml");
  std::ofstream file(path);
  file << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_HOST", "env-host", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PORT", "3307", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_USER", "env-user", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PASSWORD", "env-password", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_DATABASE", "env-database", 1), 0);
  auto result = LoadConfig(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_HOST"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PORT"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_USER"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PASSWORD"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_DATABASE"), 0);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->mysql.host, "env-host");
  EXPECT_EQ(result->mysql.port, 3307);
  EXPECT_EQ(result->mysql.user, "env-user");
  EXPECT_EQ(result->mysql.password, "env-password");
  EXPECT_EQ(result->mysql.database, "env-database");
}

TEST(ConfigTest, ValidationOnlyLoadIgnoresEnvironmentOverrides) {
  const std::string path = TempConfigPath("validation_ignores_env.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  host: file-host\n"
       << "  port: 3307\n"
       << "  user: file-user\n"
       << "  password: file-password\n"
       << "  database: file-database\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_HOST", "environment-host", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PORT", "999999", 1), 0);
  auto result = LoadConfigForValidation(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_HOST"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PORT"), 0);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->mysql.host, "file-host");
  EXPECT_EQ(result->mysql.port, 3307);
  std::filesystem::remove(path);
}

TEST(ConfigTest, ValidationOnlyMissingUserDoesNotOfferEnvironmentOverrideAsRemedy) {
  const std::string path = TempConfigPath("validation_missing_user.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  database: file-database\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_USER", "environment-user", 1), 0);
  auto startup = LoadConfig(path);
  auto validation = LoadConfigForValidation(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_USER"), 0);

  // The same file the server starts from is rejected by the validation-only
  // parse, so its message has to describe the remedy that parse honours.
  ASSERT_TRUE(startup) << startup.error().to_string();
  ASSERT_FALSE(validation);
  EXPECT_EQ(validation.error().code(), mygram::utils::ErrorCode::kConfigMissingRequired);
  EXPECT_NE(validation.error().message().find("not applied when validating a file"), std::string::npos)
      << validation.error().message();

  std::filesystem::remove(path);
}

TEST(ConfigTest, RuntimeRateLimitBoundsMatchSchema) {
  std::ifstream schema_file(SourcePath("src/config/config-schema.json"));
  ASSERT_TRUE(schema_file.is_open());
  const json schema = json::parse(schema_file);
  const auto& rate_limiting = schema["properties"]["api"]["properties"]["rate_limiting"]["properties"];
  EXPECT_EQ(rate_limiting["capacity"]["maximum"].get<int>(), ApiConfig::kMaxRateLimitCapacity);
  EXPECT_EQ(rate_limiting["refill_rate"]["maximum"].get<int>(), ApiConfig::kMaxRateLimitRefillRate);
}

TEST(ConfigTest, MemoryHardAndSoftLimitsAcceptIntMaxAndRejectLargerValues) {
  const json permissive_schema = {{"type", "object"}};
  const json base_config = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"tables", json::array({{{"name", "docs"}, {"text_source", {{"column", "body"}}}}})},
  };

  for (const auto* field : {"hard_limit_mb", "soft_target_mb"}) {
    json at_int_max = base_config;
    at_int_max["memory"][field] = 2147483647;
    const auto accepted = ValidateConfigJson(at_int_max.dump(), permissive_schema.dump());
    ASSERT_TRUE(accepted) << field << ": " << accepted.error().to_string();

    json above_int_max = base_config;
    above_int_max["memory"][field] = 2147483648LL;
    const auto rejected = ValidateConfigJson(above_int_max.dump(), permissive_schema.dump());
    ASSERT_FALSE(rejected) << field;
    EXPECT_NE(rejected.error().message().find(field), std::string::npos) << rejected.error().to_string();
  }
}

TEST(ConfigTest, CacheMemorySchemaMatchesParserUpperBound) {
  const json permissive_schema = {{"type", "object"}};
  const json base_config = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"tables", json::array({{{"name", "docs"}, {"text_source", {{"column", "body"}}}}})},
  };

  json at_maximum = base_config;
  at_maximum["cache"]["max_memory_mb"] = 1048576;
  const auto accepted = ValidateConfigJson(at_maximum.dump(), permissive_schema.dump());
  ASSERT_TRUE(accepted) << accepted.error().to_string();

  json above_maximum = base_config;
  above_maximum["cache"]["max_memory_mb"] = 1048577;
  const auto rejected = ValidateConfigJson(above_maximum.dump(), permissive_schema.dump());
  ASSERT_FALSE(rejected);
  EXPECT_NE(rejected.error().message().find("max_memory_mb"), std::string::npos) << rejected.error().to_string();
}

TEST(ConfigTest, CustomSchemaCannotRelaxBuiltInRangeOrEnumConstraints) {
  const json permissive_schema = {{"type", "object"}};
  const json base_config = {
      {"mysql", {{"user", "test"}, {"database", "test"}}},
      {"tables", json::array({{{"name", "docs"}, {"text_source", {{"column", "body"}}}}})},
  };

  json invalid_port = base_config;
  invalid_port["mysql"]["port"] = 70000;
  auto port_result = ValidateConfigJson(invalid_port.dump(), permissive_schema.dump());
  ASSERT_FALSE(port_result);
  EXPECT_EQ(port_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(port_result.error().message().find("built-in schema"), std::string::npos);

  json invalid_log_level = base_config;
  invalid_log_level["logging"]["level"] = "trace";
  auto enum_result = ValidateConfigJson(invalid_log_level.dump(), permissive_schema.dump());
  ASSERT_FALSE(enum_result);
  EXPECT_EQ(enum_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(enum_result.error().message().find("built-in schema"), std::string::npos);
}

TEST(ConfigTest, CustomSchemaAddsConstraintsAfterBuiltInValidation) {
  const json config_json = {
      {"mysql", {{"user", "test"}, {"database", "test"}}},
      {"tables", json::array({{{"name", "docs"}, {"text_source", {{"column", "body"}}}}})},
  };
  const json custom_schema = {
      {"type", "object"},
      {"properties",
       {{"mysql",
         {{"type", "object"},
          {"properties", {{"user", {{"const", "deployment-user"}}}}},
          {"required", json::array({"user"})}}}}},
  };

  const auto result = ValidateConfigJson(config_json.dump(), custom_schema.dump());
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(result.error().message().find("custom schema"), std::string::npos);
}

/**
 * @brief Test ToFilterConfig converts a single RequiredFilterConfig correctly
 */
TEST(ConfigTest, ToFilterConfigConvertsSingleConfig) {
  RequiredFilterConfig req;
  req.name = "status";
  req.type = "int";
  req.op = "=";
  req.value = "1";
  req.bitmap_index = true;

  FilterConfig result = ToFilterConfig(req);

  EXPECT_EQ(result.name, "status");
  EXPECT_EQ(result.type, "int");
  EXPECT_TRUE(result.bitmap_index);
  EXPECT_FALSE(result.dict_compress);
  // bucket and other FilterConfig-only fields should be default (empty)
  EXPECT_TRUE(result.bucket.empty());
}

/**
 * @brief Test ToFilterConfigs converts a vector of RequiredFilterConfigs
 */
TEST(ConfigTest, ToFilterConfigsConvertsVector) {
  std::vector<RequiredFilterConfig> required;

  RequiredFilterConfig req1;
  req1.name = "status";
  req1.type = "int";
  req1.op = "=";
  req1.value = "1";
  req1.bitmap_index = true;
  required.push_back(req1);

  RequiredFilterConfig req2;
  req2.name = "category";
  req2.type = "string";
  req2.op = "!=";
  req2.value = "deleted";
  req2.bitmap_index = false;
  required.push_back(req2);

  std::vector<FilterConfig> result = ToFilterConfigs(required);

  ASSERT_EQ(result.size(), 2);

  EXPECT_EQ(result[0].name, "status");
  EXPECT_EQ(result[0].type, "int");
  EXPECT_TRUE(result[0].bitmap_index);
  EXPECT_FALSE(result[0].dict_compress);

  EXPECT_EQ(result[1].name, "category");
  EXPECT_EQ(result[1].type, "string");
  EXPECT_FALSE(result[1].bitmap_index);
  EXPECT_FALSE(result[1].dict_compress);
}

/**
 * @brief Test ToFilterConfigs with empty input returns empty vector
 */
TEST(ConfigTest, ToFilterConfigsEmptyInput) {
  std::vector<RequiredFilterConfig> empty_required;

  std::vector<FilterConfig> result = ToFilterConfigs(empty_required);

  EXPECT_TRUE(result.empty());
}

// =============================================================================
// Expected<Config, Error> contract tests
// =============================================================================

/**
 * @brief Test that loading an invalid config returns an Error via Expected
 *        (not via exception)
 */
TEST(ConfigTest, InvalidConfigReturnsExpectedError) {
  // Create a config with a semantic error (invalid replication with server_id=0)
  std::ofstream f("expected_error_test.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  start_from: snapshot\n";
  // Missing server_id with replication enabled - should cause an error
  f.close();

  auto result = LoadConfig("expected_error_test.yaml");

  // Must return an error through Expected, not throw
  EXPECT_FALSE(result);
  if (!result) {
    // Error should have a meaningful message
    EXPECT_FALSE(result.error().message().empty());
    // Error code should be set
    EXPECT_NE(result.error().code(), mygram::utils::ErrorCode::kSuccess);
  }

  std::remove("expected_error_test.yaml");
}

/**
 * @brief Test that a valid minimal config returns Expected with value
 */
TEST(ConfigTest, ValidConfigReturnsExpectedValue) {
  std::ofstream f("expected_value_test.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto result = LoadConfig("expected_value_test.yaml");

  // Must succeed
  ASSERT_TRUE(result) << "Expected success, got error: " << result.error().to_string();

  // Access the value without exceptions
  const Config& config = *result;
  EXPECT_EQ(config.mysql.host, "localhost");
  EXPECT_EQ(config.mysql.user, "root");
  ASSERT_EQ(config.tables.size(), 1);
  EXPECT_EQ(config.tables[0].name, "test");

  std::remove("expected_value_test.yaml");
}

TEST(ConfigTest, RejectsEnumAndSetFilterTypes) {
  {
    std::ofstream f("enum_filter_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    filters:\n";
    f << "      - name: status\n";
    f << "        type: enum\n";
  }

  auto enum_result = LoadConfig("enum_filter_test.yaml");
  ASSERT_FALSE(enum_result);
  EXPECT_FALSE(enum_result.error().message().empty());
  std::remove("enum_filter_test.yaml");

  {
    std::ofstream f("set_required_filter_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    required_filters:\n";
    f << "      - name: flags\n";
    f << "        type: set\n";
    f << "        op: \"=\"\n";
    f << "        value: active\n";
  }

  auto set_result = LoadConfig("set_required_filter_test.yaml");
  ASSERT_FALSE(set_result);
  EXPECT_FALSE(set_result.error().message().empty());
  std::remove("set_required_filter_test.yaml");
}

TEST(ConfigTest, RejectsConflictingTypesForSameRequiredAndOptionalFilterColumn) {
  {
    std::ofstream f("conflicting_filter_types_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    required_filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        op: \"=\"\n";
    f << "        value: true\n";
    f << "    filters:\n";
    f << "      - name: enabled\n";
    f << "        type: string\n";
  }

  auto result = LoadConfig("conflicting_filter_types_test.yaml");
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("conflicting types"), std::string::npos);
  std::remove("conflicting_filter_types_test.yaml");
}

TEST(ConfigTest, UnifiesSameTypeRequiredAndOptionalFilterColumn) {
  {
    std::ofstream f("unified_filter_column_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "replication:\n";
    f << "  enable: false\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    required_filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        op: \"=\"\n";
    f << "        value: true\n";
    f << "    filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        bitmap_index: true\n";
  }

  auto result = LoadConfig("unified_filter_column_test.yaml");
  ASSERT_TRUE(result) << result.error().message();
  ASSERT_EQ(result->tables.size(), 1);
  auto unified = BuildUnifiedFilterConfigs(result->tables.front());
  ASSERT_EQ(unified.size(), 1);
  EXPECT_EQ(unified.front().name, "enabled");
  EXPECT_EQ(unified.front().type, "boolean");
  EXPECT_TRUE(unified.front().bitmap_index);
  std::remove("unified_filter_column_test.yaml");
}

TEST(ConfigTest, RejectsOrderingOperatorForBooleanRequiredFilter) {
  {
    std::ofstream f("boolean_required_operator_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    required_filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        op: \">\"\n";
    f << "        value: false\n";
  }

  auto result = LoadConfig("boolean_required_operator_test.yaml");
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("supports only"), std::string::npos);
  std::remove("boolean_required_operator_test.yaml");
}

/**
 * @brief Test that a completely empty file returns Error (not throws)
 */
TEST(ConfigTest, EmptyFileReturnsExpectedError) {
  std::ofstream f("empty_config_test.yaml");
  f << "";
  f.close();

  auto result = LoadConfig("empty_config_test.yaml");
  EXPECT_FALSE(result);

  std::remove("empty_config_test.yaml");
}

/**
 * @brief Test ngram_size range validation (must be 1-10)
 */
TEST(ConfigTest, NgramSizeRangeValidation) {
  // ngram_size = 0 should be rejected
  {
    std::ofstream f("ngram_zero.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "replication:\n";
    f << "  enable: false\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    ngram_size: 0\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("ngram_zero.yaml");
    EXPECT_FALSE(result) << "ngram_size=0 should be rejected";
    std::remove("ngram_zero.yaml");
  }

  // ngram_size = 11 should be rejected
  {
    std::ofstream f("ngram_too_large.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "replication:\n";
    f << "  enable: false\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    ngram_size: 11\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("ngram_too_large.yaml");
    EXPECT_FALSE(result) << "ngram_size=11 should be rejected";
    std::remove("ngram_too_large.yaml");
  }

  // ngram_size = 5 should be accepted
  {
    std::ofstream f("ngram_valid.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "replication:\n";
    f << "  enable: false\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    ngram_size: 5\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("ngram_valid.yaml");
    EXPECT_TRUE(result) << "ngram_size=5 should be accepted";
    if (result) {
      EXPECT_EQ(result->tables[0].ngram_size, 5);
    }
    std::remove("ngram_valid.yaml");
  }
}

/**
 * @brief Test batch_size range validation (must be positive)
 */
TEST(ConfigTest, BatchSizeRangeValidation) {
  // batch_size = 0 should be rejected
  {
    std::ofstream f("batch_zero.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "build:\n";
    f << "  batch_size: 0\n";
    f.close();

    auto result = LoadConfig("batch_zero.yaml");
    EXPECT_FALSE(result) << "batch_size=0 should be rejected";
    std::remove("batch_zero.yaml");
  }

  // batch_size = -1 should be rejected
  {
    std::ofstream f("batch_negative.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "build:\n";
    f << "  batch_size: -1\n";
    f.close();

    auto result = LoadConfig("batch_negative.yaml");
    EXPECT_FALSE(result) << "batch_size=-1 should be rejected";
    std::remove("batch_negative.yaml");
  }
}

/**
 * @brief Test queue_size range validation (must be positive)
 */
TEST(ConfigTest, QueueSizeRangeValidation) {
  // queue_size = 0 should be rejected
  {
    std::ofstream f("queue_zero.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "replication:\n";
    f << "  enable: true\n";
    f << "  server_id: 100\n";
    f << "  start_from: snapshot\n";
    f << "  queue_size: 0\n";
    f.close();

    auto result = LoadConfig("queue_zero.yaml");
    EXPECT_FALSE(result) << "queue_size=0 should be rejected";
    std::remove("queue_zero.yaml");
  }

  // queue_size = -5 should be rejected
  {
    std::ofstream f("queue_negative.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "replication:\n";
    f << "  enable: true\n";
    f << "  server_id: 100\n";
    f << "  start_from: snapshot\n";
    f << "  queue_size: -5\n";
    f.close();

    auto result = LoadConfig("queue_negative.yaml");
    EXPECT_FALSE(result) << "queue_size=-5 should be rejected";
    std::remove("queue_negative.yaml");
  }
}

TEST(ConfigTest, ShippedExamplesAreSecureWhenCopiedVerbatim) {
  // The examples are meant to be copied and edited, so an active value that
  // contradicts the security instruction printed beside it is what an operator
  // ends up deploying.
  for (const auto* example : {"examples/config.yaml", "examples/config.json", "examples/config-minimal.yaml",
                              "examples/config-minimal.json"}) {
    auto config = LoadConfigForValidation(SourcePath(example));
    ASSERT_TRUE(config) << example << ": " << config.error().message();

    for (const auto& cidr : config->network.allow_cidrs) {
      const auto parsed = mygram::utils::CIDR::Parse(cidr);
      ASSERT_TRUE(parsed.has_value()) << example << " has an unparsable CIDR: " << cidr;
      EXPECT_NE(parsed->prefix_length, 0) << example << " ships '" << cidr << "' as an active allow list entry";
    }

    EXPECT_TRUE(BindsLoopbackOnly(config->api.tcp.bind)) << example << " binds TCP to " << config->api.tcp.bind;
    if (config->api.http.enable) {
      EXPECT_TRUE(BindsLoopbackOnly(config->api.http.bind)) << example << " binds HTTP to " << config->api.http.bind;
    }
  }
}

TEST(ConfigTest, CompleteExampleCoversTheKeysThatCanRefuseStartup) {
  // api.admin_token is the one key whose absence makes the server refuse to
  // start, so the exhaustive template has to carry a line for it even though a
  // loopback-only copy leaves it unset.
  std::ifstream complete(SourcePath("examples/config.yaml"));
  ASSERT_TRUE(complete) << "cannot read examples/config.yaml";
  const std::string text((std::istreambuf_iterator<char>(complete)), std::istreambuf_iterator<char>());

  EXPECT_NE(text.find("admin_token"), std::string::npos)
      << "the complete template omits api.admin_token, which a non-loopback bind requires";
  EXPECT_NE(text.find("openssl rand -hex 32"), std::string::npos)
      << "the complete template names api.admin_token without saying how to generate one";
}

TEST(ConfigTest, CompleteYamlAndJsonExamplesHaveIdenticalCanonicalProjection) {
  auto yaml_config = LoadConfigForValidation(SourcePath("examples/config.yaml"));
  ASSERT_TRUE(yaml_config) << yaml_config.error().message();
  auto json_config = LoadConfigForValidation(SourcePath("examples/config.json"));
  ASSERT_TRUE(json_config) << json_config.error().message();

  const auto yaml_variables = ConfigToVariableMap(*yaml_config);
  const auto json_variables = ConfigToVariableMap(*json_config);
  for (const auto& [name, yaml_value] : yaml_variables) {
    const auto json_iter = json_variables.find(name);
    ASSERT_NE(json_iter, json_variables.end()) << "JSON example omits canonical variable " << name;
    EXPECT_EQ(yaml_value, json_iter->second) << "Example value differs for " << name;
  }
  EXPECT_EQ(json_variables.size(), yaml_variables.size())
      << "The JSON example contains a canonical variable absent from the YAML example";
}
