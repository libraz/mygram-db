/**
 * @file runtime_variable_manager_test.cpp
 * @brief Unit tests for RuntimeVariableManager
 */

#include "config/runtime_variable_manager.h"

#include <gtest/gtest.h>
#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "config/config.h"
#include "config/config_help.h"
#include "query/query_normalizer.h"
#include "query/query_parser.h"
#include "support/cache_insert.h"
#include "support/log_capture.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/log_manager.h"
#include "utils/structured_log.h"

using namespace mygramdb::config;
using namespace mygram::utils;
using mygramdb::testing::InsertCacheEntry;

namespace {

/**
 * @brief Create minimal valid config for testing
 */
Config CreateTestConfig() {
  Config config;

  // MySQL config (minimal required fields)
  config.mysql.host = "127.0.0.1";
  config.mysql.port = 3306;
  config.mysql.user = "test_user";
  config.mysql.password = "test_pass";
  config.mysql.database = "test_db";
  config.mysql.use_gtid = true;
  config.mysql.binlog_format = "ROW";
  config.mysql.binlog_row_image = "FULL";
  config.replication.enable = true;
  config.replication.server_id = 100;

  // API config
  config.api.default_limit = 100;
  config.api.max_query_length = 128;

  // Rate limiting config
  config.api.rate_limiting.enable = true;
  config.api.rate_limiting.capacity = 100;
  config.api.rate_limiting.refill_rate = 10;

  // Cache config
  config.cache.enabled = true;
  config.cache.min_query_cost_ms = 10.0;
  config.cache.ttl_seconds = 3600;

  // Logging config
  config.logging.level = "info";
  config.logging.format = "json";

  return config;
}

mygramdb::query::Query CreateCacheTestQuery() {
  mygramdb::query::Query query;
  query.type = mygramdb::query::QueryType::SEARCH;
  query.table = "docs";
  query.search_text = "sample text";
  query.limit = 10;
  const std::string normalized = mygramdb::cache::QueryNormalizer::Normalize(query);
  const auto key = mygramdb::cache::CacheKeyGenerator::Generate(normalized);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = normalized;
  query.cache_key_is_canonical = true;
  return query;
}

}  // namespace

/**
 * @brief Test RuntimeVariableManager creation
 */
TEST(RuntimeVariableManagerTest, Create) {
  Config config = CreateTestConfig();
  auto manager_result = RuntimeVariableManager::Create(config);
  ASSERT_TRUE(manager_result) << "Failed to create RuntimeVariableManager: " << manager_result.error().to_string();
  auto manager = std::move(*manager_result);
  EXPECT_NE(manager, nullptr);
}

/**
 * @brief Test GetVariable for mutable variables
 */
TEST(RuntimeVariableManagerTest, GetMutableVariables) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Logging variables
  auto level_result = manager->GetVariable("logging.level");
  ASSERT_TRUE(level_result);
  EXPECT_EQ(*level_result, "info");

  auto format_result = manager->GetVariable("logging.format");
  ASSERT_TRUE(format_result);
  EXPECT_EQ(*format_result, "json");

  // MySQL variables are readable but immutable.
  auto host_result = manager->GetVariable("mysql.host");
  ASSERT_TRUE(host_result);
  EXPECT_EQ(*host_result, "127.0.0.1");

  auto port_result = manager->GetVariable("mysql.port");
  ASSERT_TRUE(port_result);
  EXPECT_EQ(*port_result, "3306");

  // API variables
  auto limit_result = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(limit_result);
  EXPECT_EQ(*limit_result, "100");

  auto max_query_result = manager->GetVariable("api.max_query_length");
  ASSERT_TRUE(max_query_result);
  EXPECT_EQ(*max_query_result, "128");

  // Cache variables
  auto cache_enabled_result = manager->GetVariable("cache.enabled");
  ASSERT_TRUE(cache_enabled_result);
  EXPECT_EQ(*cache_enabled_result, "true");

  auto cache_cost_result = manager->GetVariable("cache.min_query_cost_ms");
  ASSERT_TRUE(cache_cost_result);
  EXPECT_DOUBLE_EQ(std::stod(*cache_cost_result), 10.0);

  auto cache_ttl_result = manager->GetVariable("cache.ttl_seconds");
  ASSERT_TRUE(cache_ttl_result);
  EXPECT_EQ(*cache_ttl_result, "3600");
}

/**
 * @brief Test GetVariable for immutable variables
 */
TEST(RuntimeVariableManagerTest, GetImmutableVariables) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // MySQL immutable variables
  auto user_result = manager->GetVariable("mysql.user");
  ASSERT_TRUE(user_result);
  EXPECT_EQ(*user_result, "test_user");

  auto password_result = manager->GetVariable("mysql.password");
  ASSERT_TRUE(password_result);
  EXPECT_EQ(*password_result, "***");

  auto database_result = manager->GetVariable("mysql.database");
  ASSERT_TRUE(database_result);
  EXPECT_EQ(*database_result, "test_db");
}

/**
 * @brief Test GetVariable covers immutable variables exposed by SHOW VARIABLES.
 */
TEST(RuntimeVariableManagerTest, GetVariableCoversRegisteredImmutableConfig) {
  Config config = CreateTestConfig();
  config.logging.file = "/var/log/mygramdb.log";
  config.api.http.enable = true;
  config.api.http.bind = "0.0.0.0";
  config.api.http.port = 18080;
  config.api.http.max_connections = 99;
  config.api.http.trusted_proxies = {"127.0.0.1", "2001:db8::1"};
  config.api.http.enable_cors = true;
  config.api.http.cors_allow_origin = "https://example.test";
  config.api.http.read_timeout_sec = 7;
  config.api.http.write_timeout_sec = 8;
  config.api.http.max_body_bytes = 9 * mygram::constants::kBytesPerMegabyte;
  config.api.unix_socket.path = "/tmp/mygramdb.sock";
  config.cache.max_memory_bytes = 64 * mygram::constants::kBytesPerMegabyte;
  config.cache.invalidation_strategy = "table";
  config.cache.compression_enabled = false;
  config.cache.invalidation.batch_size = 345;
  config.cache.invalidation.max_delay_ms = 67;
  config.cache.invalidation.max_queue_size = 890;
  config.memory.arena_chunk_mb = 128;
  config.memory.roaring_threshold = 0.25;
  config.memory.minute_epoch = false;
  config.memory.normalize.nfkc = false;
  config.memory.normalize.width = "wide";
  config.memory.normalize.lower = true;
  config.replication.enable = false;
  config.replication.auto_initial_snapshot = true;
  config.replication.server_id = 12345;
  config.replication.start_from = "latest";
  config.replication.queue_size = 222;
  config.replication.reconnect_backoff_min_ms = 333;
  config.replication.reconnect_backoff_max_ms = 444;
  config.build.mode = "full_scan";
  config.build.batch_size = 555;
  config.build.parallelism = 6;
  config.build.throttle_ms = 77;
  config.dump.dir = "/tmp/dumps";
  config.dump.default_filename = "snapshot.dmp";
  config.dump.load_on_startup = true;
  config.dump.interval_sec = 888;
  config.dump.retain = 9;
  config.network.allow_cidrs = {"127.0.0.1/32", "10.0.0.0/8"};
  config.bm25.enable = true;
  config.bm25.k1 = 1.5;
  config.bm25.b = 0.6;

  auto manager = std::move(*RuntimeVariableManager::Create(config));

  const std::vector<std::pair<std::string, std::string>> expected = {
      {"logging.file", "/var/log/mygramdb.log"},
      {"api.http.enable", "true"},
      {"api.http.bind", "0.0.0.0"},
      {"api.http.port", "18080"},
      {"api.http.max_connections", "99"},
      {"api.http.trusted_proxies", "127.0.0.1,2001:db8::1"},
      {"api.http.enable_cors", "true"},
      {"api.http.cors_allow_origin", "https://example.test"},
      {"api.http.read_timeout_sec", "7"},
      {"api.http.write_timeout_sec", "8"},
      {"api.http.max_body_bytes", std::to_string(9 * mygram::constants::kBytesPerMegabyte)},
      {"api.unix_socket.path", "/tmp/mygramdb.sock"},
      {"cache.max_memory_mb", "64"},
      {"cache.max_memory_bytes", std::to_string(64 * mygram::constants::kBytesPerMegabyte)},
      {"cache.invalidation_strategy", "table"},
      {"cache.compression_enabled", "false"},
      {"cache.invalidation.batch_size", "345"},
      {"cache.invalidation.max_delay_ms", "67"},
      {"cache.invalidation.max_queue_size", "890"},
      {"memory.arena_chunk_mb", "128"},
      {"memory.minute_epoch", "false"},
      {"memory.normalize.nfkc", "false"},
      {"memory.normalize.width", "wide"},
      {"memory.normalize.lower", "true"},
      {"replication.enable", "false"},
      {"replication.auto_initial_snapshot", "true"},
      {"replication.server_id", "12345"},
      {"replication.start_from", "latest"},
      {"replication.queue_size", "222"},
      {"replication.reconnect_backoff_min_ms", "333"},
      {"replication.reconnect_backoff_max_ms", "444"},
      {"build.mode", "full_scan"},
      {"build.batch_size", "555"},
      {"build.parallelism", "6"},
      {"build.throttle_ms", "77"},
      {"dump.dir", "/tmp/dumps"},
      {"dump.default_filename", "snapshot.dmp"},
      {"dump.load_on_startup", "true"},
      {"dump.interval_sec", "888"},
      {"dump.retain", "9"},
      {"network.allow_cidrs", "127.0.0.1/32,10.0.0.0/8"},
      {"bm25.enable", "true"},
  };

  for (const auto& [name, value] : expected) {
    auto result = manager->GetVariable(name);
    ASSERT_TRUE(result) << name << " should be readable";
    EXPECT_EQ(*result, value) << name;
  }

  auto roaring = manager->GetVariable("memory.roaring_threshold");
  ASSERT_TRUE(roaring);
  EXPECT_DOUBLE_EQ(std::stod(*roaring), 0.25);

  auto bm25_k1 = manager->GetVariable("bm25.k1");
  ASSERT_TRUE(bm25_k1);
  EXPECT_DOUBLE_EQ(std::stod(*bm25_k1), 1.5);

  auto bm25_b = manager->GetVariable("bm25.b");
  ASSERT_TRUE(bm25_b);
  EXPECT_DOUBLE_EQ(std::stod(*bm25_b), 0.6);
}

/**
 * @brief Test GetVariable for unknown variable
 */
TEST(RuntimeVariableManagerTest, GetUnknownVariable) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->GetVariable("unknown.variable");
  EXPECT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kConfigUnknownVariable);

  auto reserved_not_exposed = manager->GetVariable("cache.eviction_batch_size");
  ASSERT_TRUE(reserved_not_exposed);
  EXPECT_EQ(*reserved_not_exposed, "10");
}

TEST(RuntimeVariableManagerTest, ShowVariablesUsesCanonicalConfigProjectionForEveryLeaf) {
  Config config = CreateTestConfig();
  TableConfig table;
  table.name = "articles";
  table.database = "test_db";
  table.text_source.concat = {"title", "body"};
  table.text_source.delimiter = " | ";
  RequiredFilterConfig required;
  required.name = "enabled";
  required.type = "int";
  required.op = "=";
  required.value = "1";
  required.bitmap_index = true;
  table.required_filters.push_back(required);
  FilterConfig filter;
  filter.name = "created_at";
  filter.type = "datetime";
  filter.dict_compress = true;
  filter.bitmap_index = true;
  filter.bucket = "day";
  table.filters.push_back(filter);
  table.synonyms.enable = true;
  table.synonyms.file = "synonyms.tsv";
  config.tables.push_back(table);
  config.network.allow_cidrs = {"127.0.0.1/32", "10.0.0.0/8"};
  config.mysql.ssl_key = "/etc/ssl/private/mysql.key";
  config.api.admin_token = "admin-secret";

  auto manager = std::move(*RuntimeVariableManager::Create(config));
  auto expected = ConfigToVariableMap(config);
  expected["cache.max_memory_bytes"] = std::to_string(config.cache.max_memory_bytes);
  expected.try_emplace("network.allow_cidrs", "");
  const auto variables = manager->GetAllVariables();

  EXPECT_EQ(variables.size(), expected.size());
  for (const auto& [name, value] : expected) {
    const auto found = variables.find(name);
    if (found == variables.end()) {
      ADD_FAILURE() << "SHOW VARIABLES omitted canonical Config leaf " << name;
      continue;
    }
    EXPECT_EQ(found->second.value, value) << name;
    EXPECT_EQ(found->second.mutable_, RuntimeVariableManager::IsMutable(name)) << name;

    auto current = manager->GetVariable(name);
    if (!current) {
      ADD_FAILURE() << "GET omitted SHOW VARIABLES leaf " << name;
      continue;
    }
    EXPECT_EQ(*current, found->second.value) << name;
  }
  ASSERT_NE(variables.find("cache.eviction_batch_size"), variables.end());
  ASSERT_NE(variables.find("tables[0].required_filters[0].value"), variables.end());
  ASSERT_NE(variables.find("tables[0].filters[0].bucket"), variables.end());

  EXPECT_EQ(variables.at("mysql.password").value, "***");
  EXPECT_EQ(variables.at("mysql.ssl_key").value, "***");
  EXPECT_EQ(variables.at("api.admin_token").value, "***");
}

TEST(RuntimeVariableManagerTest, EmptyNetworkAllowCidrsRemainInGetAndShow) {
  Config config = CreateTestConfig();
  config.network.allow_cidrs.clear();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto current = manager->GetVariable("network.allow_cidrs");
  ASSERT_TRUE(current);
  EXPECT_TRUE(current->empty());

  const auto network_variables = manager->GetAllVariables("NETWORK.");
  ASSERT_EQ(network_variables.size(), 1U);
  EXPECT_EQ(network_variables.at("network.allow_cidrs").value, *current);
  EXPECT_FALSE(network_variables.at("network.allow_cidrs").mutable_);
}

TEST(RuntimeVariableManagerTest, MutableUpdatesAreVisibleInGetAllVariables) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));
  const auto previous_spdlog_level = spdlog::get_level();
  const auto previous_log_format = StructuredLog::GetFormat();

  const std::vector<std::pair<std::string, std::string>> updates = {
      {"logging.level", "debug"},
      {"logging.format", "text"},
      {"api.default_limit", "101"},
      {"api.max_query_length", "1234"},
      {"api.rate_limiting.enable", "false"},
      {"api.rate_limiting.capacity", "101"},
      {"api.rate_limiting.refill_rate", "11"},
      {"cache.enabled", "false"},
      {"cache.min_query_cost_ms", "12.5"},
      {"cache.ttl_seconds", "301"},
  };

  for (const auto& [name, value] : updates) {
    auto set_result = manager->SetVariable(name, value);
    if (!set_result) {
      ADD_FAILURE() << name << ": " << set_result.error().to_string();
      continue;
    }

    const auto variables = manager->GetAllVariables();
    const auto found = variables.find(name);
    if (found == variables.end()) {
      ADD_FAILURE() << name << " is missing from SHOW VARIABLES";
      continue;
    }
    EXPECT_EQ(found->second.value, value) << name;
    EXPECT_TRUE(found->second.mutable_) << name;

    auto current = manager->GetVariable(name);
    if (!current) {
      ADD_FAILURE() << name << " is missing from GET: " << current.error().to_string();
      continue;
    }
    EXPECT_EQ(*current, found->second.value) << name;
  }

  // Restore process-wide logging settings even if an expectation above fails.
  spdlog::set_level(previous_spdlog_level);
  StructuredLog::SetFormat(previous_log_format);
}

/**
 * @brief Test IsMutable
 */
TEST(RuntimeVariableManagerTest, IsMutable) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Mutable variables
  EXPECT_TRUE(manager->IsMutable("logging.level"));
  EXPECT_TRUE(manager->IsMutable("logging.format"));
  EXPECT_FALSE(manager->IsMutable("mysql.host"));
  EXPECT_FALSE(manager->IsMutable("mysql.port"));
  EXPECT_TRUE(manager->IsMutable("api.default_limit"));
  EXPECT_TRUE(manager->IsMutable("api.max_query_length"));
  EXPECT_TRUE(manager->IsMutable("cache.enabled"));
  EXPECT_TRUE(manager->IsMutable("cache.min_query_cost_ms"));
  EXPECT_TRUE(manager->IsMutable("cache.ttl_seconds"));
  EXPECT_TRUE(manager->IsMutable("api.rate_limiting.capacity"));
  EXPECT_TRUE(manager->IsMutable("api.rate_limiting.refill_rate"));

  // Immutable variables
  EXPECT_FALSE(manager->IsMutable("mysql.user"));
  EXPECT_FALSE(manager->IsMutable("mysql.password"));
  EXPECT_FALSE(manager->IsMutable("mysql.database"));
  EXPECT_FALSE(manager->IsMutable("mysql.use_gtid"));

  // Unknown variables
  EXPECT_FALSE(manager->IsMutable("unknown.variable"));
}

/**
 * @brief Test GetAllVariables without prefix
 */
TEST(RuntimeVariableManagerTest, GetAllVariablesNoPrefix) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto all_vars = manager->GetAllVariables();

  // Should contain at least the known variables
  EXPECT_GT(all_vars.size(), 10);

  // Check some known variables
  ASSERT_NE(all_vars.find("logging.level"), all_vars.end());
  EXPECT_EQ(all_vars["logging.level"].value, "info");
  EXPECT_TRUE(all_vars["logging.level"].mutable_);

  ASSERT_NE(all_vars.find("mysql.host"), all_vars.end());
  EXPECT_EQ(all_vars["mysql.host"].value, "127.0.0.1");
  EXPECT_FALSE(all_vars["mysql.host"].mutable_);

  ASSERT_NE(all_vars.find("mysql.user"), all_vars.end());
  EXPECT_EQ(all_vars["mysql.user"].value, "test_user");
  EXPECT_FALSE(all_vars["mysql.user"].mutable_);
}

/**
 * @brief Test GetAllVariables with prefix filter
 */
TEST(RuntimeVariableManagerTest, GetAllVariablesWithPrefix) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Filter by "logging"
  auto logging_vars = manager->GetAllVariables("logging");
  EXPECT_GE(logging_vars.size(), 2);
  for (const auto& [name, info] : logging_vars) {
    EXPECT_TRUE(name.find("logging") == 0) << "Variable " << name << " does not start with 'logging'";
  }

  // Filter by "mysql"
  auto mysql_vars = manager->GetAllVariables("mysql");
  EXPECT_GT(mysql_vars.size(), 0);
  for (const auto& [name, info] : mysql_vars) {
    EXPECT_TRUE(name.find("mysql") == 0) << "Variable " << name << " does not start with 'mysql'";
  }

  // Filter by "cache"
  auto cache_vars = manager->GetAllVariables("cache");
  EXPECT_GE(cache_vars.size(), 3);
  for (const auto& [name, info] : cache_vars) {
    EXPECT_TRUE(name.find("cache") == 0) << "Variable " << name << " does not start with 'cache'";
  }
}

/**
 * @brief Test SetVariable for logging.level (valid values)
 */
TEST(RuntimeVariableManagerTest, SetLoggingLevelValid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::vector<std::string> valid_levels = {"debug", "info", "warn", "error"};
  for (const auto& level : valid_levels) {
    auto result = manager->SetVariable("logging.level", level);
    EXPECT_TRUE(result) << "Failed to set logging.level to " << level << ": " << result.error().to_string();

    auto get_result = manager->GetVariable("logging.level");
    ASSERT_TRUE(get_result);
    EXPECT_EQ(*get_result, level);
  }
}

/**
 * @brief Test SetVariable for logging.level (invalid value)
 */
TEST(RuntimeVariableManagerTest, SetLoggingLevelInvalid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("logging.level", "invalid_level");
  EXPECT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kConfigInvalidValue);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("logging.level");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "info");
}

/**
 * @brief SET logging.level and logging.format change the effective logger state
 */
TEST(RuntimeVariableManagerTest, SetLoggingLevelAndFormatTakeEffect) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));
  const auto previous_spdlog_level = spdlog::get_level();
  const auto previous_log_format = StructuredLog::GetFormat();

  const std::vector<std::pair<std::string, spdlog::level::level_enum>> levels = {
      {"debug", spdlog::level::debug},
      {"info", spdlog::level::info},
      {"warn", spdlog::level::warn},
      {"error", spdlog::level::err},
  };
  for (const auto& [name, level] : levels) {
    ASSERT_TRUE(manager->SetVariable("logging.level", name)) << name;
    EXPECT_EQ(spdlog::get_level(), level) << name;
  }

  ASSERT_TRUE(manager->SetVariable("logging.format", "text"));
  EXPECT_EQ(StructuredLog::GetFormat(), LogFormat::TEXT);
  ASSERT_TRUE(manager->SetVariable("logging.format", "json"));
  EXPECT_EQ(StructuredLog::GetFormat(), LogFormat::JSON);

  // A batch that fails validation leaves both effects untouched.
  auto failed =
      manager->SetVariables({{"logging.level", "debug"}, {"logging.format", "text"}, {"api.default_limit", "0"}});
  EXPECT_FALSE(failed);
  EXPECT_EQ(spdlog::get_level(), spdlog::level::err);
  EXPECT_EQ(StructuredLog::GetFormat(), LogFormat::JSON);

  spdlog::set_level(previous_spdlog_level);
  StructuredLog::SetFormat(previous_log_format);
}

TEST(RuntimeVariableManagerTest, SetLoggingFormatJsonlChangesTheNextLine) {
  std::ostringstream output;
  mygramdb::testing::ScopedDefaultLogger scope(
      std::make_shared<spdlog::logger>("jsonl_switch", std::make_shared<spdlog::sinks::ostream_sink_mt>(output)));
  LogManager::Instance().SetFormat(LogFormat::JSON);
  auto manager = std::move(*RuntimeVariableManager::Create(CreateTestConfig()));

  StructuredLog().Event("before").Info();
  EXPECT_FALSE(nlohmann::json::accept(output.str())) << output.str();
  output.str("");

  ASSERT_TRUE(manager->SetVariable("logging.format", "jsonl"));
  output.str("");
  StructuredLog().Event("after").Info();
  LogManager::Instance().SetFormat(LogFormat::JSON);

  const auto line = nlohmann::json::parse(output.str(), nullptr, /*allow_exceptions=*/false);
  ASSERT_TRUE(line.is_object()) << output.str();
  EXPECT_EQ(line.value("event", ""), "after");
  EXPECT_EQ(line.value("level", ""), "info");
  EXPECT_TRUE(line.contains("time"));
  EXPECT_EQ(manager->GetAllVariables("logging.format")["logging.format"].value, "jsonl");
}

TEST(RuntimeVariableManagerTest, SetLoggingFormatTextAlsoReachesALineAlreadyBuilt) {
  std::ostringstream output;
  mygramdb::testing::ScopedDefaultLogger scope(
      std::make_shared<spdlog::logger>("text_switch", std::make_shared<spdlog::sinks::ostream_sink_mt>(output)));
  LogManager::Instance().SetFormat(LogFormat::JSON);
  auto manager = std::move(*RuntimeVariableManager::Create(CreateTestConfig()));
  const StructuredLog built_before = StructuredLog().Event("before").Field("path", "a b");

  ASSERT_TRUE(manager->SetVariable("logging.format", "text"));
  output.str("");
  StructuredLog().Event("after").Field("path", "a b").Info();
  StructuredLog(built_before).Info();
  LogManager::Instance().SetFormat(LogFormat::JSON);

  EXPECT_NE(output.str().find("[info] event=after path=\"a b\""), std::string::npos) << output.str();
  EXPECT_NE(output.str().find("[info] event=before path=\"a b\""), std::string::npos) << output.str();
}

/**
 * @brief SET refuses a value the operator --schema forbids, as the loader would
 */
TEST(RuntimeVariableManagerTest, SetHonorsCustomSchemaConstraints) {
  Config config = CreateTestConfig();
  config.custom_schema = R"({"properties":{"api":{"properties":{"max_query_length":{"maximum":256}}}}})";
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto refused = manager->SetVariable("api.max_query_length", "4096");
  ASSERT_FALSE(refused);
  EXPECT_EQ(refused.error().code(), ErrorCode::kConfigInvalidValue);
  auto unchanged = manager->GetVariable("api.max_query_length");
  ASSERT_TRUE(unchanged);
  EXPECT_EQ(*unchanged, "128");

  EXPECT_TRUE(manager->SetVariable("api.max_query_length", "200"));
  auto accepted = manager->GetVariable("api.max_query_length");
  ASSERT_TRUE(accepted);
  EXPECT_EQ(*accepted, "200");
}

/**
 * @brief The schema the loader was started with reaches runtime SET
 */
TEST(RuntimeVariableManagerTest, LoadedCustomSchemaConstrainsSet) {
  const auto dir = std::filesystem::temp_directory_path() / ("rvm_custom_schema_" + std::to_string(::getpid()));
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  const auto config_path = dir / "config.yaml";
  const auto schema_path = dir / "schema.json";
  {
    std::ofstream config_file(config_path);
    config_file << "mysql:\n"
                << "  user: \"test_user\"\n"
                << "  database: \"test_db\"\n"
                << "tables:\n"
                << "  - name: \"docs\"\n"
                << "    text_source:\n"
                << "      column: \"body\"\n"
                << "replication:\n"
                << "  enable: false\n"
                << "api:\n"
                << "  max_query_length: 128\n";
    std::ofstream schema_file(schema_path);
    schema_file << R"({"properties":{"api":{"properties":{"max_query_length":{"maximum":256}}}}})";
  }

  auto loaded = LoadConfig(config_path.string(), schema_path.string());
  ASSERT_TRUE(loaded) << loaded.error().to_string();
  auto manager = std::move(*RuntimeVariableManager::Create(*loaded));

  auto refused = manager->SetVariable("api.max_query_length", "4096");
  ASSERT_FALSE(refused);
  EXPECT_EQ(refused.error().code(), ErrorCode::kConfigInvalidValue);
  EXPECT_TRUE(manager->SetVariable("api.max_query_length", "256"));

  std::filesystem::remove_all(dir);
}

/**
 * @brief Test SetVariable for logging.format (valid values)
 */
TEST(RuntimeVariableManagerTest, SetLoggingFormatValid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::vector<std::string> valid_formats = {"text", "jsonl", "json"};
  for (const auto& format : valid_formats) {
    auto result = manager->SetVariable("logging.format", format);
    EXPECT_TRUE(result) << "Failed to set logging.format to " << format << ": " << result.error().to_string();

    auto get_result = manager->GetVariable("logging.format");
    ASSERT_TRUE(get_result);
    EXPECT_EQ(*get_result, format);
  }
}

/**
 * @brief Test SetVariable for logging.format (invalid value)
 */
TEST(RuntimeVariableManagerTest, SetLoggingFormatInvalid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("logging.format", "xml");
  EXPECT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kConfigInvalidValue);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("logging.format");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "json");
}

/**
 * @brief Test SetVariable for api.default_limit (valid values)
 */
TEST(RuntimeVariableManagerTest, SetApiDefaultLimitValid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::vector<int> valid_limits = {5, 50, 500, 1000};
  for (int limit : valid_limits) {
    auto result = manager->SetVariable("api.default_limit", std::to_string(limit));
    EXPECT_TRUE(result) << "Failed to set api.default_limit to " << limit << ": " << result.error().to_string();

    auto get_result = manager->GetVariable("api.default_limit");
    ASSERT_TRUE(get_result);
    EXPECT_EQ(*get_result, std::to_string(limit));
  }
}

/**
 * @brief Test SetVariable for api.default_limit (invalid values - out of range)
 */
TEST(RuntimeVariableManagerTest, SetApiDefaultLimitOutOfRange) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Below minimum
  auto result1 = manager->SetVariable("api.default_limit", "4");
  EXPECT_FALSE(result1);

  // Above maximum
  auto result2 = manager->SetVariable("api.default_limit", "1001");
  EXPECT_FALSE(result2);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "100");
}

/**
 * @brief Test SetVariable for api.default_limit (invalid value - not a number)
 */
TEST(RuntimeVariableManagerTest, SetApiDefaultLimitNotNumber) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("api.default_limit", "not_a_number");
  EXPECT_FALSE(result);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "100");
}

/**
 * @brief Test SetVariable for cache.enabled (toggle)
 */
TEST(RuntimeVariableManagerTest, SetCacheEnabled) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  bool callback_called = false;
  bool callback_value = false;

  // Set toggle callback
  manager->SetCacheToggleCallback([&](bool enabled) -> Expected<void, Error> {
    callback_called = true;
    callback_value = enabled;
    return {};
  });

  // Disable cache
  callback_called = false;
  auto result1 = manager->SetVariable("cache.enabled", "false");
  EXPECT_TRUE(result1);
  EXPECT_TRUE(callback_called);
  EXPECT_FALSE(callback_value);

  auto get_result1 = manager->GetVariable("cache.enabled");
  ASSERT_TRUE(get_result1);
  EXPECT_EQ(*get_result1, "false");

  // Enable cache
  callback_called = false;
  auto result2 = manager->SetVariable("cache.enabled", "true");
  EXPECT_TRUE(result2);
  EXPECT_TRUE(callback_called);
  EXPECT_TRUE(callback_value);

  auto get_result2 = manager->GetVariable("cache.enabled");
  ASSERT_TRUE(get_result2);
  EXPECT_EQ(*get_result2, "true");
}

/**
 * @brief Test SetVariable for cache.min_query_cost_ms (valid values)
 */
TEST(RuntimeVariableManagerTest, SetCacheMinQueryCostValid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::vector<double> valid_costs = {0.0, 5.5, 10.0, 50.5, 100.0};
  for (double cost : valid_costs) {
    auto result = manager->SetVariable("cache.min_query_cost_ms", std::to_string(cost));
    EXPECT_TRUE(result) << "Failed to set cache.min_query_cost_ms to " << cost << ": " << result.error().to_string();

    auto get_result = manager->GetVariable("cache.min_query_cost_ms");
    ASSERT_TRUE(get_result);
    EXPECT_EQ(std::stod(*get_result), cost);
  }
}

/**
 * @brief Test SetVariable for cache.min_query_cost_ms (invalid - negative)
 */
TEST(RuntimeVariableManagerTest, SetCacheMinQueryCostNegative) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("cache.min_query_cost_ms", "-1.0");
  EXPECT_FALSE(result);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("cache.min_query_cost_ms");
  ASSERT_TRUE(get_result);
  EXPECT_DOUBLE_EQ(std::stod(*get_result), 10.0);
}

/**
 * @brief SET cache.min_query_cost_ms must reject non-finite doubles.
 *
 * std::from_chars' floating-point grammar accepts "nan"/"inf"/"infinity", and
 * a plain `value < 0` range check never trips for NaN, and a NaN threshold would make every
 * cost-vs-threshold comparison downstream false, silently caching everything.
 */
TEST(RuntimeVariableManagerTest, SetCacheMinQueryCostRejectsNonFiniteValues) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  for (const std::string value : {"nan", "-nan", "inf", "-inf", "infinity"}) {
    auto result = manager->SetVariable("cache.min_query_cost_ms", value);
    EXPECT_FALSE(result) << value;
    EXPECT_EQ(result.error().code(), ErrorCode::kConfigInvalidValue) << value;
  }

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("cache.min_query_cost_ms");
  ASSERT_TRUE(get_result);
  EXPECT_DOUBLE_EQ(std::stod(*get_result), 10.0);
}

TEST(RuntimeVariableManagerTest, RuntimeSetEnforcesSchemaUpperBoundsAndConfigErrorCode) {
  auto manager = std::move(*RuntimeVariableManager::Create(CreateTestConfig()));

  const std::vector<std::pair<std::string, std::string>> invalid = {
      {"api.rate_limiting.capacity", "10001"}, {"api.rate_limiting.refill_rate", "1001"},
      {"cache.min_query_cost_ms", "-0.1"},     {"cache.ttl_seconds", "-1"},
      {"api.default_limit", "1001"},
  };
  for (const auto& [name, value] : invalid) {
    auto result = manager->SetVariable(name, value);
    ASSERT_FALSE(result) << name;
    EXPECT_EQ(result.error().code(), ErrorCode::kConfigInvalidValue) << name;
  }
}

/**
 * @brief Test SetVariable for immutable variable (should fail)
 */
TEST(RuntimeVariableManagerTest, SetImmutableVariable) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Try to set mysql.user (immutable)
  auto result1 = manager->SetVariable("mysql.user", "new_user");
  EXPECT_FALSE(result1);
  EXPECT_EQ(static_cast<int>(result1.error().code()), static_cast<int>(ErrorCode::kConfigVariableNotMutable));

  // Try to set mysql.password (immutable)
  auto result2 = manager->SetVariable("mysql.password", "new_pass");
  EXPECT_FALSE(result2);

  // Try to set mysql.database (immutable)
  auto result3 = manager->SetVariable("mysql.database", "new_db");
  EXPECT_FALSE(result3);

  // Try to set logging.file (immutable)
  auto result4 = manager->SetVariable("logging.file", "/var/log/mygramdb/mygramdb.log");
  EXPECT_FALSE(result4);
  EXPECT_EQ(static_cast<int>(result4.error().code()), static_cast<int>(ErrorCode::kConfigVariableNotMutable));

  // MySQL endpoints are startup-only: accepting either would let a remote
  // client redirect stored credentials to an attacker-controlled server.
  for (const auto& [name, value] :
       std::vector<std::pair<std::string, std::string>>{{"mysql.host", "192.0.2.10"}, {"mysql.port", "3307"}}) {
    auto result = manager->SetVariable(name, value);
    ASSERT_FALSE(result) << name;
    EXPECT_EQ(result.error().code(), ErrorCode::kConfigVariableNotMutable) << name;
    EXPECT_NE(result.error().message().find("immutable"), std::string::npos) << name;
  }
  // Original values should remain unchanged
  auto user_result = manager->GetVariable("mysql.user");
  ASSERT_TRUE(user_result);
  EXPECT_EQ(*user_result, "test_user");
}

/**
 * @brief Test SetVariable for unknown variable
 */
TEST(RuntimeVariableManagerTest, SetUnknownVariable) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("unknown.variable", "value");
  EXPECT_FALSE(result);
  EXPECT_EQ(static_cast<int>(result.error().code()), static_cast<int>(ErrorCode::kConfigUnknownVariable));
}

/**
 * @brief Test SetVariable for rate_limiting.capacity
 */
TEST(RuntimeVariableManagerTest, SetRateLimitingCapacity) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  bool callback_called = false;
  bool callback_enabled = false;
  size_t callback_capacity = 0;
  size_t callback_refill_rate = 0;

  // Set rate limiter callback
  manager->SetRateLimiterCallback([&](bool enabled, size_t capacity, size_t refill_rate) {
    callback_called = true;
    callback_enabled = enabled;
    callback_capacity = capacity;
    callback_refill_rate = refill_rate;
  });

  // Change capacity
  callback_called = false;
  auto result = manager->SetVariable("api.rate_limiting.capacity", "200");
  EXPECT_TRUE(result);
  EXPECT_TRUE(callback_called);
  EXPECT_EQ(callback_capacity, 200);
  EXPECT_EQ(callback_refill_rate, 10);  // Refill rate should remain unchanged

  auto get_result = manager->GetVariable("api.rate_limiting.capacity");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "200");
}

/**
 * @brief Test SetVariable for rate_limiting.refill_rate
 */
TEST(RuntimeVariableManagerTest, SetRateLimitingRefillRate) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  bool callback_called = false;
  bool callback_enabled = false;
  size_t callback_capacity = 0;
  size_t callback_refill_rate = 0;

  // Set rate limiter callback
  manager->SetRateLimiterCallback([&](bool enabled, size_t capacity, size_t refill_rate) {
    callback_called = true;
    callback_enabled = enabled;
    callback_capacity = capacity;
    callback_refill_rate = refill_rate;
  });

  // Change refill rate
  callback_called = false;
  auto result = manager->SetVariable("api.rate_limiting.refill_rate", "20");
  EXPECT_TRUE(result);
  EXPECT_TRUE(callback_called);
  EXPECT_EQ(callback_capacity, 100);  // Capacity should remain unchanged
  EXPECT_EQ(callback_refill_rate, 20);

  auto get_result = manager->GetVariable("api.rate_limiting.refill_rate");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "20");
}

/**
 * @brief Test concurrent read access (thread safety)
 */
TEST(RuntimeVariableManagerTest, ConcurrentReadAccess) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  const int num_threads = 10;
  const int num_iterations = 100;
  std::vector<std::thread> threads;
  std::atomic<int> errors{0};

  // Spawn multiple reader threads
  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([&]() {
      for (int j = 0; j < num_iterations; ++j) {
        auto result = manager->GetVariable("logging.level");
        if (!result) {
          errors++;
        }

        auto all_vars = manager->GetAllVariables();
        if (all_vars.empty()) {
          errors++;
        }
      }
    });
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  // No errors should occur
  EXPECT_EQ(errors, 0);
}

/**
 * @brief Test concurrent read/write access (thread safety)
 */
TEST(RuntimeVariableManagerTest, ConcurrentReadWriteAccess) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  const int num_reader_threads = 5;
  const int num_writer_threads = 5;
  const int num_iterations = 50;
  std::vector<std::thread> threads;
  std::atomic<int> errors{0};

  // Spawn reader threads
  for (int i = 0; i < num_reader_threads; ++i) {
    threads.emplace_back([&]() {
      for (int j = 0; j < num_iterations; ++j) {
        auto result = manager->GetVariable("api.default_limit");
        if (!result) {
          errors++;
        }
      }
    });
  }

  // Spawn writer threads
  for (int i = 0; i < num_writer_threads; ++i) {
    threads.emplace_back([&]() {
      for (int j = 0; j < num_iterations; ++j) {
        int value = 50 + (j % 50);  // Values between 50 and 100
        auto result = manager->SetVariable("api.default_limit", std::to_string(value));
        if (!result) {
          errors++;
        }
      }
    });
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  // No errors should occur
  EXPECT_EQ(errors, 0);

  // Final value should be valid
  auto final_result = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(final_result);
  int final_value = std::stoi(*final_result);
  EXPECT_GE(final_value, 50);
  EXPECT_LE(final_value, 100);
}

/**
 * @brief A rate-limiter SET must hold the lock through its callback.
 *
 * ApplyRateLimitingCapacity reads refill_rate (and vice versa) to pass the
 * rate limiter's full parameter set on every call. If the lock were released
 * before invoking the callback, a concurrent SET on the paired field could
 * update state and invoke its own callback in between this call's read and
 * its callback, so whichever callback happens to run last would win instead
 * of whichever SET holds the lock last -- desyncing the rate limiter from
 * what SHOW VARIABLES reports. This blocks one SET inside its callback and
 * asserts a concurrent SET on the paired field cannot even acquire the lock
 * until the first one releases it.
 */
TEST(RuntimeVariableManagerTest, RateLimiterCallbackHoldsTheLockAcrossAConcurrentSet) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::mutex callback_mutex;
  std::condition_variable callback_cv;
  bool callback_entered = false;
  bool release_callback = false;
  // Only the first callback invocation blocks; a second call (e.g. from
  // refill_thread eventually running to completion) must not deadlock
  // against a gate meant for capacity_thread alone.
  std::atomic<bool> first_call_claimed{false};

  manager->SetRateLimiterCallback([&](bool /*enabled*/, size_t /*capacity*/, size_t /*refill_rate*/) {
    if (first_call_claimed.exchange(true)) {
      return;
    }
    std::unique_lock<std::mutex> lock(callback_mutex);
    callback_entered = true;
    callback_cv.notify_all();
    callback_cv.wait(lock, [&] { return release_callback; });
  });

  std::thread capacity_thread([&]() {
    auto result = manager->SetVariable("api.rate_limiting.capacity", "200");
    EXPECT_TRUE(result) << result.error().to_string();
  });

  // Wait until capacity_thread is blocked inside the callback, holding mutex_.
  {
    std::unique_lock<std::mutex> lock(callback_mutex);
    callback_cv.wait(lock, [&] { return callback_entered; });
  }

  std::atomic<bool> refill_set_completed{false};
  std::thread refill_thread([&]() {
    auto result = manager->SetVariable("api.rate_limiting.refill_rate", "50");
    refill_set_completed = true;
    EXPECT_TRUE(result) << result.error().to_string();
  });

  // Give refill_thread every chance to run. It must still be blocked trying
  // to acquire mutex_ itself (not just stuck behind the callback gate, which
  // only claims its *first* caller): capacity_thread's callback invocation
  // is that first caller and is still parked holding mutex_, so refill_thread
  // cannot even reach its own map write yet. GetVariable() is not called
  // here -- it would need the same shared_mutex and block right alongside it.
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_FALSE(refill_set_completed.load());

  // Release the first callback; both SETs can now finish.
  {
    std::lock_guard<std::mutex> lock(callback_mutex);
    release_callback = true;
  }
  callback_cv.notify_all();

  capacity_thread.join();
  refill_thread.join();

  auto final_refill = manager->GetVariable("api.rate_limiting.refill_rate");
  ASSERT_TRUE(final_refill);
  EXPECT_EQ(*final_refill, "50");
}

/**
 * @brief Test cache toggle callback failure
 */
TEST(RuntimeVariableManagerTest, CacheToggleCallbackFailure) {
  struct Scenario {
    bool previous_enabled;
    bool requested_enabled;
  };
  const std::vector<Scenario> scenarios = {
      {false, false},  // Repeating the current value must preserve false.
      {true, true},    // Repeating the current value must preserve true.
      {false, true},   // A failed state change must preserve false.
      {true, false},   // A failed state change must preserve true.
  };

  for (const auto& scenario : scenarios) {
    SCOPED_TRACE("previous=" + std::string(scenario.previous_enabled ? "true" : "false") +
                 ", requested=" + (scenario.requested_enabled ? "true" : "false"));
    Config config = CreateTestConfig();
    config.cache.enabled = scenario.previous_enabled;
    auto manager_result = RuntimeVariableManager::Create(config);
    ASSERT_TRUE(manager_result);
    auto manager = std::move(*manager_result);

    bool callback_called = false;
    manager->SetCacheToggleCallback([&callback_called](bool /*enabled*/) -> Expected<void, Error> {
      callback_called = true;
      return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Simulated cache toggle failure"));
    });

    auto result = manager->SetVariable("cache.enabled", scenario.requested_enabled ? "true" : "false");
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), ErrorCode::kInternalError);
    EXPECT_TRUE(callback_called);

    EXPECT_EQ(manager->GetCurrentConfig().cache.enabled, scenario.previous_enabled);
    auto current = manager->GetVariable("cache.enabled");
    ASSERT_TRUE(current);
    EXPECT_EQ(*current, scenario.previous_enabled ? "true" : "false");
  }
}

/**
 * @brief Test SetVariable for api.max_query_length (valid values)
 */
TEST(RuntimeVariableManagerTest, SetApiMaxQueryLengthValid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::vector<int> valid_lengths = {0, 1, 64, 256, 512, 1024};
  for (int length : valid_lengths) {
    auto result = manager->SetVariable("api.max_query_length", std::to_string(length));
    EXPECT_TRUE(result) << "Failed to set api.max_query_length to " << length << ": " << result.error().to_string();

    auto get_result = manager->GetVariable("api.max_query_length");
    ASSERT_TRUE(get_result);
    EXPECT_EQ(*get_result, std::to_string(length));
  }
}

TEST(RuntimeVariableManagerTest, ApiConfigCallbackReceivesRuntimeValues) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  int callback_default_limit = 0;
  int callback_max_query_length = 0;
  int callback_count = 0;
  manager->SetApiConfigCallback([&](int default_limit, int max_query_length) {
    callback_default_limit = default_limit;
    callback_max_query_length = max_query_length;
    ++callback_count;
  });

  auto limit_result = manager->SetVariable("api.default_limit", "50");
  ASSERT_TRUE(limit_result) << limit_result.error().to_string();
  EXPECT_EQ(callback_count, 1);
  EXPECT_EQ(callback_default_limit, 50);
  EXPECT_EQ(callback_max_query_length, config.api.max_query_length);

  auto length_result = manager->SetVariable("api.max_query_length", "512");
  ASSERT_TRUE(length_result) << length_result.error().to_string();
  EXPECT_EQ(callback_count, 2);
  EXPECT_EQ(callback_default_limit, 50);
  EXPECT_EQ(callback_max_query_length, 512);
}

TEST(RuntimeVariableManagerTest, ApiConfigAddCallbackDoesNotReplaceExistingListeners) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  int dispatcher_count = 0;
  int http_count = 0;
  int dispatcher_default_limit = 0;
  int http_default_limit = 0;

  manager->AddApiConfigCallback([&](int default_limit, int) {
    dispatcher_default_limit = default_limit;
    ++dispatcher_count;
  });
  manager->AddApiConfigCallback([&](int default_limit, int) {
    http_default_limit = default_limit;
    ++http_count;
  });

  auto result = manager->SetVariable("api.default_limit", "75");
  ASSERT_TRUE(result) << result.error().to_string();

  EXPECT_EQ(dispatcher_count, 1);
  EXPECT_EQ(http_count, 1);
  EXPECT_EQ(dispatcher_default_limit, 75);
  EXPECT_EQ(http_default_limit, 75);
}

/**
 * @brief Test SetVariable for api.max_query_length (invalid - negative)
 */
TEST(RuntimeVariableManagerTest, SetApiMaxQueryLengthInvalid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Negative
  auto result = manager->SetVariable("api.max_query_length", "-1");
  EXPECT_FALSE(result);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("api.max_query_length");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "128");
}

/**
 * @brief Test SetVariable for cache.ttl_seconds (valid values)
 */
TEST(RuntimeVariableManagerTest, SetCacheTtlSecondsValid) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::vector<int> valid_ttls = {0, 60, 3600, 7200, 86400};  // 0 = no expiration
  for (int ttl : valid_ttls) {
    auto result = manager->SetVariable("cache.ttl_seconds", std::to_string(ttl));
    EXPECT_TRUE(result) << "Failed to set cache.ttl_seconds to " << ttl << ": " << result.error().to_string();

    auto get_result = manager->GetVariable("cache.ttl_seconds");
    ASSERT_TRUE(get_result);
    EXPECT_EQ(*get_result, std::to_string(ttl));
  }
}

/**
 * @brief Test SetVariable for cache.ttl_seconds (invalid - negative)
 */
TEST(RuntimeVariableManagerTest, SetCacheTtlSecondsNegative) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("cache.ttl_seconds", "-1");
  EXPECT_FALSE(result);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("cache.ttl_seconds");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "3600");
}

/**
 * @brief SET must reject an int-backed value above INT32_MAX, not wrap it.
 *
 * ParseInt's target is a 32-bit int, and std::from_chars reports
 * result_out_of_range rather than truncating, so this is already safe; this
 * documents that guarantee so it is not lost to a future refactor that
 * swaps ParseInt for something that narrows silently.
 */
TEST(RuntimeVariableManagerTest, SetCacheTtlSecondsAboveInt32RangeIsRejectedNotWrapped) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("cache.ttl_seconds", "3000000000");
  EXPECT_FALSE(result);

  auto get_result = manager->GetVariable("cache.ttl_seconds");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "3600");
}

/**
 * @brief Test SetVariable for api.rate_limiting.enable
 */
TEST(RuntimeVariableManagerTest, SetRateLimitingEnable) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Disable rate limiting
  auto result1 = manager->SetVariable("api.rate_limiting.enable", "false");
  EXPECT_TRUE(result1);

  auto get_result1 = manager->GetVariable("api.rate_limiting.enable");
  ASSERT_TRUE(get_result1);
  EXPECT_EQ(*get_result1, "false");

  // Enable rate limiting
  auto result2 = manager->SetVariable("api.rate_limiting.enable", "true");
  EXPECT_TRUE(result2);

  auto get_result2 = manager->GetVariable("api.rate_limiting.enable");
  ASSERT_TRUE(get_result2);
  EXPECT_EQ(*get_result2, "true");
}

/**
 * @brief Test boundary values for api.default_limit
 */
TEST(RuntimeVariableManagerTest, SetApiDefaultLimitBoundary) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Minimum valid value
  auto result1 = manager->SetVariable("api.default_limit", "5");
  EXPECT_TRUE(result1);
  auto get_result1 = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(get_result1);
  EXPECT_EQ(*get_result1, "5");

  // Maximum valid value
  auto result2 = manager->SetVariable("api.default_limit", "1000");
  EXPECT_TRUE(result2);
  auto get_result2 = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(get_result2);
  EXPECT_EQ(*get_result2, "1000");

  // Just below minimum (should fail)
  auto result3 = manager->SetVariable("api.default_limit", "4");
  EXPECT_FALSE(result3);

  // Just above maximum (should fail)
  auto result4 = manager->SetVariable("api.default_limit", "1001");
  EXPECT_FALSE(result4);

  // Value should remain at 1000
  auto get_result3 = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(get_result3);
  EXPECT_EQ(*get_result3, "1000");
}

/**
 * @brief Test zero value for cache.min_query_cost_ms (disable cost-based caching)
 */
TEST(RuntimeVariableManagerTest, SetCacheMinQueryCostZero) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Set to zero (disable cost-based caching)
  auto result = manager->SetVariable("cache.min_query_cost_ms", "0.0");
  EXPECT_TRUE(result);

  auto get_result = manager->GetVariable("cache.min_query_cost_ms");
  ASSERT_TRUE(get_result);
  EXPECT_DOUBLE_EQ(std::stod(*get_result), 0.0);
}

/**
 * @brief Test partial failure in rate limiting parameters
 */
TEST(RuntimeVariableManagerTest, SetRateLimitingPartialFailure) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  bool callback_called = false;
  manager->SetRateLimiterCallback(
      [&](bool /*enabled*/, size_t /*capacity*/, size_t /*refill_rate*/) { callback_called = true; });

  // Valid capacity change
  callback_called = false;
  auto result1 = manager->SetVariable("api.rate_limiting.capacity", "200");
  EXPECT_TRUE(result1);
  EXPECT_TRUE(callback_called);

  // Invalid capacity (zero)
  callback_called = false;
  auto result2 = manager->SetVariable("api.rate_limiting.capacity", "0");
  EXPECT_FALSE(result2);
  EXPECT_FALSE(callback_called);  // Callback should not be called on failure

  // Original value should remain
  auto get_result = manager->GetVariable("api.rate_limiting.capacity");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "200");
}

/**
 * @brief Test SetVariable rejects integers with trailing characters
 */
TEST(RuntimeVariableManagerTest, SetVariableRejectsTrailingCharacters) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // "42abc" should be rejected as an invalid integer
  auto result = manager->SetVariable("api.default_limit", "42abc");
  EXPECT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kConfigInvalidValue);

  // Original value should remain unchanged
  auto get_result = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(get_result);
  EXPECT_EQ(*get_result, "100");
}

/**
 * @brief Test error messages for type conversion failures
 */
TEST(RuntimeVariableManagerTest, ErrorMessageTypeConversion) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // String value for integer variable
  auto result1 = manager->SetVariable("api.default_limit", "not_a_number");
  EXPECT_FALSE(result1);
  EXPECT_NE(result1.error().message().find("Invalid"), std::string::npos);

  // String value for boolean variable
  auto result2 = manager->SetVariable("cache.enabled", "maybe");
  EXPECT_FALSE(result2);
  EXPECT_NE(result2.error().message().find("Invalid"), std::string::npos);

  // String value for float variable
  auto result3 = manager->SetVariable("cache.min_query_cost_ms", "invalid");
  EXPECT_FALSE(result3);
  EXPECT_NE(result3.error().message().find("Invalid"), std::string::npos);
}

/**
 * @brief Test error messages for range validation
 */
TEST(RuntimeVariableManagerTest, ErrorMessageRangeValidation) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Out of range (too low)
  auto result1 = manager->SetVariable("api.default_limit", "1");
  EXPECT_FALSE(result1);
  // Error message should contain some indication of the problem
  EXPECT_FALSE(result1.error().message().empty());

  // Out of range (too high)
  auto result2 = manager->SetVariable("api.default_limit", "10000");
  EXPECT_FALSE(result2);
  // Error message should contain some indication of the problem
  EXPECT_FALSE(result2.error().message().empty());
}

/**
 * @brief Test GetAllVariables returns mutable flag correctly
 */
TEST(RuntimeVariableManagerTest, GetAllVariablesMutableFlag) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto all_vars = manager->GetAllVariables();

  // Mutable variables should have mutable_ = true
  EXPECT_TRUE(all_vars["logging.level"].mutable_);
  EXPECT_FALSE(all_vars["mysql.host"].mutable_);
  EXPECT_TRUE(all_vars["cache.enabled"].mutable_);

  // Immutable variables should have mutable_ = false
  EXPECT_FALSE(all_vars["mysql.user"].mutable_);
  EXPECT_FALSE(all_vars["mysql.password"].mutable_);
  EXPECT_FALSE(all_vars["mysql.database"].mutable_);
}

/**
 * @brief Test very large values for rate limiting parameters
 */
TEST(RuntimeVariableManagerTest, SetRateLimitingLargeValues) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  bool callback_called = false;
  size_t callback_capacity = 0;

  manager->SetRateLimiterCallback([&](bool /*enabled*/, size_t capacity, size_t /*refill_rate*/) {
    callback_called = true;
    callback_capacity = capacity;
  });

  // Large but valid values
  auto result1 = manager->SetVariable("api.rate_limiting.capacity", "10000");
  EXPECT_TRUE(result1);
  EXPECT_TRUE(callback_called);
  EXPECT_EQ(callback_capacity, 10000);

  callback_called = false;
  auto result2 = manager->SetVariable("api.rate_limiting.refill_rate", "1000");
  EXPECT_TRUE(result2);
  EXPECT_TRUE(callback_called);
}

/**
 * @brief Test floating point precision for cache.min_query_cost_ms
 */
TEST(RuntimeVariableManagerTest, SetCacheMinQueryCostPrecision) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  std::vector<double> precise_values = {0.1, 1.5, 10.25, 99.99};
  for (double value : precise_values) {
    auto result = manager->SetVariable("cache.min_query_cost_ms", std::to_string(value));
    EXPECT_TRUE(result);

    auto get_result = manager->GetVariable("cache.min_query_cost_ms");
    ASSERT_TRUE(get_result);
    EXPECT_NEAR(std::stod(*get_result), value, 0.01);  // Allow small floating point error
  }
}

/**
 * @brief Test memory.verify_text variable is registered and immutable
 */
TEST(RuntimeVariableManagerTest, MemoryVerifyTextVariable) {
  Config config = CreateTestConfig();
  config.memory.verify_text = "ascii";
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Should be readable
  auto result = manager->GetVariable("memory.verify_text");
  ASSERT_TRUE(result.has_value()) << "memory.verify_text should be registered";
  EXPECT_EQ(*result, "ascii");

  // Should be immutable
  EXPECT_FALSE(manager->IsMutable("memory.verify_text"));

  // Should appear in GetAllVariables with memory prefix
  auto memory_vars = manager->GetAllVariables("memory");
  EXPECT_TRUE(memory_vars.count("memory.verify_text") > 0)
      << "memory.verify_text should appear in SHOW VARIABLES LIKE 'memory%'";
  EXPECT_EQ(memory_vars["memory.verify_text"].value, "ascii");
  EXPECT_FALSE(memory_vars["memory.verify_text"].mutable_);
}

/**
 * @brief Test GetVariable for a variable with empty value returns success
 */
TEST(RuntimeVariableManagerTest, GetVariableEmptyValueReturnsSuccess) {
  Config config = CreateTestConfig();
  config.mysql.ssl_ca = "";  // Explicitly empty
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // ssl_ca is empty but known - should return success with empty string
  auto result = manager->GetVariable("mysql.ssl_ca");
  ASSERT_TRUE(result) << "Known variable with empty value should return success, not error";
  EXPECT_EQ(*result, "");
}

/**
 * @brief Test GetVariable for unknown variable returns error
 */
TEST(RuntimeVariableManagerTest, GetUnknownVariableReturnsError) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->GetVariable("totally.unknown.var");
  EXPECT_FALSE(result);
  EXPECT_EQ(static_cast<int>(result.error().code()), static_cast<int>(ErrorCode::kConfigUnknownVariable));
}

/**
 * @brief Test GetVariable("mysql.password") returns masked value
 */
TEST(RuntimeVariableManagerTest, GetPasswordReturnsMasked) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->GetVariable("mysql.password");
  ASSERT_TRUE(result);
  EXPECT_EQ(*result, "***") << "Password should be masked to prevent credential exposure";
}

/**
 * @brief Test GetVariable("mysql.ssl_ca") returns the configured value
 */
TEST(RuntimeVariableManagerTest, GetSslCaReturnsConfiguredValue) {
  Config config = CreateTestConfig();
  config.mysql.ssl_ca = "/etc/ssl/certs/ca.pem";
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->GetVariable("mysql.ssl_ca");
  ASSERT_TRUE(result);
  EXPECT_EQ(*result, "/etc/ssl/certs/ca.pem");
}

/**
 * @brief Test GetVariable for other SSL variables
 */
TEST(RuntimeVariableManagerTest, GetSslVariables) {
  Config config = CreateTestConfig();
  config.mysql.ssl_ca = "/path/to/ca.pem";
  config.mysql.ssl_cert = "/path/to/cert.pem";
  config.mysql.ssl_key = "/path/to/key.pem";
  config.mysql.ssl_verify_server_cert = false;
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto ca_result = manager->GetVariable("mysql.ssl_ca");
  ASSERT_TRUE(ca_result);
  EXPECT_EQ(*ca_result, "/path/to/ca.pem");

  auto cert_result = manager->GetVariable("mysql.ssl_cert");
  ASSERT_TRUE(cert_result);
  EXPECT_EQ(*cert_result, "/path/to/cert.pem");

  // ssl_key is classified sensitive (IsSensitiveField) and masked the same
  // way CONFIG SHOW already masks it, unlike ssl_ca/ssl_cert (paths to
  // non-secret certificate/CA material).
  auto key_result = manager->GetVariable("mysql.ssl_key");
  ASSERT_TRUE(key_result);
  EXPECT_EQ(*key_result, "***");

  auto verify_result = manager->GetVariable("mysql.ssl_verify_server_cert");
  ASSERT_TRUE(verify_result);
  EXPECT_EQ(*verify_result, "false");
}

/**
 * @brief Test GetAllVariables includes variables with empty values
 */
TEST(RuntimeVariableManagerTest, GetAllVariablesIncludesEmptyValues) {
  Config config = CreateTestConfig();
  config.mysql.ssl_ca = "";  // Empty but known
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto all_vars = manager->GetAllVariables("mysql");
  EXPECT_TRUE(all_vars.count("mysql.ssl_ca") > 0) << "GetAllVariables should include variables with empty values";
  EXPECT_EQ(all_vars["mysql.ssl_ca"].value, "");
}

/**
 * @brief Test SetVariable updates are immediately visible to GetVariable
 */
TEST(RuntimeVariableManagerTest, SetVariableImmediatelyVisibleToGet) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  // Verify initial value
  auto before = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(before);
  EXPECT_EQ(*before, "100");

  // Set new value
  auto set_result = manager->SetVariable("api.default_limit", "50");
  ASSERT_TRUE(set_result);

  // Immediately read back
  auto after = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(after);
  EXPECT_EQ(*after, "50") << "SetVariable change should be immediately visible to GetVariable";
}

TEST(RuntimeVariableManagerTest, InvalidBatchLeavesCachePayloadAndRuntimeStateUntouched) {
  Config config = CreateTestConfig();
  config.cache.max_memory_bytes = 32 * 1024 * 1024;
  mygramdb::cache::NgramConfigMap ngram_configs;
  mygramdb::cache::NgramConfig ngram_config{};
  ngram_config.ngram_size = 3;
  ngram_config.kanji_ngram_size = 2;
  ngram_configs.emplace("docs", ngram_config);
  mygramdb::cache::CacheManager cache_manager(config.cache, std::move(ngram_configs));
  const auto query = CreateCacheTestQuery();
  ASSERT_TRUE(InsertCacheEntry(cache_manager, query, {1, 2}, {"sam", "amp", "mpl", "ple"}, 15.0));
  ASSERT_TRUE(cache_manager.Lookup(query).has_value());

  auto manager = std::move(
      *RuntimeVariableManager::Create(config, [] { return std::optional<std::uint64_t>{64ULL * 1024 * 1024}; }));
  manager->SetCacheManager(&cache_manager);
  const auto original_level = spdlog::get_level();

  const auto result =
      manager->SetVariables({{"logging.level", "debug"}, {"cache.enabled", "false"}, {"api.default_limit", "0"}});

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().variable_name, "api.default_limit");
  EXPECT_EQ(result.error().error.code(), ErrorCode::kConfigInvalidValue);
  EXPECT_TRUE(cache_manager.IsEnabled());
  EXPECT_TRUE(cache_manager.Lookup(query).has_value());
  EXPECT_EQ(manager->GetCurrentConfig().logging.level, "info");
  EXPECT_TRUE(manager->GetCurrentConfig().cache.enabled);
  EXPECT_EQ(spdlog::get_level(), original_level);
  EXPECT_EQ(*manager->GetVariable("cache.enabled"), "true");
}

TEST(RuntimeVariableManagerTest, FailedCacheTogglePreventsEveryOtherBatchEffect) {
  Config config = CreateTestConfig();
  config.cache.enabled = false;
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  int cache_toggles = 0;
  int api_callbacks = 0;
  int rate_callbacks = 0;
  manager->SetCacheToggleCallback([&](bool enabled) -> Expected<void, Error> {
    ++cache_toggles;
    EXPECT_TRUE(enabled);
    return MakeUnexpected(MakeError(ErrorCode::kCacheDisabled, "injected cache failure"));
  });
  manager->SetApiConfigCallback([&](int, int) { ++api_callbacks; });
  manager->SetRateLimiterCallback([&](bool, size_t, size_t) { ++rate_callbacks; });

  const auto result = manager->SetVariables(
      {{"api.default_limit", "200"}, {"api.rate_limiting.capacity", "200"}, {"cache.enabled", "true"}});

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().variable_name, "cache.enabled");
  EXPECT_EQ(result.error().error.code(), ErrorCode::kCacheDisabled);
  EXPECT_EQ(cache_toggles, 1);
  EXPECT_EQ(api_callbacks, 0);
  EXPECT_EQ(rate_callbacks, 0);
  EXPECT_EQ(manager->GetCurrentConfig().api.default_limit, 100);
  EXPECT_EQ(manager->GetCurrentConfig().api.rate_limiting.capacity, 100);
  EXPECT_FALSE(manager->GetCurrentConfig().cache.enabled);
  EXPECT_EQ(*manager->GetVariable("api.default_limit"), "100");
  EXPECT_EQ(*manager->GetVariable("cache.enabled"), "false");
}

TEST(RuntimeVariableManagerTest, BatchCoalescesApiAndRateLimiterCallbacksToFinalValues) {
  auto manager = std::move(*RuntimeVariableManager::Create(CreateTestConfig()));
  int api_callbacks = 0;
  int rate_callbacks = 0;
  std::pair<int, int> api_values{};
  std::tuple<bool, size_t, size_t> rate_values{};
  manager->SetApiConfigCallback([&](int default_limit, int max_query_length) {
    ++api_callbacks;
    api_values = {default_limit, max_query_length};
  });
  manager->SetRateLimiterCallback([&](bool enabled, size_t capacity, size_t refill_rate) {
    ++rate_callbacks;
    rate_values = {enabled, capacity, refill_rate};
  });

  const auto result = manager->SetVariables({{"api.default_limit", "150"},
                                             {"api.max_query_length", "512"},
                                             {"api.default_limit", "200"},
                                             {"api.max_query_length", "2048"},
                                             {"api.rate_limiting.enable", "false"},
                                             {"api.rate_limiting.capacity", "200"},
                                             {"api.rate_limiting.refill_rate", "20"},
                                             {"api.rate_limiting.capacity", "300"}});

  ASSERT_TRUE(result);
  EXPECT_EQ(api_callbacks, 1);
  EXPECT_EQ(api_values, (std::pair<int, int>{200, 2048}));
  EXPECT_EQ(rate_callbacks, 1);
  EXPECT_EQ(rate_values, (std::tuple<bool, size_t, size_t>{false, 300, 20}));
  EXPECT_EQ(manager->GetCurrentConfig().api.default_limit, 200);
  EXPECT_EQ(manager->GetCurrentConfig().api.max_query_length, 2048);
}

TEST(RuntimeVariableManagerTest, ConcurrentSetCannotOverwriteFinalBatchState) {
  auto manager = std::move(*RuntimeVariableManager::Create(CreateTestConfig()));
  std::mutex callback_mutex;
  std::condition_variable callback_cv;
  bool callback_entered = false;
  bool release_callback = false;
  std::vector<std::pair<int, int>> callback_values;
  manager->SetApiConfigCallback([&](int default_limit, int max_query_length) {
    callback_values.emplace_back(default_limit, max_query_length);
    if (callback_values.size() == 1) {
      std::unique_lock lock(callback_mutex);
      callback_entered = true;
      callback_cv.notify_all();
      callback_cv.wait(lock, [&] { return release_callback; });
    }
  });

  std::thread batch_thread([&] {
    const auto result = manager->SetVariables({{"api.default_limit", "200"}, {"api.max_query_length", "2048"}});
    EXPECT_TRUE(result);
  });
  {
    std::unique_lock lock(callback_mutex);
    callback_cv.wait(lock, [&] { return callback_entered; });
  }
  std::atomic<bool> competing_set_completed{false};
  std::thread competing_thread([&] {
    const auto result = manager->SetVariable("api.default_limit", "300");
    EXPECT_TRUE(result);
    competing_set_completed = true;
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_FALSE(competing_set_completed.load());
  {
    std::lock_guard lock(callback_mutex);
    release_callback = true;
  }
  callback_cv.notify_all();
  batch_thread.join();
  competing_thread.join();

  EXPECT_EQ(callback_values, (std::vector<std::pair<int, int>>{{200, 2048}, {300, 2048}}));
  EXPECT_EQ(manager->GetCurrentConfig().api.default_limit, 300);
  EXPECT_EQ(manager->GetCurrentConfig().api.max_query_length, 2048);
}

TEST(RuntimeVariableManagerTest, CacheEnableUsesDeterministicPhysicalMemoryLimit) {
  Config config = CreateTestConfig();
  config.cache.enabled = false;
  config.cache.max_memory_bytes = 9ULL * 1024 * 1024;
  mygramdb::cache::NgramConfigMap ngram_configs;
  mygramdb::cache::CacheManager cache_manager(config.cache, std::move(ngram_configs));
  auto manager = std::move(
      *RuntimeVariableManager::Create(config, [] { return std::optional<std::uint64_t>{16ULL * 1024 * 1024}; }));
  manager->SetCacheManager(&cache_manager);

  const auto result = manager->SetVariables({{"cache.enabled", "true"}, {"api.default_limit", "200"}});

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().variable_name, "cache.enabled");
  EXPECT_EQ(result.error().error.code(), ErrorCode::kConfigInvalidValue);
  EXPECT_FALSE(cache_manager.IsEnabled());
  EXPECT_FALSE(manager->GetCurrentConfig().cache.enabled);
  EXPECT_EQ(manager->GetCurrentConfig().api.default_limit, 100);
}

TEST(RuntimeVariableManagerTest, GetCurrentConfigReflectsMutableRuntimeValues) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  ASSERT_TRUE(manager->SetVariable("api.default_limit", "50"));
  ASSERT_TRUE(manager->SetVariable("api.max_query_length", "512"));
  ASSERT_TRUE(manager->SetVariable("api.rate_limiting.enable", "false"));
  ASSERT_TRUE(manager->SetVariable("cache.enabled", "false"));
  ASSERT_TRUE(manager->SetVariable("logging.level", "debug"));
  ASSERT_TRUE(manager->SetVariable("logging.format", "text"));

  Config snapshot = manager->GetCurrentConfig();
  EXPECT_EQ(snapshot.mysql.host, "127.0.0.1");
  EXPECT_EQ(snapshot.mysql.port, 3306);
  EXPECT_EQ(snapshot.api.default_limit, 50);
  EXPECT_EQ(snapshot.api.max_query_length, 512);
  EXPECT_FALSE(snapshot.api.rate_limiting.enable);
  EXPECT_FALSE(snapshot.cache.enabled);
  EXPECT_EQ(snapshot.logging.level, "debug");
  EXPECT_EQ(snapshot.logging.format, "text");
}

TEST(RuntimeVariableManagerTest, SetApiMaxQueryLengthRejectsValuesAboveSchemaMaximum) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("api.max_query_length", "4097");

  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("4096"), std::string::npos);
  auto current = manager->GetVariable("api.max_query_length");
  ASSERT_TRUE(current);
  EXPECT_EQ(*current, "128");
}

TEST(RuntimeVariableManagerTest, ParseDoubleRejectsTrailingLocaleDependentComma) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto result = manager->SetVariable("cache.min_query_cost_ms", "10,5");

  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("Invalid double value"), std::string::npos);
  auto current = manager->GetVariable("cache.min_query_cost_ms");
  ASSERT_TRUE(current);
  EXPECT_EQ(std::stod(*current), 10.0);
}

TEST(RuntimeVariableManagerTest, CacheEnabledDirectlyTogglesInjectedCacheManager) {
  Config config = CreateTestConfig();
  config.cache.enabled = false;
  mygramdb::cache::NgramConfigMap ngram_configs;
  mygramdb::cache::CacheManager cache_manager(config.cache, std::move(ngram_configs));
  auto manager = std::move(*RuntimeVariableManager::Create(config));
  manager->SetCacheManager(&cache_manager);

  EXPECT_FALSE(cache_manager.IsEnabled());

  ASSERT_TRUE(manager->SetVariable("cache.enabled", "true"));
  EXPECT_TRUE(cache_manager.IsEnabled());
  EXPECT_TRUE(manager->GetCurrentConfig().cache.enabled);

  ASSERT_TRUE(manager->SetVariable("cache.enabled", "false"));
  EXPECT_FALSE(cache_manager.IsEnabled());
  EXPECT_FALSE(manager->GetCurrentConfig().cache.enabled);
}

/**
 * @brief Every SET rejection must carry a code from the range the registry
 *        assigns to the configuration path.
 *
 * A client branching on the numeric code sees one error class; splitting it
 * across the General and Configuration ranges made "no such variable"
 * indistinguishable from every other generic argument rejection.
 */
TEST(RuntimeVariableManagerTest, SetRejectionsStayInTheConfigurationRange) {
  const auto in_configuration_range = [](ErrorCode code) {
    const auto value = static_cast<std::uint16_t>(code);
    return value >= 1000 && value <= 1999;
  };

  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto unknown = manager->SetVariable("unknown.variable", "value");
  ASSERT_FALSE(unknown.has_value());
  EXPECT_TRUE(in_configuration_range(unknown.error().code()))
      << "unknown variable returned " << static_cast<std::uint16_t>(unknown.error().code());
  EXPECT_EQ(unknown.error().code(), ErrorCode::kConfigUnknownVariable);

  auto immutable = manager->SetVariable("mysql.user", "other_user");
  ASSERT_FALSE(immutable.has_value());
  EXPECT_TRUE(in_configuration_range(immutable.error().code()))
      << "immutable variable returned " << static_cast<std::uint16_t>(immutable.error().code());
  EXPECT_EQ(immutable.error().code(), ErrorCode::kConfigVariableNotMutable);

  auto invalid_value = manager->SetVariable("logging.level", "verbose");
  ASSERT_FALSE(invalid_value.has_value());
  EXPECT_TRUE(in_configuration_range(invalid_value.error().code()));
  EXPECT_EQ(invalid_value.error().code(), ErrorCode::kConfigInvalidValue);

  // The three conditions stay distinguishable by code.
  EXPECT_NE(unknown.error().code(), immutable.error().code());
  EXPECT_NE(unknown.error().code(), invalid_value.error().code());
}

TEST(RuntimeVariableManagerTest, GetUnknownVariableReportsUnknownVariable) {
  Config config = CreateTestConfig();
  auto manager = std::move(*RuntimeVariableManager::Create(config));

  auto value = manager->GetVariable("unknown.variable");
  ASSERT_FALSE(value.has_value());
  EXPECT_EQ(value.error().code(), ErrorCode::kConfigUnknownVariable);
}

/**
 * @brief A cache subsystem that refuses to come up is a cache failure.
 *
 * Reporting it through the General range put the failures of one SET command
 * in three different documented ranges.
 */
TEST(RuntimeVariableManagerTest, CacheEnableFailureReportsACacheCode) {
  Config config = CreateTestConfig();
  config.cache.enabled = false;
  mygramdb::cache::NgramConfigMap ngram_configs;
  mygramdb::cache::CacheManager cache_manager(
      config.cache, std::move(ngram_configs),
      [](const std::function<void()>&) -> std::thread { throw std::runtime_error("worker unavailable"); });
  auto manager = std::move(*RuntimeVariableManager::Create(config));
  manager->SetCacheManager(&cache_manager);

  auto result = manager->SetVariable("cache.enabled", "true");
  ASSERT_FALSE(result.has_value());
  const auto code = static_cast<std::uint16_t>(result.error().code());
  EXPECT_GE(code, 8000) << "cache failure returned " << code;
  EXPECT_LE(code, 8999) << "cache failure returned " << code;
  EXPECT_FALSE(manager->GetCurrentConfig().cache.enabled);
  auto current = manager->GetVariable("cache.enabled");
  ASSERT_TRUE(current);
  EXPECT_EQ(*current, "false");
}

TEST(RuntimeVariableManagerTest, CacheEnableFailureRestoresPreviouslyEnabledState) {
  Config config = CreateTestConfig();
  config.cache.enabled = true;
  mygramdb::cache::NgramConfigMap ngram_configs;
  mygramdb::cache::CacheManager cache_manager(
      config.cache, std::move(ngram_configs),
      [](const std::function<void()>&) -> std::thread { throw std::runtime_error("worker unavailable"); });
  auto manager = std::move(*RuntimeVariableManager::Create(config));
  manager->SetCacheManager(&cache_manager);

  EXPECT_FALSE(cache_manager.IsEnabled());
  auto result = manager->SetVariable("cache.enabled", "true");
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kCacheDisabled);
  EXPECT_TRUE(manager->GetCurrentConfig().cache.enabled);
  auto current = manager->GetVariable("cache.enabled");
  ASSERT_TRUE(current);
  EXPECT_EQ(*current, "true");
}
