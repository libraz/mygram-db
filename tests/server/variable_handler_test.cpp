/**
 * @file variable_handler_test.cpp
 * @brief Unit tests for VariableHandler (SET/SHOW VARIABLES commands)
 */

#include "server/handlers/variable_handler.h"

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include <algorithm>

#include "config/runtime_variable_manager.h"
#include "query/query_parser.h"
#include "server/sync_operation_manager.h"
#include "server/table_catalog.h"

namespace mygramdb::server {

class VariableHandlerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    spdlog::set_level(spdlog::level::debug);

    // Create minimal config
    config_ = std::make_unique<config::Config>();
    config_->logging.level = "info";
    config_->logging.format = "text";
    config_->api.default_limit = 100;
    config_->api.max_query_length = 1000;
    config_->api.rate_limiting.enable = true;
    config_->api.rate_limiting.capacity = 100;
    config_->api.rate_limiting.refill_rate = 10;
    config_->replication.enable = true;
    config_->replication.server_id = 100;
    config_->cache.enabled = true;
    config_->cache.min_query_cost_ms = 10.0;
    config_->cache.ttl_seconds = 300;

#ifdef USE_MYSQL
    config_->mysql.host = "localhost";
    config_->mysql.port = 3306;
    config_->mysql.user = "test";
    config_->mysql.password = "test";
    config_->mysql.database = "test";
#endif

    // Create RuntimeVariableManager
    auto result = config::RuntimeVariableManager::Create(*config_);
    ASSERT_TRUE(result) << "Failed to create RuntimeVariableManager: " << result.error().message();
    variable_manager_ = std::move(*result);

    stats_ = std::make_unique<ServerStats>();

    // Create handler context
    table_catalog_ = std::make_unique<TableCatalog>(table_contexts_);

    handler_ctx_ = std::make_unique<HandlerContext>(HandlerContext{
        .table_catalog = table_catalog_.get(),
        .stats = *stats_,
        .full_config = config_.get(),
        .dump_dir = "/tmp",
        .dump_load_in_progress = dump_load_in_progress_,
        .dump_save_in_progress = dump_save_in_progress_,
        .optimization_in_progress = optimization_in_progress_,
        .replication_paused_for_dump = replication_paused_for_dump_,
#ifdef USE_MYSQL
        .sync_manager = nullptr,
#endif
        .cache_manager = nullptr,
        .variable_manager = variable_manager_.get(),
    });

    // Create handler
    handler_ = std::make_unique<VariableHandler>(*handler_ctx_);
  }

  void TearDown() override {
    dump_load_in_progress_ = false;
    dump_save_in_progress_ = false;
    optimization_in_progress_ = false;
    replication_paused_for_dump_ = false;
  }

  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<TableCatalog> table_catalog_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<ServerStats> stats_;
  std::atomic<bool> dump_load_in_progress_{false};
  std::atomic<bool> dump_save_in_progress_{false};
  std::atomic<bool> optimization_in_progress_{false};
  std::atomic<bool> replication_paused_for_dump_{false};
  std::unique_ptr<config::RuntimeVariableManager> variable_manager_;
  std::unique_ptr<HandlerContext> handler_ctx_;
  std::unique_ptr<VariableHandler> handler_;
  ConnectionContext conn_ctx_;
};

// ============================================================================
// SHOW VARIABLES Tests
// ============================================================================

TEST_F(VariableHandlerTest, ShowVariablesBasic) {
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should contain multiple variables
  EXPECT_TRUE(response.find("logging.level") != std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("cache.enabled") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, ShowVariablesWithPrefix) {
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "logging%";

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should contain logging variables only
  EXPECT_TRUE(response.find("logging.level") != std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("logging.format") != std::string::npos) << "Response: " << response;
  // Should not contain non-logging variables
  EXPECT_TRUE(response.find("cache.enabled") == std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikePrefixIsCaseInsensitive) {
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "API.%";

  const std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_NE(response.find("api.default_limit"), std::string::npos) << response;
  EXPECT_NE(response.find("api.max_query_length"), std::string::npos) << response;
  EXPECT_EQ(response.find("cache.enabled"), std::string::npos) << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikeMultipleWildcards) {
  // Pattern "log%level" should match "logging.level" but not "logging.format"
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "log%level";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("logging.level") != std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("logging.format") == std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikeUnderscoreWildcard) {
  // Pattern with _ (single char wildcard)
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "cache.t_l%";

  std::string response = handler_->Handle(query, conn_ctx_);

  // "cache.ttl_seconds" should match "cache.t_l%" (t + any-char + l...)
  EXPECT_TRUE(response.find("cache.ttl_seconds") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikeNoMatch) {
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "nonexistent%";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("0 rows") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikeExactMatch) {
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "logging.level";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("logging.level") != std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("1 row") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikeAllPercent) {
  // "%" should match everything
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "%";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("logging.level") != std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("cache.enabled") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikeConsecutivePercents) {
  // "%%" should also match everything
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "%%logging%%";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("logging.level") != std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("logging.format") != std::string::npos) << "Response: " << response;
}

// ============================================================================
// SET Tests
// ============================================================================

TEST_F(VariableHandlerTest, SetVariableBasic) {
  query::Query query;
  query.type = query::QueryType::SET;
  query.variable_assignments.push_back({"logging.level", "debug"});

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("logging.level") != std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("debug") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, SetVariableImmutable) {
  query::Query query;
  query.type = query::QueryType::SET;
  query.variable_assignments.push_back({"mysql.user", "newuser"});

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("immutable") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, SetVariableUnknown) {
  query::Query query;
  query.type = query::QueryType::SET;
  query.variable_assignments.push_back({"unknown.variable", "value"});

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("Unknown variable") != std::string::npos) << "Response: " << response;
}

TEST_F(VariableHandlerTest, SetMultipleVariablesRollsBackOnFailure) {
  auto before = variable_manager_->GetVariable("logging.level");
  ASSERT_TRUE(before);

  query::Query query;
  query.type = query::QueryType::SET;
  query.variable_assignments.push_back({"logging.level", "debug"});
  query.variable_assignments.push_back({"api.default_limit", "0"});

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  auto after = variable_manager_->GetVariable("logging.level");
  ASSERT_TRUE(after);
  EXPECT_EQ(*after, *before);
}

// MySQL endpoints are a startup-only contract. Operation state must not change
// the error or accidentally make either endpoint mutable.
TEST_F(VariableHandlerTest, SetMysqlEndpointsAlwaysRequiresRestart) {
  for (const auto& [name, value] :
       std::vector<std::pair<std::string, std::string>>{{"mysql.host", "newhost"}, {"mysql.port", "3307"}}) {
    query::Query query;
    query.type = query::QueryType::SET;
    query.variable_assignments.push_back({name, value});

    const std::string response = handler_->Handle(query, conn_ctx_);

    EXPECT_TRUE(response.find("ERROR") == 0) << response;
    EXPECT_NE(response.find("immutable (requires restart)"), std::string::npos) << response;
  }
}

TEST_F(VariableHandlerTest, SetNonMysqlVariablesAlwaysAllowed) {
  query::Query query;
  query.type = query::QueryType::SET;
  query.variable_assignments.push_back({"logging.level", "debug"});

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") == 0) << "Response: " << response;
}

/**
 * @brief mysql.password is also startup-only at the command surface.
 */
TEST_F(VariableHandlerTest, SetMysqlPasswordReachesSetVariableWhenSyncIdle) {
  query::Query query;
  query.type = query::QueryType::SET;
  query.variable_assignments.push_back({"mysql.password", "newpassword"});

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_NE(response.find("immutable (requires restart)"), std::string::npos) << response;
}

TEST_F(VariableHandlerTest, ShowVariablesLikeEmptyPatternMatchesNothing) {
  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "";

  EXPECT_EQ(handler_->Handle(query, conn_ctx_), "+OK 0 rows\r\n");
}

TEST_F(VariableHandlerTest, ShowVariablesKeepsEachValueOnOneRow) {
  config_->logging.file = "a\r\n| b \"c\"\x01";
  auto manager = config::RuntimeVariableManager::Create(*config_);
  ASSERT_TRUE(manager) << manager.error().message();
  handler_ctx_->variable_manager = manager->get();

  query::Query query;
  query.type = query::QueryType::SHOW_VARIABLES;
  query.variable_like_pattern = "logging.file";

  const std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_NE(response.find(R"(| a\r\n| b \"c\"\u0001)"), std::string::npos) << response;
  EXPECT_EQ(std::count(response.begin(), response.end(), '\n'), 6) << response;
}

}  // namespace mygramdb::server
