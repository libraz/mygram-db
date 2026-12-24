/**
 * @file query_parser_admin_test.cpp
 * @brief Tests of the commands that administer the server
 */

#include <gtest/gtest.h>

#include <string>
#include <utility>
#include <vector>

#include "query/query_parser.h"

using namespace mygramdb::query;
using namespace mygram::utils;

TEST(QueryParserTest, TableCommandsAcceptDatabaseQualifiedTableName) {
  QueryParser parser;

  auto count = parser.Parse("COUNT app_db.articles hello");
  ASSERT_TRUE(count);
  EXPECT_EQ(count->type, QueryType::COUNT);
  EXPECT_EQ(count->table, "app_db.articles");

  auto get = parser.Parse("GET app_db.articles pk1");
  ASSERT_TRUE(get);
  EXPECT_EQ(get->type, QueryType::GET);
  EXPECT_EQ(get->table, "app_db.articles");

  auto facet = parser.Parse("FACET app_db.articles status hello");
  ASSERT_TRUE(facet);
  EXPECT_EQ(facet->type, QueryType::FACET);
  EXPECT_EQ(facet->table, "app_db.articles");

  auto cache_clear = parser.Parse("CACHE CLEAR app_db.articles");
  ASSERT_TRUE(cache_clear);
  EXPECT_EQ(cache_clear->type, QueryType::CACHE_CLEAR);
  EXPECT_EQ(cache_clear->table, "app_db.articles");

  auto optimize = parser.Parse("OPTIMIZE app_db.articles");
  ASSERT_TRUE(optimize);
  EXPECT_EQ(optimize->type, QueryType::OPTIMIZE);
  EXPECT_EQ(optimize->table, "app_db.articles");

  auto sync = parser.Parse("SYNC app_db.articles");
  ASSERT_TRUE(sync);
  EXPECT_EQ(sync->type, QueryType::SYNC);
  EXPECT_EQ(sync->table, "app_db.articles");

  auto sync_stop = parser.Parse("SYNC STOP app_db.articles");
  ASSERT_TRUE(sync_stop);
  EXPECT_EQ(sync_stop->type, QueryType::SYNC_STOP);
  EXPECT_EQ(sync_stop->table, "app_db.articles");
}

TEST(QueryParserTest, ShowVariablesLikeRequiresExactlyOnePattern) {
  QueryParser parser;

  const auto missing = parser.Parse("SHOW VARIABLES LIKE");
  ASSERT_FALSE(missing.has_value());
  EXPECT_EQ(missing.error().code(), ErrorCode::kQuerySyntaxError);
  EXPECT_NE(missing.error().message().find("exactly one pattern"), std::string::npos);

  const auto extra = parser.Parse("SHOW VARIABLES LIKE cache extra");
  ASSERT_FALSE(extra.has_value());
  EXPECT_EQ(extra.error().code(), ErrorCode::kQuerySyntaxError);

  const auto valid = parser.Parse("SHOW VARIABLES LIKE cache");
  ASSERT_TRUE(valid.has_value()) << valid.error().message();
  EXPECT_EQ(valid->variable_like_pattern, "cache");
}

TEST(QueryParserTest, LegacySaveAndLoadReturnMigrationErrors) {
  QueryParser parser;

  const auto save = parser.Parse("SAVE old.dump");
  ASSERT_FALSE(save.has_value());
  EXPECT_EQ(save.error().code(), ErrorCode::kQuerySyntaxError);
  EXPECT_NE(save.error().message().find("use DUMP SAVE"), std::string::npos);

  const auto load = parser.Parse("LOAD old.dump");
  ASSERT_FALSE(load.has_value());
  EXPECT_EQ(load.error().code(), ErrorCode::kQuerySyntaxError);
  EXPECT_NE(load.error().message().find("use DUMP LOAD"), std::string::npos);
}

// DEBUG Command Tests
TEST(QueryParserTest, DebugOn) {
  QueryParser parser;
  auto query = parser.Parse("DEBUG ON");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DEBUG_ON);
}

TEST(QueryParserTest, DebugOff) {
  QueryParser parser;
  auto query = parser.Parse("DEBUG OFF");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DEBUG_OFF);
}

TEST(QueryParserTest, DebugCaseInsensitive) {
  QueryParser parser;
  auto query1 = parser.Parse("debug on");
  auto query2 = parser.Parse("DeBuG oFf");

  EXPECT_EQ(query1->type, QueryType::DEBUG_ON);
  EXPECT_EQ(query2->type, QueryType::DEBUG_OFF);
}

TEST(QueryParserTest, DebugMissingMode) {
  QueryParser parser;
  auto query = parser.Parse("DEBUG");

  EXPECT_FALSE(query);
  EXPECT_FALSE(query.error().message().empty());
}

TEST(QueryParserTest, DebugInvalidMode) {
  QueryParser parser;
  auto query = parser.Parse("DEBUG INVALID");

  EXPECT_FALSE(query);
  EXPECT_FALSE(query.error().message().empty());
}

// ============================================================================
// DUMP Command Tests
// ============================================================================

TEST(QueryParserTest, AuthRequiresExactlyOneToken) {
  QueryParser parser;

  const auto missing = parser.Parse("AUTH");
  EXPECT_FALSE(missing);

  const auto extra = parser.Parse("AUTH one two");
  EXPECT_FALSE(extra);

  const auto valid = parser.Parse("AUTH secret-token");
  ASSERT_TRUE(valid) << valid.error().message();
  EXPECT_EQ(valid->type, QueryType::AUTH);
  EXPECT_EQ(valid->auth_token, "secret-token");
}

/**
 * @brief Test DUMP SAVE without table
 *
 * Parsing succeeds without inventing a table requirement for this global
 * command.
 */
TEST(QueryParserTest, DumpSaveWithoutTable) {
  QueryParser parser;
  auto query = parser.Parse("DUMP SAVE");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DUMP_SAVE);
  EXPECT_TRUE(query->table.empty());
}

/**
 * @brief Test DUMP SAVE with filepath
 */
TEST(QueryParserTest, DumpSaveWithFilepath) {
  QueryParser parser;
  auto query = parser.Parse("DUMP SAVE test.dmp");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DUMP_SAVE);
  EXPECT_TRUE(query->table.empty());
  EXPECT_EQ(query->filepath, "test.dmp");
}

/**
 * @brief Test DUMP SAVE with empty quoted string does not cause UB
 *
 * An empty quoted argument (e.g., DUMP SAVE "") must not access token[0] on an empty string.
 */
TEST(QueryParserTest, DumpSaveEmptyQuotedString) {
  QueryParser parser;
  auto query = parser.Parse("DUMP SAVE \"\"");

  // Should parse successfully - empty string is treated as empty filepath
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DUMP_SAVE);
}

/**
 * @brief DUMP SAVE must reject the unsupported statistics flag rather than
 * silently emitting a dump without its requested data.
 */
TEST(QueryParserTest, DumpSaveRejectsUnsupportedWithStatsFlag) {
  QueryParser parser;
  auto query = parser.Parse("DUMP SAVE --with-stats");

  ASSERT_FALSE(query.has_value());
  EXPECT_NE(query.error().message().find("Unknown DUMP SAVE flag"), std::string::npos);
}

/**
 * @brief Test DUMP LOAD without filepath
 *
 * "DUMP LOAD" is parsed as DUMP_LOAD with "LOAD" as the filepath (edge case).
 * The handler will validate filepath requirements and fail appropriately.
 */
TEST(QueryParserTest, DumpLoadWithoutFilepath) {
  QueryParser parser;
  auto query = parser.Parse("DUMP LOAD");

  // Parser treats this as an error due to missing subcommand argument
  EXPECT_FALSE(query);
}

/**
 * @brief Test DUMP LOAD with filepath
 */
TEST(QueryParserTest, DumpLoadWithFilepath) {
  QueryParser parser;
  auto query = parser.Parse("DUMP LOAD test.dmp");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DUMP_LOAD);
  EXPECT_TRUE(query->table.empty());
  EXPECT_EQ(query->filepath, "test.dmp");
}

/**
 * @brief Test DUMP VERIFY with filepath
 */
TEST(QueryParserTest, DumpVerifyWithFilepath) {
  QueryParser parser;
  auto query = parser.Parse("DUMP VERIFY test.dmp");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DUMP_VERIFY);
  EXPECT_TRUE(query->table.empty());
  EXPECT_EQ(query->filepath, "test.dmp");
}

/**
 * @brief Test DUMP INFO with filepath
 */
TEST(QueryParserTest, DumpInfoWithFilepath) {
  QueryParser parser;
  auto query = parser.Parse("DUMP INFO test.dmp");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::DUMP_INFO);
  EXPECT_TRUE(query->table.empty());
  EXPECT_EQ(query->filepath, "test.dmp");
}

/**
 * @brief Test all DUMP commands are case insensitive
 */
TEST(QueryParserTest, DumpCommandsCaseInsensitive) {
  QueryParser parser;

  auto query1 = parser.Parse("dump save test.dmp");
  EXPECT_EQ(query1->type, QueryType::DUMP_SAVE);

  auto query2 = parser.Parse("DuMp LoAd test.dmp");
  EXPECT_EQ(query2->type, QueryType::DUMP_LOAD);

  auto query3 = parser.Parse("DUMP verify test.dmp");
  EXPECT_EQ(query3->type, QueryType::DUMP_VERIFY);

  auto query4 = parser.Parse("dump INFO test.dmp");
  EXPECT_EQ(query4->type, QueryType::DUMP_INFO);
}

// =============================================================================
// SET command boundary check tests
// =============================================================================

/**
 * @test Valid SET command should parse correctly
 */
TEST(QueryParserTest, Bug27_SetCommandValid) {
  QueryParser parser;

  auto query = parser.Parse("SET var = value");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SET);
  ASSERT_EQ(query->variable_assignments.size(), 1);
  EXPECT_EQ(query->variable_assignments[0].first, "var");
  EXPECT_EQ(query->variable_assignments[0].second, "value");
}

TEST(QueryParserTest, SetCommandAcceptsCompactAssignment) {
  QueryParser parser;

  auto query = parser.Parse("SET api.default_limit=50");
  ASSERT_TRUE(query) << query.error().message();
  ASSERT_EQ(query->variable_assignments.size(), 1);
  EXPECT_EQ(query->variable_assignments[0].first, "api.default_limit");
  EXPECT_EQ(query->variable_assignments[0].second, "50");
}

/**
 * @test Multiple SET assignments should parse correctly
 */
TEST(QueryParserTest, Bug27_SetCommandMultiple) {
  QueryParser parser;

  auto query = parser.Parse("SET var1 = value1, var2 = value2");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SET);
  ASSERT_EQ(query->variable_assignments.size(), 2);
  EXPECT_EQ(query->variable_assignments[0].first, "var1");
  EXPECT_EQ(query->variable_assignments[0].second, "value1");
  EXPECT_EQ(query->variable_assignments[1].first, "var2");
  EXPECT_EQ(query->variable_assignments[1].second, "value2");
}

/**
 * @test Only a comma outside quotes separates assignments
 */
TEST(QueryParserTest, SetKeepsACommaInsideAQuotedValue) {
  using Assignments = std::vector<std::pair<std::string, std::string>>;
  const std::vector<std::pair<std::string, Assignments>> cases = {
      {R"(SET x = "a,")", {{"x", "a,"}}},
      {"SET x = 'a,'", {{"x", "a,"}}},
      {R"(SET x = ",")", {{"x", ","}}},
      {R"(SET x = "a,", y = 2)", {{"x", "a,"}, {"y", "2"}}},
      {R"(SET x = "a", y = "b,")", {{"x", "a"}, {"y", "b,"}}},
      {R"(SET "x=a,")", {{"x", "a,"}}},
      {"SET x = a, y = 2", {{"x", "a"}, {"y", "2"}}},
      {"SET x=a, y=2", {{"x", "a"}, {"y", "2"}}},
      {"SET x = a,", {{"x", "a"}}},
  };
  for (const auto& [command, expected] : cases) {
    QueryParser parser;
    const auto query = parser.Parse(command);
    ASSERT_TRUE(query.has_value()) << command << ": " << query.error().message();
    EXPECT_EQ(query->variable_assignments, expected) << command;
  }
}

/**
 * @test Empty SET should return error (not crash)
 */
TEST(QueryParserTest, Bug27_SetCommandEmpty) {
  QueryParser parser;

  auto query = parser.Parse("SET");
  EXPECT_FALSE(query);  // Should be error, not crash
}

/**
 * @test SET with only variable name should return error (not crash)
 */
TEST(QueryParserTest, Bug27_SetCommandOnlyVariable) {
  QueryParser parser;

  auto query = parser.Parse("SET var");
  EXPECT_FALSE(query);  // Should be error, not crash
}

/**
 * @test SET with variable and equals only should return error (not crash)
 */
TEST(QueryParserTest, Bug27_SetCommandNoValue) {
  QueryParser parser;

  auto query = parser.Parse("SET var =");
  EXPECT_FALSE(query);  // Should be error, not crash
}

/**
 * @test SET with trailing comma should handle gracefully
 */
TEST(QueryParserTest, Bug27_SetCommandTrailingComma) {
  QueryParser parser;

  auto query = parser.Parse("SET var = value,");
  // The parser strips the trailing comma from the value and continues the loop.
  // Since no more tokens follow, the loop exits with one valid assignment.
  ASSERT_TRUE(query.has_value());
  ASSERT_EQ(query->variable_assignments.size(), 1u);
  EXPECT_EQ(query->variable_assignments[0].first, "var");
  EXPECT_EQ(query->variable_assignments[0].second, "value");
}

/**
 * @test SET with comma but no second assignment should return error
 */
TEST(QueryParserTest, Bug27_SetCommandIncompleteSecond) {
  QueryParser parser;

  auto query = parser.Parse("SET var1 = value1, var2");
  EXPECT_FALSE(query);  // Should be error, not crash
}

/**
 * @test SET with comma and partial second assignment
 */
TEST(QueryParserTest, Bug27_SetCommandPartialSecond) {
  QueryParser parser;

  auto query = parser.Parse("SET var1 = value1, var2 =");
  EXPECT_FALSE(query);  // Should be error, not crash
}

/**
 * @test SET with three assignments should parse correctly
 */
TEST(QueryParserTest, Bug27_SetCommandThreeAssignments) {
  QueryParser parser;

  auto query = parser.Parse("SET a = 1, b = 2, c = 3");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SET);
  ASSERT_EQ(query->variable_assignments.size(), 3);
}

/**
 * @test SET missing equals sign should return error
 */
TEST(QueryParserTest, Bug27_SetCommandMissingEquals) {
  QueryParser parser;

  auto query = parser.Parse("SET var value");
  EXPECT_FALSE(query);  // Should be error, not crash
}

/**
 * @brief Test case-insensitive CONFIG command
 */
TEST(QueryParserTest, ConfigCaseInsensitive) {
  QueryParser parser;
  auto query = parser.Parse("config show");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::CONFIG_SHOW);
}

/**
 * @brief Test case-insensitive REPLICATION command
 */
TEST(QueryParserTest, ReplicationCaseInsensitive) {
  QueryParser parser;
  auto query = parser.Parse("replication status");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::REPLICATION_STATUS);
}

/**
 * @brief Test case-insensitive SYNC command
 */
TEST(QueryParserTest, SyncCaseInsensitive) {
  QueryParser parser;
  auto query = parser.Parse("sync mytable");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SYNC);
}

/**
 * @brief Test case-insensitive OPTIMIZE command
 */
TEST(QueryParserTest, OptimizeCaseInsensitive) {
  QueryParser parser;
  auto query = parser.Parse("optimize mytable");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::OPTIMIZE);
}

TEST(QueryParserTest, OptimizeWithoutTableTargetsAllTables) {
  QueryParser parser;
  auto query = parser.Parse("OPTIMIZE");
  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::OPTIMIZE);
  EXPECT_TRUE(query->table.empty());
}
