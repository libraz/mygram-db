#include "mysql/ddl_schema_validator.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <optional>
#include <string>
#include <vector>

#ifdef USE_MYSQL

#include "fake_mysql_server.h"
#include "mysql/connection.h"
#include "mysql/ddl_classifier.h"
#include "mysql_test_helpers.h"

namespace mygramdb::mysql {
namespace {

config::TableConfig MakeConfig() {
  config::TableConfig config;
  config.database = "testdb";
  config.name = "articles";
  config.primary_key = "id";
  config.text_source.column = "content";
  config.required_filters.push_back({"status", "int", "=", "1", false});
  config.filters.push_back({"category", "varchar", false, false, ""});
  return config;
}

std::vector<DDLColumnMetadata> MakeColumns() {
  return {
      {"id", "bigint unsigned", "", false, "PRI", "", ""},
      {"content", "longtext", "utf8mb4_0900_ai_ci", true, "", "", ""},
      {"status", "int", "", false, "MUL", "", ""},
      {"category", "varchar(64)", "utf8mb4_0900_ai_ci", true, "", "", ""},
  };
}

TEST(DDLSchemaValidatorTest, UnrelatedColumnAdditionKeepsConfiguredFingerprint) {
  const auto config = MakeConfig();
  auto before = DDLSchemaValidator::ValidateMetadata(config, MakeColumns(), true);
  ASSERT_TRUE(before) << before.error().message();

  auto columns = MakeColumns();
  columns.push_back({"unrelated", "json", "", true, ""});
  auto after = DDLSchemaValidator::ValidateMetadata(config, columns, true);
  ASSERT_TRUE(after) << after.error().message();
  EXPECT_TRUE(DDLSchemaValidator::Compare(*before, *after, config));
}

TEST(DDLSchemaValidatorTest, IdempotentCreateReplayKeepsConfiguredFingerprint) {
  const auto config = MakeConfig();
  auto startup = DDLSchemaValidator::ValidateMetadata(config, MakeColumns(), true);
  auto after_historical_create = DDLSchemaValidator::ValidateMetadata(config, MakeColumns(), true);
  ASSERT_TRUE(startup);
  ASSERT_TRUE(after_historical_create);
  EXPECT_TRUE(DDLSchemaValidator::Compare(*startup, *after_historical_create, config));
}

TEST(DDLSchemaValidatorTest, IncompatibleCreateReplayFailsClosed) {
  const auto config = MakeConfig();
  auto startup = DDLSchemaValidator::ValidateMetadata(config, MakeColumns(), true);
  auto recreated_columns = MakeColumns();
  recreated_columns[1].column_type = "varchar(255)";
  auto after_incompatible_create = DDLSchemaValidator::ValidateMetadata(config, recreated_columns, true);
  ASSERT_TRUE(startup);
  ASSERT_TRUE(after_incompatible_create);
  auto comparison = DDLSchemaValidator::Compare(*startup, *after_incompatible_create, config);
  ASSERT_FALSE(comparison);
  EXPECT_NE(comparison.error().message().find("'content' changed"), std::string::npos);
}

TEST(DDLSchemaValidatorTest, SecondaryIndexOnConfiguredColumnDoesNotChangeContract) {
  const auto config = MakeConfig();
  auto before = DDLSchemaValidator::ValidateMetadata(config, MakeColumns(), true);
  ASSERT_TRUE(before);
  auto columns = MakeColumns();
  columns[3].key = "MUL";
  auto after = DDLSchemaValidator::ValidateMetadata(config, columns, true);
  ASSERT_TRUE(after);
  EXPECT_TRUE(DDLSchemaValidator::Compare(*before, *after, config));
}

TEST(DDLSchemaValidatorTest, MissingTextColumnIsIncompatible) {
  const auto config = MakeConfig();
  auto columns = MakeColumns();
  columns.erase(columns.begin() + 1);
  auto result = DDLSchemaValidator::ValidateMetadata(config, columns, true);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLColumnNotFound);
}

TEST(DDLSchemaValidatorTest, PrimaryKeyMustRemainSingleColumnUnique) {
  auto result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), MakeColumns(), false);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
}

TEST(DDLSchemaValidatorTest, FilterTypeMustMatchConfiguredValueDomain) {
  auto columns = MakeColumns();
  columns[2].column_type = "varchar(10)";
  columns[2].collation = "utf8mb4_0900_ai_ci";
  auto result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), columns, true);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("expects type 'int'"), std::string::npos);
}

TEST(FilterTypeSuggestion, AggregatesMismatchesInConfiguredOrder) {
  auto config = MakeConfig();
  config.database.clear();
  config.name = "comics";
  config.required_filters[0].name = "comic_type_id";
  config.filters.push_back({"flag", "int", false, false, ""});

  auto columns = MakeColumns();
  columns[2].name = "comic_type_id";
  columns[2].column_type = "tinyint unsigned";
  columns.insert(columns.begin(), {"flag", "tinyint(1)", "", false, "", "", ""});

  auto result = DDLSchemaValidator::ValidateMetadata(config, columns, true);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
  EXPECT_EQ(result.error().message(),
            "Configured filter column 'comic_type_id' expects type 'int' but MySQL reports 'tinyint unsigned' in "
            "'comics' (use type: tinyint_unsigned); Configured filter column 'flag' expects type 'int' but MySQL "
            "reports 'tinyint(1)' in 'comics' (use one of: tinyint, boolean)");
}

TEST(FilterTypeSuggestion, ExplainsWhenNoFilterTypeAcceptsTheColumn) {
  auto columns = MakeColumns();
  columns[2].column_type = "decimal(10,2)";

  auto result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), columns, true);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
  EXPECT_EQ(result.error().message(),
            "Configured filter column 'status' expects type 'int' but MySQL reports 'decimal(10,2)' in "
            "'testdb.articles' (no filter type accepts this column type)");
}

TEST(DDLSchemaValidatorTest, ConfiguredColumnTypeChangeChangesFingerprint) {
  const auto config = MakeConfig();
  auto before = DDLSchemaValidator::ValidateMetadata(config, MakeColumns(), true);
  ASSERT_TRUE(before);
  auto columns = MakeColumns();
  columns[0].column_type = "varchar(32)";
  columns[0].collation = "utf8mb4_0900_ai_ci";
  auto after = DDLSchemaValidator::ValidateMetadata(config, columns, true);
  ASSERT_TRUE(after);
  auto comparison = DDLSchemaValidator::Compare(*before, *after, config);
  ASSERT_FALSE(comparison);
  EXPECT_NE(comparison.error().message().find("'id' changed"), std::string::npos);
}

TEST(DDLSchemaValidatorTest, GeneratedColumnChangeChangesFingerprint) {
  const auto config = MakeConfig();
  auto before = DDLSchemaValidator::ValidateMetadata(config, MakeColumns(), true);
  ASSERT_TRUE(before);

  // MODIFY ... AS (expr) STORED rewrites values without a row event.
  auto stored = MakeColumns();
  stored[3].generation_kind = "STORED";
  stored[3].generation_expression = "lower(`content`)";
  auto after_stored = DDLSchemaValidator::ValidateMetadata(config, stored, true);
  ASSERT_TRUE(after_stored);
  auto comparison = DDLSchemaValidator::Compare(*before, *after_stored, config);
  ASSERT_FALSE(comparison);
  EXPECT_NE(comparison.error().message().find("'category' changed"), std::string::npos);

  auto other_expression = stored;
  other_expression[3].generation_expression = "upper(`content`)";
  auto after_other = DDLSchemaValidator::ValidateMetadata(config, other_expression, true);
  ASSERT_TRUE(after_other);
  EXPECT_FALSE(DDLSchemaValidator::Compare(*after_stored, *after_other, config));

  auto virtual_kind = stored;
  virtual_kind[3].generation_kind = "VIRTUAL";
  auto after_virtual = DDLSchemaValidator::ValidateMetadata(config, virtual_kind, true);
  ASSERT_TRUE(after_virtual);
  EXPECT_FALSE(DDLSchemaValidator::Compare(*after_stored, *after_virtual, config));

  EXPECT_TRUE(DDLSchemaValidator::Compare(*after_stored, *after_stored, config));
}

TEST(DDLSchemaValidatorTest, GenerationKindIsReadFromExtra) {
  EXPECT_EQ(DDLSchemaValidator::GenerationKindFromExtra("STORED GENERATED"), "STORED");
  EXPECT_EQ(DDLSchemaValidator::GenerationKindFromExtra("VIRTUAL GENERATED"), "VIRTUAL");
  EXPECT_EQ(DDLSchemaValidator::GenerationKindFromExtra("auto_increment"), "");
  EXPECT_EQ(DDLSchemaValidator::GenerationKindFromExtra("DEFAULT_GENERATED"), "");
  EXPECT_EQ(DDLSchemaValidator::GenerationKindFromExtra(""), "");
}

TEST(DDLSchemaValidatorTest, OnlyCascadingReferentialRulesRewriteChildRows) {
  for (const char* rule : {"CASCADE", "SET NULL", "SET DEFAULT", "cascade"}) {
    EXPECT_TRUE(DDLSchemaValidator::IsRowRewritingReferentialRule(rule)) << rule;
  }
  for (const char* rule : {"NO ACTION", "RESTRICT", "restrict", ""}) {
    EXPECT_FALSE(DDLSchemaValidator::IsRowRewritingReferentialRule(rule)) << rule;
  }
}

TEST(DDLSchemaValidatorTest, BooleanRequiresSignedTinyintOne) {
  auto config = MakeConfig();
  config.required_filters[0].type = "boolean";
  auto columns = MakeColumns();
  columns[2].column_type = "tinyint(1)";
  EXPECT_TRUE(DDLSchemaValidator::ValidateMetadata(config, columns, true));
  columns[2].column_type = "tinyint unsigned";
  EXPECT_FALSE(DDLSchemaValidator::ValidateMetadata(config, columns, true));
}

TEST(DDLSchemaValidatorTest, RejectsBinaryPrimaryKeyBeforeReplicationStarts) {
  auto columns = MakeColumns();
  columns[0].column_type = "binary(16)";
  auto result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), columns, true);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
  EXPECT_NE(result.error().message().find("uses binary type 'binary(16)'"), std::string::npos);
  EXPECT_EQ(result.error().context(), "testdb.articles.id");
}

TEST(DDLSchemaValidatorTest, RejectsBinaryTextAndFilterColumns) {
  auto columns = MakeColumns();
  columns[1].column_type = "longblob";
  columns[1].collation.clear();
  auto text_result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), columns, true);
  ASSERT_FALSE(text_result);
  EXPECT_NE(text_result.error().message().find("snapshot and binlog paths"), std::string::npos);

  columns = MakeColumns();
  columns[3].column_type = "varbinary(64)";
  columns[3].collation.clear();
  auto filter_result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), columns, true);
  ASSERT_FALSE(filter_result);
  EXPECT_NE(filter_result.error().message().find("uses binary type 'varbinary(64)'"), std::string::npos);

  // No binary width is reachable by a string filter.
  for (const std::string binary_type : {"binary(16)", "varbinary(64)", "tinyblob", "blob", "mediumblob", "longblob"}) {
    for (const char* filter_type : {"string", "varchar", "text"}) {
      auto config = MakeConfig();
      config.filters[0].type = filter_type;
      columns = MakeColumns();
      columns[3].column_type = binary_type;
      columns[3].collation.clear();
      auto result = DDLSchemaValidator::ValidateMetadata(config, columns, true);
      ASSERT_FALSE(result) << binary_type << " / " << filter_type;
      EXPECT_NE(result.error().message().find("uses binary type"), std::string::npos) << result.error().message();
    }
  }
}

TEST(DDLSchemaValidatorTest, RejectsNonUtf8ConfiguredTextCharsets) {
  for (const std::string collation :
       {"cp932_japanese_ci", "sjis_japanese_ci", "eucjpms_japanese_ci", "latin1_swedish_ci"}) {
    auto columns = MakeColumns();
    columns[1].collation = collation;
    auto result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), columns, true);
    ASSERT_FALSE(result) << collation;
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
    EXPECT_NE(result.error().message().find("unsupported collation '" + collation + "'"), std::string::npos);
    EXPECT_EQ(result.error().context(), "testdb.articles.content");
  }
}

TEST(DDLSchemaValidatorTest, AcceptsUtf8AliasesAndAsciiConfiguredTextCharsets) {
  for (const std::string collation :
       {"utf8mb4_0900_ai_ci", "utf8mb3_general_ci", "utf8_general_ci", "ascii_general_ci"}) {
    auto columns = MakeColumns();
    columns[1].collation = collation;
    columns[3].collation = collation;
    auto result = DDLSchemaValidator::ValidateMetadata(MakeConfig(), columns, true);
    EXPECT_TRUE(result) << collation << ": " << (result ? "" : result.error().message());
  }
}

Connection::Config MakeIntegrationConnectionConfig() {
  Connection::Config config;
  config.host = std::getenv("MYSQL_HOST") == nullptr ? "127.0.0.1" : std::getenv("MYSQL_HOST");
  config.port =
      static_cast<uint16_t>(std::getenv("MYSQL_PORT") == nullptr ? 3306 : std::atoi(std::getenv("MYSQL_PORT")));
  config.user = std::getenv("MYSQL_USER") == nullptr ? "root" : std::getenv("MYSQL_USER");
  config.password = std::getenv("MYSQL_PASSWORD") == nullptr ? "" : std::getenv("MYSQL_PASSWORD");
  config.database = std::getenv("MYSQL_DATABASE") == nullptr ? "test" : std::getenv("MYSQL_DATABASE");
  return config;
}

/// A source whose generated-column query lists only @p remaining after SHOW FULL COLUMNS listed id, content and extra.
mygram::utils::Expected<ConfiguredTableSchema, mygram::utils::Error> CaptureWhileColumnsVanish(
    const std::vector<std::string>& remaining) {
  using Row = std::vector<std::optional<std::string>>;
  const auto shown = [](const char* name, const char* type) {
    return Row{name, type, "utf8mb4_0900_ai_ci", "NO", "", std::nullopt, "", "", ""};
  };
  testing::FakeMysqlServer::Session session;
  std::vector<Row> generation;
  for (const auto& name : remaining) {
    generation.push_back({name, "", ""});
  }
  session.answers = {{"SHOW FULL COLUMNS", {shown("id", "bigint"), shown("content", "text"), shown("extra", "int")}},
                     {"GENERATION_EXPRESSION", generation},
                     {"REFERENTIAL_CONSTRAINTS", {}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}}};
  testing::FakeMysqlServer server({session});

  Connection::Config config;
  config.host = "127.0.0.1";
  config.port = server.port();
  config.user = "test";
  Connection connection(config);
  if (auto connected = connection.Connect(); !connected) {
    return mygram::utils::MakeUnexpected(connected.error());
  }
  config::TableConfig table_config;
  table_config.database = "app";
  table_config.name = "articles";
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  return DDLSchemaValidator::Capture(connection, table_config);
}

TEST(DDLSchemaValidatorTest, AColumnThatIsNotConfiguredMayVanishDuringTheCapture) {
  const auto unchanged = CaptureWhileColumnsVanish({"id", "content", "extra"});
  ASSERT_TRUE(unchanged) << unchanged.error().message();

  const auto dropped = CaptureWhileColumnsVanish({"id", "content"});
  ASSERT_TRUE(dropped) << dropped.error().message();
  EXPECT_EQ(dropped->columns.size(), 2U);

  EXPECT_FALSE(CaptureWhileColumnsVanish({"id", "extra"})) << "a configured column vanished";
}

TEST(DDLSchemaValidatorIntegrationTest, RejectsBinaryConfiguredColumnReportedByMySQL) {
  if (!mygramdb::mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled";
  }
  Connection connection(MakeIntegrationConnectionConfig());
  ASSERT_TRUE(connection.Connect("ddl-encoding-binary-test"));
  ASSERT_TRUE(connection.ExecuteUpdate("DROP TABLE IF EXISTS binary_pk_table"));
  ASSERT_TRUE(connection.ExecuteUpdate(
      "CREATE TABLE binary_pk_table (id BINARY(16) PRIMARY KEY, content TEXT CHARACTER SET utf8mb4 NOT NULL)"));

  config::TableConfig table_config;
  table_config.database = MakeIntegrationConnectionConfig().database;
  table_config.name = "binary_pk_table";
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  auto result = DDLSchemaValidator::Capture(connection, table_config);
  EXPECT_TRUE(connection.ExecuteUpdate("DROP TABLE binary_pk_table"));

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
  EXPECT_NE(result.error().message().find("uses binary type 'binary(16)'"), std::string::npos);
}

TEST(DDLSchemaValidatorIntegrationTest, RejectsCp932ConfiguredColumnReportedByMySQL) {
  if (!mygramdb::mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled";
  }
  Connection connection(MakeIntegrationConnectionConfig());
  ASSERT_TRUE(connection.Connect("ddl-encoding-cp932-test"));
  ASSERT_TRUE(connection.ExecuteUpdate("DROP TABLE IF EXISTS cp932_text_table"));
  ASSERT_TRUE(connection.ExecuteUpdate(
      "CREATE TABLE cp932_text_table (id BIGINT PRIMARY KEY, content TEXT CHARACTER SET cp932 NOT NULL)"));

  config::TableConfig table_config;
  table_config.database = MakeIntegrationConnectionConfig().database;
  table_config.name = "cp932_text_table";
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  auto result = DDLSchemaValidator::Capture(connection, table_config);
  EXPECT_TRUE(connection.ExecuteUpdate("DROP TABLE cp932_text_table"));

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
  EXPECT_NE(result.error().message().find("unsupported collation 'cp932_"), std::string::npos);
}

TEST(DDLSchemaValidatorIntegrationTest, RejectsChildTableWithCascadingForeignKey) {
  if (!mygramdb::mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled";
  }
  Connection connection(MakeIntegrationConnectionConfig());
  ASSERT_TRUE(connection.Connect("ddl-foreign-key-cascade-test"));
  ASSERT_TRUE(connection.ExecuteUpdate("DROP TABLE IF EXISTS fk_cascade_child"));
  ASSERT_TRUE(connection.ExecuteUpdate("DROP TABLE IF EXISTS fk_cascade_parent"));
  ASSERT_TRUE(connection.ExecuteUpdate("CREATE TABLE fk_cascade_parent (id BIGINT PRIMARY KEY) ENGINE=InnoDB"));
  ASSERT_TRUE(connection.ExecuteUpdate(
      "CREATE TABLE fk_cascade_child (id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL, content TEXT, "
      "CONSTRAINT fk_cascade_parent_ref FOREIGN KEY (parent_id) REFERENCES fk_cascade_parent (id) "
      "ON DELETE CASCADE) ENGINE=InnoDB"));

  config::TableConfig table_config;
  table_config.database = MakeIntegrationConnectionConfig().database;
  table_config.name = "fk_cascade_child";
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  auto cascading = DDLSchemaValidator::Capture(connection, table_config);

  ASSERT_TRUE(connection.ExecuteUpdate("ALTER TABLE fk_cascade_child DROP FOREIGN KEY fk_cascade_parent_ref"));
  ASSERT_TRUE(connection.ExecuteUpdate(
      "ALTER TABLE fk_cascade_child ADD CONSTRAINT fk_cascade_parent_ref FOREIGN KEY (parent_id) "
      "REFERENCES fk_cascade_parent (id) ON DELETE RESTRICT ON UPDATE NO ACTION"));
  auto restricted = DDLSchemaValidator::Capture(connection, table_config);
  EXPECT_TRUE(connection.ExecuteUpdate("DROP TABLE fk_cascade_child"));
  EXPECT_TRUE(connection.ExecuteUpdate("DROP TABLE fk_cascade_parent"));

  // MySQL 9.0+ with innodb_native_foreign_keys=OFF writes child row events and accepts the cascade.
  if (!cascading) {
    EXPECT_EQ(cascading.error().code(), mygram::utils::ErrorCode::kMySQLInvalidSchema);
    EXPECT_NE(cascading.error().message().find("fk_cascade_parent_ref"), std::string::npos);
  }
  EXPECT_TRUE(restricted) << restricted.error().message();
}

TEST(DDLSchemaValidatorIntegrationTest, DetectsStoredGeneratedColumnChange) {
  if (!mygramdb::mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled";
  }
  Connection connection(MakeIntegrationConnectionConfig());
  ASSERT_TRUE(connection.Connect("ddl-generated-column-test"));
  ASSERT_TRUE(connection.ExecuteUpdate("DROP TABLE IF EXISTS ddl_generated_column"));
  ASSERT_TRUE(
      connection.ExecuteUpdate("CREATE TABLE ddl_generated_column (id BIGINT PRIMARY KEY, content TEXT, "
                               "slug VARCHAR(64) AS (LEFT(content, 8)) STORED) ENGINE=InnoDB"));

  config::TableConfig table_config;
  table_config.database = MakeIntegrationConnectionConfig().database;
  table_config.name = "ddl_generated_column";
  table_config.primary_key = "id";
  table_config.text_source.column = "slug";
  auto before = DDLSchemaValidator::Capture(connection, table_config);
  ASSERT_TRUE(connection.ExecuteUpdate(
      "ALTER TABLE ddl_generated_column MODIFY slug VARCHAR(64) AS (LEFT(content, 4)) STORED"));
  auto after = DDLSchemaValidator::Capture(connection, table_config);
  EXPECT_TRUE(connection.ExecuteUpdate("DROP TABLE ddl_generated_column"));

  ASSERT_TRUE(before) << before.error().message();
  ASSERT_TRUE(after) << after.error().message();
  auto comparison = DDLSchemaValidator::Compare(*before, *after, table_config);
  ASSERT_FALSE(comparison);
  EXPECT_NE(comparison.error().message().find("'slug' changed"), std::string::npos);
}

TEST(DDLSchemaValidatorIntegrationTest, DroppingTheUniqueKeyOfThePrimaryKeyColumnIsRevalidatedAndFails) {
  if (!mygramdb::mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled";
  }
  Connection connection(MakeIntegrationConnectionConfig());
  ASSERT_TRUE(connection.Connect("ddl-drop-unique-key-test"));
  ASSERT_TRUE(connection.ExecuteUpdate("DROP TABLE IF EXISTS ddl_drop_unique_key"));
  ASSERT_TRUE(connection.ExecuteUpdate(
      "CREATE TABLE ddl_drop_unique_key (id BIGINT NOT NULL, content TEXT, UNIQUE KEY uq_id (id)) ENGINE=InnoDB"));

  config::TableConfig table_config;
  table_config.database = MakeIntegrationConnectionConfig().database;
  table_config.name = "ddl_drop_unique_key";
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  auto before = DDLSchemaValidator::Capture(connection, table_config);

  // The standalone spelling reaches the same post-DDL validation as ALTER TABLE ... DROP INDEX.
  const std::string drop_index = "DROP INDEX uq_id ON ddl_drop_unique_key";
  EXPECT_EQ(FindConfiguredTableDDL(ClassifyQueryEvent(drop_index), table_config.database, table_config),
            DDLType::kAlter);
  ASSERT_TRUE(connection.ExecuteUpdate(drop_index));
  auto after = DDLSchemaValidator::Capture(connection, table_config);
  EXPECT_TRUE(connection.ExecuteUpdate("DROP TABLE ddl_drop_unique_key"));

  ASSERT_TRUE(before) << before.error().message();
  EXPECT_FALSE(after) << "a primary-key column that is no longer unique must fail validation";
}

}  // namespace
}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
