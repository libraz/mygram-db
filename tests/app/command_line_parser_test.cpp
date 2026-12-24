/**
 * @file command_line_parser_test.cpp
 * @brief Unit tests for CommandLineParser class
 *
 * Tests command-line argument parsing including flags, options, and error cases.
 */

#include "app/command_line_parser.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

using namespace mygramdb::app;

namespace {

/**
 * @brief Helper class to build argc/argv for testing
 */
class ArgvBuilder {
 public:
  explicit ArgvBuilder(const std::string& program_name = "mygramdb") { args_.push_back(program_name); }

  ArgvBuilder& Add(const std::string& arg) {
    args_.push_back(arg);
    return *this;
  }

  int argc() const { return static_cast<int>(args_.size()); }

  // Returns pointer to array of char* (valid as long as ArgvBuilder exists)
  char** argv() {
    ptrs_.clear();
    ptrs_.reserve(args_.size());
    for (auto& arg : args_) {
      ptrs_.push_back(arg.data());
    }
    return ptrs_.data();
  }

 private:
  std::vector<std::string> args_;
  std::vector<char*> ptrs_;
};

}  // namespace

class CommandLineParserTest : public ::testing::Test {};

// ===========================================================================
// Help and version flags
// ===========================================================================

TEST_F(CommandLineParserTest, ShortHelpFlag) {
  ArgvBuilder builder;
  builder.Add("-h");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->show_help);
  EXPECT_FALSE(result->show_version);
}

TEST_F(CommandLineParserTest, LongHelpFlag) {
  ArgvBuilder builder;
  builder.Add("--help");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->show_help);
}

TEST_F(CommandLineParserTest, ShortVersionFlag) {
  ArgvBuilder builder;
  builder.Add("-v");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->show_version);
  EXPECT_FALSE(result->show_help);
}

TEST_F(CommandLineParserTest, LongVersionFlag) {
  ArgvBuilder builder;
  builder.Add("--version");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->show_version);
}

TEST_F(CommandLineParserTest, HelpFlagIgnoresOtherArgs) {
  // Help flag should cause early return, ignoring other arguments
  ArgvBuilder builder;
  builder.Add("--help").Add("--config").Add("file.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->show_help);
  // Config file should NOT be parsed when help flag is present
  EXPECT_TRUE(result->config_file.empty());
}

TEST_F(CommandLineParserTest, HelpDocumentsDaemonStartupFailureConstraint) {
  testing::internal::CaptureStdout();
  CommandLineParser::PrintHelp("mygramdb");
  const std::string output = testing::internal::GetCapturedStdout();

  EXPECT_NE(output.find("The launcher exits after daemonization succeeds"), std::string::npos);
  EXPECT_NE(output.find("later startup failures"), std::string::npos);
  EXPECT_NE(output.find("configured log file"), std::string::npos);
}

// ===========================================================================
// Config file options
// ===========================================================================

TEST_F(CommandLineParserTest, ShortConfigOption) {
  ArgvBuilder builder;
  builder.Add("-c").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "config.yaml");
}

TEST_F(CommandLineParserTest, LongConfigOption) {
  ArgvBuilder builder;
  builder.Add("--config").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "config.yaml");
}

TEST_F(CommandLineParserTest, PositionalConfigFile) {
  // Backward compatibility: config file without -c flag
  ArgvBuilder builder;
  builder.Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "config.yaml");
}

TEST_F(CommandLineParserTest, ConfigOptionMissingValue) {
  ArgvBuilder builder;
  builder.Add("-c");  // No file path provided

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("requires"), std::string::npos);
}

TEST_F(CommandLineParserTest, LongConfigOptionMissingValue) {
  ArgvBuilder builder;
  builder.Add("--config");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
}

// ===========================================================================
// Daemon mode
// ===========================================================================

TEST_F(CommandLineParserTest, ShortDaemonFlag) {
  ArgvBuilder builder;
  builder.Add("-d").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->daemon_mode);
}

TEST_F(CommandLineParserTest, LongDaemonFlag) {
  ArgvBuilder builder;
  builder.Add("--daemon").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->daemon_mode);
}

// ===========================================================================
// Config test mode
// ===========================================================================

TEST_F(CommandLineParserTest, ShortConfigTestFlag) {
  ArgvBuilder builder;
  builder.Add("-t").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->config_test_mode);
}

TEST_F(CommandLineParserTest, LongConfigTestFlag) {
  ArgvBuilder builder;
  builder.Add("--config-test").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->config_test_mode);
}

// ===========================================================================
// Schema file option
// ===========================================================================

TEST_F(CommandLineParserTest, ShortSchemaOption) {
  ArgvBuilder builder;
  builder.Add("-s").Add("schema.json").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->schema_file, "schema.json");
  EXPECT_EQ(result->config_file, "config.yaml");
}

TEST_F(CommandLineParserTest, LongSchemaOption) {
  ArgvBuilder builder;
  builder.Add("--schema").Add("schema.json").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->schema_file, "schema.json");
}

TEST_F(CommandLineParserTest, SchemaOptionMissingValue) {
  ArgvBuilder builder;
  builder.Add("-s");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("requires"), std::string::npos);
}

// ===========================================================================
// Combined options
// ===========================================================================

TEST_F(CommandLineParserTest, AllOptionsShortForm) {
  ArgvBuilder builder;
  builder.Add("-c").Add("config.yaml").Add("-d").Add("-t").Add("-s").Add("schema.json");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "config.yaml");
  EXPECT_EQ(result->schema_file, "schema.json");
  EXPECT_TRUE(result->daemon_mode);
  EXPECT_TRUE(result->config_test_mode);
}

TEST_F(CommandLineParserTest, AllOptionsLongForm) {
  ArgvBuilder builder;
  builder.Add("--config").Add("config.yaml").Add("--daemon").Add("--config-test").Add("--schema").Add("schema.json");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "config.yaml");
  EXPECT_EQ(result->schema_file, "schema.json");
  EXPECT_TRUE(result->daemon_mode);
  EXPECT_TRUE(result->config_test_mode);
}

TEST_F(CommandLineParserTest, MixedShortAndLongOptions) {
  ArgvBuilder builder;
  builder.Add("-c").Add("config.yaml").Add("--daemon").Add("-t");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "config.yaml");
  EXPECT_TRUE(result->daemon_mode);
  EXPECT_TRUE(result->config_test_mode);
}

// ===========================================================================
// Error cases
// ===========================================================================

TEST_F(CommandLineParserTest, NoArguments) {
  ArgvBuilder builder;
  // Only program name, no other arguments

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("No arguments"), std::string::npos);
}

TEST_F(CommandLineParserTest, UnknownShortOption) {
  ArgvBuilder builder;
  builder.Add("-x").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Unknown option"), std::string::npos);
  EXPECT_NE(result.error().message().find("-x"), std::string::npos);
}

TEST_F(CommandLineParserTest, UnknownLongOption) {
  ArgvBuilder builder;
  builder.Add("--unknown").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Unknown option"), std::string::npos);
  EXPECT_NE(result.error().message().find("--unknown"), std::string::npos);
}

TEST_F(CommandLineParserTest, DuplicatePositionalArgument) {
  // Two positional config files
  ArgvBuilder builder;
  builder.Add("config1.yaml").Add("config2.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Unexpected positional"), std::string::npos);
}

TEST_F(CommandLineParserTest, PositionalConfigAlongsideConfigOptionIsRefusedInEitherOrder) {
  for (const char* option : {"-c", "--config"}) {
    SCOPED_TRACE(option);
    ArgvBuilder option_first;
    option_first.Add(option).Add("a.yaml").Add("b.yaml");
    auto option_first_result = CommandLineParser::Parse(option_first.argc(), option_first.argv());
    ASSERT_FALSE(option_first_result.has_value());

    ArgvBuilder positional_first;
    positional_first.Add("b.yaml").Add(option).Add("a.yaml");
    auto positional_first_result = CommandLineParser::Parse(positional_first.argc(), positional_first.argv());
    ASSERT_FALSE(positional_first_result.has_value());

    EXPECT_EQ(positional_first_result.error().message(), option_first_result.error().message());
    EXPECT_NE(positional_first_result.error().message().find("b.yaml"), std::string::npos);
  }
}

TEST_F(CommandLineParserTest, MissingConfigFile) {
  // Only daemon flag, no config file
  ArgvBuilder builder;
  builder.Add("-d");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Configuration file"), std::string::npos);
}

TEST_F(CommandLineParserTest, InvalidArgcZero) {
  // argc < 1 is invalid
  char* empty_argv[] = {nullptr};

  auto result = CommandLineParser::Parse(0, empty_argv);

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("argc"), std::string::npos);
}

// ===========================================================================
// Edge cases
// ===========================================================================

TEST_F(CommandLineParserTest, ConfigFileWithSpaces) {
  ArgvBuilder builder;
  builder.Add("-c").Add("path with spaces/config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "path with spaces/config.yaml");
}

TEST_F(CommandLineParserTest, ConfigFileWithDash) {
  // File name starting with dash could be confused with option
  ArgvBuilder builder;
  builder.Add("-c").Add("-config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "-config.yaml");
}

TEST_F(CommandLineParserTest, EmptyPathIsRefusedLikeAMissingOne) {
  for (const char* option : {"-c", "--config", "-s", "--schema"}) {
    // Followed by a usable file, so only the empty value can be the fault.
    ArgvBuilder builder;
    builder.Add(option).Add("").Add("config.yaml");

    auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

    ASSERT_FALSE(result.has_value()) << option;
    EXPECT_NE(result.error().message().find("requires a file path argument"), std::string::npos)
        << option << ": " << result.error().message();
  }
}

TEST_F(CommandLineParserTest, LastPathWinsWhenAnOptionIsRepeated) {
  ArgvBuilder builder;
  builder.Add("-c")
      .Add("packaged.yaml")
      .Add("-s")
      .Add("a.json")
      .Add("--config")
      .Add("mine.yaml")
      .Add("--schema")
      .Add("b.json");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  EXPECT_EQ(result->config_file, "mine.yaml");
  EXPECT_EQ(result->schema_file, "b.json");
}

TEST_F(CommandLineParserTest, OptionsOrderDoesNotMatter) {
  // Config at the end
  ArgvBuilder builder1;
  builder1.Add("-d").Add("-t").Add("-c").Add("config.yaml");

  auto result1 = CommandLineParser::Parse(builder1.argc(), builder1.argv());
  ASSERT_TRUE(result1.has_value());
  EXPECT_EQ(result1->config_file, "config.yaml");
  EXPECT_TRUE(result1->daemon_mode);
  EXPECT_TRUE(result1->config_test_mode);

  // Config at the beginning
  ArgvBuilder builder2;
  builder2.Add("-c").Add("config.yaml").Add("-d").Add("-t");

  auto result2 = CommandLineParser::Parse(builder2.argc(), builder2.argv());
  ASSERT_TRUE(result2.has_value());
  EXPECT_EQ(result2->config_file, "config.yaml");
  EXPECT_TRUE(result2->daemon_mode);
  EXPECT_TRUE(result2->config_test_mode);
}

TEST_F(CommandLineParserTest, PositionalConfigWithFlags) {
  // Positional config file mixed with flags
  ArgvBuilder builder;
  builder.Add("-d").Add("config.yaml").Add("-t");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->config_file, "config.yaml");
  EXPECT_TRUE(result->daemon_mode);
  EXPECT_TRUE(result->config_test_mode);
}

// ===========================================================================
// --check-source
// ===========================================================================

class CheckSourceFlag : public ::testing::Test {};

TEST_F(CheckSourceFlag, ImpliesTheConfigurationTest) {
  ArgvBuilder builder;
  builder.Add("--check-source").Add("-c").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  EXPECT_TRUE(result->check_source_mode);
  EXPECT_TRUE(result->config_test_mode);
  EXPECT_EQ(result->config_file, "config.yaml");
}

TEST_F(CheckSourceFlag, AbsentByDefaultAndUnderConfigTest) {
  ArgvBuilder plain;
  plain.Add("config.yaml");
  auto plain_result = CommandLineParser::Parse(plain.argc(), plain.argv());
  ASSERT_TRUE(plain_result.has_value());
  EXPECT_FALSE(plain_result->check_source_mode);

  ArgvBuilder config_test;
  config_test.Add("-t").Add("config.yaml");
  auto config_test_result = CommandLineParser::Parse(config_test.argc(), config_test.argv());
  ASSERT_TRUE(config_test_result.has_value());
  EXPECT_FALSE(config_test_result->check_source_mode);
}

TEST_F(CheckSourceFlag, RepeatingOrCombiningWithConfigTestIsIdempotent) {
  for (const std::vector<std::string>& extra :
       {std::vector<std::string>{"--check-source", "--check-source"}, std::vector<std::string>{"-t", "--check-source"},
        std::vector<std::string>{"--check-source", "--config-test"}}) {
    ArgvBuilder builder;
    for (const auto& arg : extra) {
      builder.Add(arg);
    }
    builder.Add("config.yaml");

    auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

    ASSERT_TRUE(result.has_value()) << result.error().to_string();
    EXPECT_TRUE(result->check_source_mode);
    EXPECT_TRUE(result->config_test_mode);
  }
}

TEST_F(CheckSourceFlag, TakesNoValue) {
  for (const std::string& spelling :
       {std::string("--check-source="), std::string("--check-source=true"), std::string("--check-sources")}) {
    ArgvBuilder builder;
    builder.Add(spelling).Add("config.yaml");

    auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

    ASSERT_FALSE(result.has_value()) << spelling;
    EXPECT_NE(result.error().message().find("Unknown option"), std::string::npos) << result.error().message();
  }

  ArgvBuilder separate;
  separate.Add("-c").Add("config.yaml").Add("--check-source").Add("0");
  auto separate_result = CommandLineParser::Parse(separate.argc(), separate.argv());
  ASSERT_FALSE(separate_result.has_value());
  EXPECT_NE(separate_result.error().message().find("Unexpected positional argument"), std::string::npos)
      << separate_result.error().message();

  // Without -c the following word is the configuration file path.
  ArgvBuilder as_path;
  as_path.Add("--check-source").Add("0");
  auto as_path_result = CommandLineParser::Parse(as_path.argc(), as_path.argv());
  ASSERT_TRUE(as_path_result.has_value());
  EXPECT_EQ(as_path_result->config_file, "0");
}

TEST_F(CheckSourceFlag, StillRequiresAConfigurationFile) {
  ArgvBuilder builder;
  builder.Add("--check-source");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_FALSE(result.has_value());
}

// Both flags parse; the check runs and exits before daemonizing.
TEST_F(CheckSourceFlag, CombinesWithDaemon) {
  ArgvBuilder builder;
  builder.Add("-d").Add("--check-source").Add("config.yaml");

  auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  EXPECT_TRUE(result->daemon_mode);
  EXPECT_TRUE(result->check_source_mode);
  EXPECT_TRUE(result->config_test_mode);
}

TEST_F(CheckSourceFlag, HelpVersionAndSurfaceWin) {
  for (const std::string& early : {std::string("-h"), std::string("-v"), std::string("--print-surface")}) {
    ArgvBuilder builder;
    builder.Add("--check-source").Add(early).Add("config.yaml");

    auto result = CommandLineParser::Parse(builder.argc(), builder.argv());

    ASSERT_TRUE(result.has_value()) << early;
    EXPECT_FALSE(result->check_source_mode) << early;
    EXPECT_TRUE(result->show_help || result->show_version || result->show_surface) << early;
  }
}
