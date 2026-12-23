/**
 * @file config_schema_range_test.cpp
 * @brief The schema refuses values the process could not use after loading them
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <string>

#include "config/config.h"
#include "utils/datetime_converter.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::config {
namespace {

mygram::utils::Expected<Config, mygram::utils::Error> LoadJson(const std::string& mysql_extra,
                                                               const std::string& cache_section) {
  const auto path = std::filesystem::temp_directory_path() / ("schema_range_" + std::to_string(::getpid()) + ".json");
  std::ofstream(path) << R"({"mysql":{"user":"u","database":"d")" << mysql_extra
                      << R"(},"replication":{"enable":false},"cache":)" << cache_section
                      << R"(,"tables":[{"name":"posts","text_source":{"column":"body"}}]})";
  auto loaded = LoadConfig(path.string(), "");
  std::filesystem::remove(path);
  return loaded;
}

}  // namespace

TEST(ConfigSchemaRangeTest, EveryLoadableTimezoneIsAUsableOffset) {
  int accepted = 0;
  for (const char* sign : {"+", "-"}) {
    for (int hour = 0; hour <= 24; ++hour) {
      for (const char* minute : {"00", "59", "60"}) {
        const std::string timezone = sign + std::string(hour < 10 ? "0" : "") + std::to_string(hour) + ":" + minute;
        const bool usable = mygram::utils::TimezoneOffset::Parse(timezone).has_value();
        const auto loaded = LoadJson(R"(,"datetime_timezone":")" + timezone + "\"", "{}");
        EXPECT_EQ(loaded.has_value(), usable) << timezone;
        accepted += loaded.has_value() ? 1 : 0;
      }
    }
  }
  EXPECT_GT(accepted, 0);
}

TEST(ConfigSchemaRangeTest, InvalidationQueueSizeIsBoundedLikeItsSiblings) {
  const auto with_size = [](const std::string& size) {
    return LoadJson("", R"({"invalidation":{"max_queue_size":)" + size + "}}");
  };
  const auto largest = with_size("2147483647");
  ASSERT_TRUE(largest) << largest.error().to_string();
  EXPECT_EQ(largest->cache.invalidation.max_queue_size, 2147483647U);
  for (const char* size : {"2147483648", "18446744073709551615", "1e30"}) {
    EXPECT_FALSE(with_size(size)) << size;
  }
}

}  // namespace mygramdb::config
