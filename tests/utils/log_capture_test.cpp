/**
 * @file log_capture_test.cpp
 * @brief Tests for the default-logger swap used by tests that inspect log output
 */

#include "support/log_capture.h"

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include <memory>
#include <utility>

using mygramdb::testing::LogCapture;
using mygramdb::testing::ScopedDefaultLogger;

TEST(LogCaptureTest, CapturesMessagesWithoutPrefix) {
  LogCapture capture;
  spdlog::info("first");
  spdlog::debug("second");
  EXPECT_EQ(capture.Text(), "first\nsecond\n");
}

TEST(LogCaptureTest, IgnoresMessagesBelowTheRequestedLevel) {
  LogCapture capture(spdlog::level::warn);
  spdlog::info("quiet");
  spdlog::warn("loud");
  EXPECT_EQ(capture.Text(), "loud\n");
}

TEST(LogCaptureTest, RestoresThePreviousDefaultLoggerAndItsLevel) {
  const auto previous = spdlog::default_logger();
  const auto previous_level = previous->level();
  {
    LogCapture capture;
    ASSERT_NE(spdlog::default_logger(), previous);
    spdlog::set_level(spdlog::level::critical);
  }
  EXPECT_EQ(spdlog::default_logger(), previous);
  EXPECT_EQ(previous->level(), previous_level);
}

TEST(LogCaptureTest, RegistryDoesNotKeepTheLoggerAfterTheScope) {
  auto logger = std::make_shared<spdlog::logger>("scoped_default_logger_test");
  const std::weak_ptr<spdlog::logger> observer = logger;
  {
    ScopedDefaultLogger scope(std::move(logger));
    ASSERT_NE(spdlog::get("scoped_default_logger_test"), nullptr);
  }
  EXPECT_EQ(spdlog::get("scoped_default_logger_test"), nullptr);
  EXPECT_TRUE(observer.expired());

  { LogCapture capture; }
  EXPECT_EQ(spdlog::get(LogCapture::kLoggerName), nullptr);
}

TEST(LogCaptureTest, NestedCaptureReturnsToTheOuterOne) {
  LogCapture outer;
  {
    LogCapture inner;
    spdlog::info("inner");
    EXPECT_EQ(inner.Text(), "inner\n");
  }
  spdlog::info("outer");
  EXPECT_EQ(outer.Text(), "outer\n");
}
