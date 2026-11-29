/**
 * @file comparison_utils_test.cpp
 * @brief Unit tests for comparison utility functions
 */

#include "utils/comparison_utils.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <string>

using namespace mygramdb::utils;

// ---------------------------------------------------------------------------
// CompareValues<int64_t> tests
// ---------------------------------------------------------------------------

TEST(CompareValuesInt64Test, EqualOperator) {
  EXPECT_TRUE(CompareValues<int64_t>(42, 42, "="));
  EXPECT_FALSE(CompareValues<int64_t>(42, 43, "="));
}

TEST(CompareValuesInt64Test, NotEqualOperator) {
  EXPECT_TRUE(CompareValues<int64_t>(42, 43, "!="));
  EXPECT_FALSE(CompareValues<int64_t>(42, 42, "!="));
}

TEST(CompareValuesInt64Test, LessThanOperator) {
  EXPECT_TRUE(CompareValues<int64_t>(1, 2, "<"));
  EXPECT_FALSE(CompareValues<int64_t>(2, 2, "<"));
  EXPECT_FALSE(CompareValues<int64_t>(3, 2, "<"));
}

TEST(CompareValuesInt64Test, GreaterThanOperator) {
  EXPECT_TRUE(CompareValues<int64_t>(3, 2, ">"));
  EXPECT_FALSE(CompareValues<int64_t>(2, 2, ">"));
  EXPECT_FALSE(CompareValues<int64_t>(1, 2, ">"));
}

TEST(CompareValuesInt64Test, LessOrEqualOperator) {
  EXPECT_TRUE(CompareValues<int64_t>(1, 2, "<="));
  EXPECT_TRUE(CompareValues<int64_t>(2, 2, "<="));
  EXPECT_FALSE(CompareValues<int64_t>(3, 2, "<="));
}

TEST(CompareValuesInt64Test, GreaterOrEqualOperator) {
  EXPECT_TRUE(CompareValues<int64_t>(3, 2, ">="));
  EXPECT_TRUE(CompareValues<int64_t>(2, 2, ">="));
  EXPECT_FALSE(CompareValues<int64_t>(1, 2, ">="));
}

TEST(CompareValuesInt64Test, UnknownOperatorReturnsFalse) {
  EXPECT_FALSE(CompareValues<int64_t>(1, 1, "=="));
  EXPECT_FALSE(CompareValues<int64_t>(1, 1, "<>"));
  EXPECT_FALSE(CompareValues<int64_t>(1, 1, ""));
  EXPECT_FALSE(CompareValues<int64_t>(1, 1, "LIKE"));
}

TEST(CompareValuesInt64Test, BoundaryValues) {
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();

  EXPECT_TRUE(CompareValues<int64_t>(kMin, kMin, "="));
  EXPECT_TRUE(CompareValues<int64_t>(kMax, kMax, "="));
  EXPECT_TRUE(CompareValues<int64_t>(kMin, kMax, "<"));
  EXPECT_TRUE(CompareValues<int64_t>(kMax, kMin, ">"));
  EXPECT_TRUE(CompareValues<int64_t>(kMin, kMax, "!="));
  EXPECT_TRUE(CompareValues<int64_t>(kMin, kMin, "<="));
  EXPECT_TRUE(CompareValues<int64_t>(kMax, kMax, ">="));
}

TEST(CompareValuesInt64Test, EqualValuesAllOperators) {
  constexpr int64_t kVal = 100;
  EXPECT_TRUE(CompareValues<int64_t>(kVal, kVal, "="));
  EXPECT_FALSE(CompareValues<int64_t>(kVal, kVal, "!="));
  EXPECT_FALSE(CompareValues<int64_t>(kVal, kVal, "<"));
  EXPECT_FALSE(CompareValues<int64_t>(kVal, kVal, ">"));
  EXPECT_TRUE(CompareValues<int64_t>(kVal, kVal, "<="));
  EXPECT_TRUE(CompareValues<int64_t>(kVal, kVal, ">="));
}

// ---------------------------------------------------------------------------
// CompareValues<std::string> tests
// ---------------------------------------------------------------------------

TEST(CompareValuesStringTest, EqualOperator) {
  EXPECT_TRUE(CompareValues<std::string>("abc", "abc", "="));
  EXPECT_FALSE(CompareValues<std::string>("abc", "def", "="));
}

TEST(CompareValuesStringTest, NotEqualOperator) {
  EXPECT_TRUE(CompareValues<std::string>("abc", "def", "!="));
  EXPECT_FALSE(CompareValues<std::string>("abc", "abc", "!="));
}

TEST(CompareValuesStringTest, LessThanOperator) {
  EXPECT_TRUE(CompareValues<std::string>("abc", "def", "<"));
  EXPECT_FALSE(CompareValues<std::string>("def", "abc", "<"));
  EXPECT_FALSE(CompareValues<std::string>("abc", "abc", "<"));
}

TEST(CompareValuesStringTest, GreaterThanOperator) {
  EXPECT_TRUE(CompareValues<std::string>("def", "abc", ">"));
  EXPECT_FALSE(CompareValues<std::string>("abc", "def", ">"));
  EXPECT_FALSE(CompareValues<std::string>("abc", "abc", ">"));
}

TEST(CompareValuesStringTest, LessOrEqualOperator) {
  EXPECT_TRUE(CompareValues<std::string>("abc", "def", "<="));
  EXPECT_TRUE(CompareValues<std::string>("abc", "abc", "<="));
  EXPECT_FALSE(CompareValues<std::string>("def", "abc", "<="));
}

TEST(CompareValuesStringTest, GreaterOrEqualOperator) {
  EXPECT_TRUE(CompareValues<std::string>("def", "abc", ">="));
  EXPECT_TRUE(CompareValues<std::string>("abc", "abc", ">="));
  EXPECT_FALSE(CompareValues<std::string>("abc", "def", ">="));
}

TEST(CompareValuesStringTest, UnknownOperatorReturnsFalse) {
  EXPECT_FALSE(CompareValues<std::string>("abc", "abc", "=="));
  EXPECT_FALSE(CompareValues<std::string>("abc", "abc", ""));
}

TEST(CompareValuesStringTest, EmptyStrings) {
  EXPECT_TRUE(CompareValues<std::string>("", "", "="));
  EXPECT_FALSE(CompareValues<std::string>("", "", "!="));
  EXPECT_TRUE(CompareValues<std::string>("", "a", "<"));
  EXPECT_TRUE(CompareValues<std::string>("a", "", ">"));
}
