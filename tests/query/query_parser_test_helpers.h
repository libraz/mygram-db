/**
 * @file query_parser_test_helpers.h
 * @brief Checks of parsed commands and parse errors shared by the query parser tests
 */

#pragma once

#include <gtest/gtest.h>

#include <string>

#include "query/query_parser.h"

namespace mygramdb::query {

using mygram::utils::ErrorCode;

inline Query ParseOk(const std::string& line) {
  QueryParser parser;
  auto query = parser.Parse(line);
  EXPECT_TRUE(query.has_value()) << line << ": " << (query ? std::string{} : query.error().message());
  return query ? *query : Query{};
}

inline void ExpectParseError(const std::string& line, ErrorCode code, const std::string& message) {
  QueryParser parser;
  auto query = parser.Parse(line);
  ASSERT_FALSE(query.has_value()) << line;
  EXPECT_EQ(query.error().code(), code) << line;
  EXPECT_EQ(query.error().message(), message) << line;
}

}  // namespace mygramdb::query
