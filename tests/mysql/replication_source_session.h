/**
 * @file replication_source_session.h
 * @brief FakeMysqlServer session of a MySQL source that passes every check of a replication start
 */

#pragma once

#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "fake_mysql_server.h"
#include "utils/sql_utils.h"

namespace mygramdb::mysql::testing {

/** Covers any position up to aaaaaaaa-...:1-5, has purged nothing, and never sends an event. */
inline FakeMysqlServer::Session ReplicationSourceSession() {
  using Row = std::vector<std::optional<std::string>>;
  const auto column = [](const char* name, const char* type) {
    return Row{name, type, "utf8mb4_0900_ai_ci", "NO", "", std::nullopt, "", "", ""};
  };
  FakeMysqlServer::Session session;
  session.unanswered = FakeMysqlServer::kBinlogDump;
  session.answers = {{"GTID_SUBSET", {Row{"1", ""}}},
                     {"@@GLOBAL.gtid_mode", {Row{"ON"}}},
                     {"@@GLOBAL.server_uuid", {Row{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}}},
                     {"@@GLOBAL.gtid_executed", {Row{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5"}}},
                     {"INFORMATION_SCHEMA.TABLES", {Row{"1"}}},
                     {"SHOW REPLICA STATUS", {}},
                     {"SHOW FULL COLUMNS", {column("id", "bigint"), column("content", "text")}},
                     {"GENERATION_EXPRESSION", {Row{"id", "", ""}, Row{"content", "", ""}}},
                     {"REFERENTIAL_CONSTRAINTS", {}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}}};
  const std::vector<std::pair<std::string, std::string>> variables = {{"log_bin", "ON"},
                                                                      {"gtid_mode", "ON"},
                                                                      {"binlog_transaction_compression", "OFF"},
                                                                      {"binlog_row_image", "FULL"},
                                                                      {"binlog_format", "ROW"},
                                                                      {"binlog_checksum", "CRC32"},
                                                                      {"binlog_row_value_options", ""},
                                                                      {"binlog_row_metadata", "FULL"}};
  for (const auto& [name, value] : variables) {
    session.answers.push_back({mygramdb::utils::EncodeMySQLStringLiteral(name), {Row{name, value}}});
  }
  return session;
}

}  // namespace mygramdb::mysql::testing
