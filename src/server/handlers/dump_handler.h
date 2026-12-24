/**
 * @file dump_handler.h
 * @brief Handler for dump-related commands (DUMP)
 */

#pragma once

#include <functional>
#include <memory>
#include <string>

#include "server/handlers/command_handler.h"
#include "server/operation_coordinator.h"
#include "storage/dump_format.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::server {

/**
 * @brief Handler for dump-related commands
 *
 * Handles DUMP commands for dump management.
 */
class DumpHandler : public CommandHandler {
 public:
  explicit DumpHandler(HandlerContext& ctx) : CommandHandler(ctx) {}

  std::string Handle(const query::Query& query, ConnectionContext& conn_ctx) override;

 private:
  /**
   * @brief Handle DUMP_SAVE command
   */
  std::string HandleDumpSave(const query::Query& query);

  /**
   * @brief Handle DUMP_LOAD command
   */
  std::string HandleDumpLoad(const query::Query& query);

  /**
   * @brief Handle DUMP_VERIFY command
   */
  std::string HandleDumpVerify(const query::Query& query);

  /**
   * @brief Handle DUMP_INFO command
   */
  std::string HandleDumpInfo(const query::Query& query);

  /**
   * @brief Handle DUMP_STATUS command
   */
  std::string HandleDumpStatus();

  /**
   * @brief Background worker for async DUMP SAVE
   *
   * Owns dump_save_in_progress and the coordinator slot, and frees both as it
   * publishes the outcome. Never throws a std::exception.
   *
   * @param filepath Path to save dump file
   * @param operation_token Coordinator slot, or null when no coordinator is wired
   * @return true if the dump was saved successfully, false otherwise
   */
  bool DumpSaveWorker(const std::string& filepath, const std::shared_ptr<OperationCoordinator::Token>& operation_token);

  /**
   * @brief Record a failed manual save in the log, DUMP STATUS and the failure counter
   * @param free_slots Frees the save's slots; see DumpProgress::Complete()
   */
  void PublishSaveFailure(const std::string& filepath, const std::string& gtid, const mygram::utils::Error& error,
                          const std::function<void()>& free_slots);

  /**
   * @brief Publish a finished operation in DUMP STATUS and free its slots
   * @param failure Error text, or null when the operation succeeded
   */
  void PublishOutcome(const std::string& filepath, const std::string* failure, const std::function<void()>& free_slots);

  /**
   * @brief Pause replication, write the dump and resume replication
   * @param filepath Path to save dump file
   * @param[out] gtid Position the dump is anchored at
   */
  mygram::utils::Expected<void, mygram::utils::Error> WriteSaveDump(const std::string& filepath, std::string& gtid);

  /**
   * @brief Replace the live tables with the dump's and resume replication
   * @param filepath Path of the dump to load
   * @param[out] gtid Position recorded in the dump
   * @param[out] integrity_error Detail of an integrity failure
   * @param[out] installed Set once the tables hold the dump, also when the call then fails to resume replication
   */
  mygram::utils::Expected<void, mygram::utils::Error> InstallDump(const std::string& filepath, std::string& gtid,
                                                                  storage::dump_format::IntegrityError& integrity_error,
                                                                  bool& installed);
};

}  // namespace mygramdb::server
