#pragma once

#include <atomic>
#include <string>
#include <utility>

#include "server/server_types.h"

namespace mygramdb::testing {

/**
 * Builds a HandlerContext from the members that have no default. Every other
 * member keeps its default; a test assigns the ones it needs on the result.
 */
inline server::HandlerContext MakeHandlerContext(server::ServerStats& stats, const config::Config* full_config,
                                                 std::string dump_dir, std::atomic<bool>& dump_load_in_progress,
                                                 std::atomic<bool>& dump_save_in_progress,
                                                 std::atomic<bool>& optimization_in_progress,
                                                 std::atomic<bool>& replication_paused_for_dump) {
  return server::HandlerContext{/*table_catalog=*/nullptr,
                                stats,
                                full_config,
                                std::move(dump_dir),
                                dump_load_in_progress,
                                dump_save_in_progress,
                                optimization_in_progress,
                                replication_paused_for_dump};
}

}  // namespace mygramdb::testing
