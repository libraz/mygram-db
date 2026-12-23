/**
 * @file initial_load_reasons.h
 * @brief Readiness reason each initial-load phase must report, written out as the wire text.
 */

#pragma once

#include <array>
#include <string_view>
#include <utility>

#include "server/readiness.h"

namespace mygramdb::testing {

inline constexpr std::array<std::pair<server::InitialLoadPhase, std::string_view>, 5> kInitialLoadPhaseReasons = {{
    {server::InitialLoadPhase::kNotStarted, "Initial data has not been loaded"},
    {server::InitialLoadPhase::kRestoringDump, "Dump restore is in progress"},
    {server::InitialLoadPhase::kInProgress, "Initial load is in progress"},
    {server::InitialLoadPhase::kRetryWait, "Initial load failed and will be retried"},
    {server::InitialLoadPhase::kNeedsOperator, "Initial load failed and needs operator action"},
}};

/// Reason listed for @p phase in kInitialLoadPhaseReasons.
constexpr std::string_view InitialLoadReason(server::InitialLoadPhase phase) {
  for (const auto& [listed, reason] : kInitialLoadPhaseReasons) {
    if (listed == phase) {
      return reason;
    }
  }
  return {};
}

}  // namespace mygramdb::testing
