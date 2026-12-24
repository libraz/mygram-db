/**
 * @file statistics_service.cpp
 * @brief Implementation of StatisticsService
 */

#include "server/statistics_service.h"

namespace mygramdb::server {

void StatisticsService::UpdateServerStatistics(ServerStats& stats, const AggregatedMetrics& metrics) {
  // Update memory usage statistics
  stats.UpdateMemoryUsage(metrics.total_memory);
}

std::optional<double> StatisticsService::MemoryFragmentationRatio(const AggregatedMetrics& metrics,
                                                                  size_t peak_memory) {
  if (metrics.total_memory == 0) {
    return std::nullopt;
  }
  return peak_memory > 0 ? static_cast<double>(peak_memory) / static_cast<double>(metrics.total_memory) : 1.0;
}

std::string_view StatisticsService::OptimizationStatus(const AggregatedMetrics& metrics) {
  return metrics.any_table_optimizing ? "in_progress" : "idle";
}

}  // namespace mygramdb::server
