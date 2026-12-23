/**
 * @file directory_walk.h
 * @brief Directory iteration that reports a failed step instead of ending quietly
 */

#ifndef MYGRAMDB_UTILS_DIRECTORY_WALK_H_
#define MYGRAMDB_UTILS_DIRECTORY_WALK_H_

#include <system_error>

namespace mygramdb::utils {

/**
 * @brief Visit every entry from an open directory iterator.
 *
 * A failed increment turns the iterator into the end iterator, so its error is
 * visible only after the loop.
 *
 * @return The error of the step that stopped the walk, or an empty code when
 *         every entry was visited.
 */
template <typename Iterator, typename Visitor>
[[nodiscard]] std::error_code VisitDirectoryEntries(Iterator entry, Visitor visit) {
  std::error_code step_error;
  for (const Iterator end; entry != end; entry.increment(step_error)) {
    visit(*entry);
  }
  return step_error;
}

}  // namespace mygramdb::utils

#endif  // MYGRAMDB_UTILS_DIRECTORY_WALK_H_
