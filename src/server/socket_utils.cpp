#include "server/socket_utils.h"

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstring>

#include "server/log_field_names.h"
#include "utils/structured_log.h"

namespace mygramdb::server::socket_utils {

namespace {
/// Descriptors besides client connections: listeners, MySQL, epoll, logs and dump files.
constexpr rlim_t kNonClientDescriptors = 256;

/// Descriptors the process needs to serve `max_connections` clients.
rlim_t RequiredDescriptors(int max_connections) {
  return static_cast<rlim_t>(max_connections) + kNonClientDescriptors;
}
}  // namespace

bool TrySetSockOpt(int fd, int level, int optname, const void* val, socklen_t len, std::string_view label) {
  if (::setsockopt(fd, level, optname, val, len) >= 0) {
    return true;
  }
  // Snapshot errno *before* StructuredLog construction; any allocation in the
  // logger could otherwise scribble over errno.
  const int saved_errno = errno;
  mygram::utils::StructuredLog()
      .Event("setsockopt_failed")
      .Field("option", label)
      .Field(log_fields::kFieldFd, static_cast<int64_t>(fd))
      .Field(log_fields::kFieldError, std::strerror(saved_errno))
      .Warn();
  return false;
}

bool TrySetSockOpt(int fd, int level, int optname, int val, std::string_view label) {
  return TrySetSockOpt(fd, level, optname, &val, sizeof(val), label);
}

bool AcceptErrorNeedsBackoff(int error_number) {
  switch (error_number) {
    case EMFILE:
    case ENFILE:
    case ENOBUFS:
    case ENOMEM:
      return true;
    default:
      return false;
  }
}

void ReserveDescriptors(int max_connections, std::string_view setting) {
  struct rlimit limit {};
  if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
    return;
  }
  const rlim_t required = RequiredDescriptors(max_connections);
  if (limit.rlim_cur < required) {
    mygram::utils::StructuredLog()
        .Event("open_file_limit_too_low")
        .Field("setting", setting)
        .Field("max_connections", static_cast<uint64_t>(max_connections))
        .Field("required", static_cast<uint64_t>(required))
        .Field("open_file_limit", static_cast<uint64_t>(limit.rlim_cur))
        .Warn();
  }
  GrowDescriptorTable(max_connections);
}

void GrowDescriptorTable([[maybe_unused]] int max_connections) {
#ifdef __linux__
  struct rlimit limit {};
  if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
    return;
  }
  // A failure only means that the table grows on demand.
  const int source = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
  if (source < 0) {
    return;
  }
  const rlim_t slots = std::min(RequiredDescriptors(max_connections), limit.rlim_cur);
  const int highest = ::fcntl(source, F_DUPFD_CLOEXEC, static_cast<int>(slots) - 1);
  if (highest >= 0) {
    ::close(highest);
  }
  ::close(source);
#endif
}

}  // namespace mygramdb::server::socket_utils
