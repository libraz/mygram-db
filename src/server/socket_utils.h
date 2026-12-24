/**
 * @file socket_utils.h
 * @brief Socket option, accept error and descriptor table helpers shared by the listeners.
 *
 * The acceptor sets a dozen-plus socket options on the listening socket and on
 * each accepted client fd. This helper keeps the per-call boilerplate
 * (setsockopt + errno snapshot + StructuredLog warning) in one place so that:
 *   - the warning event name (`setsockopt_failed`) and field shape stay
 *     consistent across call sites, and
 *   - adding a new tunable (e.g. SO_LINGER) is a one-line change.
 */

#pragma once

#include <sys/socket.h>

#include <string_view>

namespace mygramdb::server::socket_utils {

/**
 * @brief Tries to set a socket option, logging a structured warning on failure.
 *
 * This helper centralizes the per-option boilerplate (setsockopt() call,
 * errno preservation, structured warning emission) shared by every
 * call site in connection_acceptor.cpp. For optional
 * tunings (TCP_KEEPALIVE_*, SO_RCVBUF, etc.) failure is non-fatal — the
 * socket continues to operate with the kernel's default value.
 *
 * @param fd      Open socket file descriptor.
 * @param level   Socket option level (e.g. SOL_SOCKET, IPPROTO_TCP).
 * @param optname Option name (e.g. SO_KEEPALIVE).
 * @param val     Pointer to the option value.
 * @param len     Length of the option value.
 * @param label   Human-readable identifier for the option, included in the
 *                warning event (e.g. "SO_KEEPALIVE", "TCP_NODELAY").
 * @return true on success, false on failure.
 */
bool TrySetSockOpt(int fd, int level, int optname, const void* val, socklen_t len, std::string_view label);

/**
 * @brief Convenience overload for int-valued options.
 *
 * The most common shape: an int flag like 0/1 or a buffer-size value.
 */
bool TrySetSockOpt(int fd, int level, int optname, int val, std::string_view label);

/**
 * @brief Whether a failed accept(2) should wait before the next attempt.
 *
 * True for descriptor and kernel-memory exhaustion. Linux keeps the pending
 * connection queued, so an immediate retry fails again at once; macOS closes it.
 */
bool AcceptErrorNeedsBackoff(int error_number);

/**
 * @brief Prepares the process for `max_connections` descriptors on one listener.
 *
 * Call it before listening. Logs `open_file_limit_too_low` when the soft
 * RLIMIT_NOFILE is too small, then calls GrowDescriptorTable().
 *
 * @param max_connections Connection limit of the listener.
 * @param setting         Configuration key of that limit, named in the warning.
 */
void ReserveDescriptors(int max_connections, std::string_view setting);

/**
 * @brief Grows the Linux descriptor table for `max_connections` clients, up to the soft RLIMIT_NOFILE.
 *
 * Free only before the process has a second thread: one more thread is enough
 * to make the growth wait for the kernel, up to seconds on a busy host. Does
 * nothing when the table is large enough and on other systems.
 *
 * @param max_connections Connection limits of all listeners together.
 */
void GrowDescriptorTable(int max_connections);

}  // namespace mygramdb::server::socket_utils
