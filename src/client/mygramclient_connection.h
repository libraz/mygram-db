/**
 * @file mygramclient_connection.h
 * @brief The connection of a client: one request and its whole reply at a time; not installed
 */

#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "client/mygramclient.h"
#include "utils/error.h"
#include "utils/expected.h"

// Hidden: the shared library must not export these.
#pragma GCC visibility push(hidden)

namespace mygramdb::client::internal {

/**
 * @brief Socket, receive buffer and per-connection state behind one lock
 *
 * Any exit without a whole reply closes the socket.
 */
class ClientConnection {
 public:
  /// Zero values in @p config are replaced by their defaults.
  explicit ClientConnection(ClientConfig config);
  ~ClientConnection();

  ClientConnection(const ClientConnection&) = delete;
  ClientConnection& operator=(const ClientConnection&) = delete;
  ClientConnection(ClientConnection&&) = delete;
  ClientConnection& operator=(ClientConnection&&) = delete;

  mygram::utils::Expected<void, mygram::utils::Error> Connect();
  void Disconnect();
  [[nodiscard]] bool IsConnected() const;
  mygram::utils::Expected<std::string, mygram::utils::Error> SendCommand(const std::string& command) const;

  /// The configuration in effect, defaults filled in.
  [[nodiscard]] const ClientConfig& config() const { return config_; }

 private:
  [[nodiscard]] uint32_t TimeoutForCommand(std::string_view command) const;
  void DisconnectSocket() const;

  ClientConfig config_;
  // Shared by serialized SendCommand calls. Allocate on first use after
  // connecting so clients that never send a request do not retain this buffer.
  mutable std::vector<char> recv_buffer_;
  mutable int sock_{-1};
  // Mirrors the server's per-connection DEBUG ON/OFF flag (spec/tcp-commands.md
  // §10.7) so SendCommand knows a SEARCH/COUNT reply will carry a trailing
  // debug block before any bytes of it have arrived. Guarded by command_mutex_:
  // set from the DEBUG reply inside SendCommand, cleared in DisconnectSocket.
  mutable bool debug_mode_{false};
  // Serializes the entire connection lifecycle and each request/response.
  // Disconnect() waits for an in-flight command instead of closing a descriptor
  // that the command still owns, eliminating both the data race and fd-reuse
  // window.
  mutable std::mutex command_mutex_;
};

}  // namespace mygramdb::client::internal

#pragma GCC visibility pop
