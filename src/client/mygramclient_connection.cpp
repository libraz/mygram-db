/**
 * @file mygramclient_connection.cpp
 * @brief Connecting, sending one request and receiving its whole reply
 */

#include "client/mygramclient_connection.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

// macOS-specific: Define SO_NOSIGPIPE if not already defined (include order issues)
#if defined(__APPLE__) && !defined(SO_NOSIGPIPE)
// Macro required: system constant for setsockopt, cannot use constexpr
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define SO_NOSIGPIPE 0x1022
#endif

#include <chrono>
#include <cstring>
#include <limits>
#include <utility>

#ifdef MYGRAMCLIENT_C_TEST_HOOKS
#include "client/mygramclient_c_testing.h"
#endif
#include "client/mygramclient_validation.h"
#include "client/protocol_detection.h"
#include "server/protocol_constants.h"
#include "utils/constants.h"

using namespace mygram::utils;

namespace mygramdb::client::internal {

namespace proto = mygramdb::server::protocol;

namespace {

constexpr int64_t kMillisecondsPerSecond = mygram::constants::kMillisecondsPerSecond;
constexpr int64_t kMicrosecondsPerMillisecond = mygram::constants::kMicrosecondsPerMillisecond;
constexpr uint32_t kDefaultClientTimeoutMs = 5000;
constexpr uint32_t kMaxClientRecvBufferSize = 16U * 1024U * 1024U;
constexpr uint64_t kDefaultMaxClientResponseBytes = 64ULL * 1024ULL * 1024ULL;

// MSG_NOSIGNAL suppresses SIGPIPE per-call. Where the SDK does not define it,
// SO_NOSIGPIPE is set on the socket instead (see ApplyPostConnectSocketOptions).
#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

/**
 * @brief Apply SO_RCVTIMEO/SO_SNDTIMEO and SO_NOSIGPIPE (macOS) to a socket
 *
 * The timeouts govern subsequent send()/recv() operations only; they do
 * not affect connect(). On macOS, SO_NOSIGPIPE stops a send() on a
 * peer-reset connection from raising SIGPIPE and killing the embedding
 * process; on Linux the same protection comes from passing MSG_NOSIGNAL
 * to send() itself (see kSendFlags). Failures are intentionally swallowed:
 * the client library is deliberately self-contained and does not link
 * spdlog or any other structured logger (see src/client/CMakeLists.txt —
 * the client lib has no link dependencies so it can be embedded by FFI
 * bindings without pulling in server-side libraries). A setsockopt()
 * failure here just means the socket runs with kernel defaults, which is
 * acceptable (the bounded poll() in ConnectWithTimeout already prevents an
 * unbounded connect-time hang, and a missing SO_NOSIGPIPE on an unusual
 * platform still leaves MSG_NOSIGNAL or the caller's own SIGPIPE handling).
 *
 * @param sock Socket file descriptor
 * @param timeout_ms Timeout in milliseconds
 */
void ApplyPostConnectSocketOptions(int sock, uint32_t timeout_ms) {
  struct timeval timeout_val = {};
  timeout_val.tv_sec = static_cast<decltype(timeout_val.tv_sec)>(timeout_ms / kMillisecondsPerSecond);
  timeout_val.tv_usec =
      static_cast<decltype(timeout_val.tv_usec)>((timeout_ms % kMillisecondsPerSecond) * kMicrosecondsPerMillisecond);
  // Intentionally silent on failure (see function-level comment).
  (void)setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout_val, sizeof(timeout_val));
  (void)setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout_val, sizeof(timeout_val));
#ifdef SO_NOSIGPIPE
  constexpr int kEnable = 1;
  (void)setsockopt(sock, SOL_SOCKET, SO_NOSIGPIPE, &kEnable, sizeof(kEnable));
#endif
}

/**
 * @brief Connect a socket with a bounded timeout
 *
 * Performs a non-blocking connect() and waits at most @p timeout_ms for the
 * connection to complete (or fail). Restores the socket to blocking mode on
 * success so subsequent send/recv calls observe SO_RCVTIMEO/SO_SNDTIMEO.
 *
 * @param sock       Connected socket descriptor (must be open)
 * @param addr       Destination address
 * @param addrlen    Length of @p addr
 * @param timeout_ms Maximum time to wait for the connect to complete (ms)
 * @return Empty on success; error with kClientTimeout or kClientConnectionFailed on failure.
 */
Expected<void, Error> ConnectWithTimeout(int sock, const sockaddr* addr, socklen_t addrlen, uint32_t timeout_ms) {
  // Mark the socket non-blocking for the connect() call.
  int original_flags = fcntl(sock, F_GETFL, 0);
  if (original_flags < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("fcntl(F_GETFL) failed: ") + strerror(errno)));
  }
  if (fcntl(sock, F_SETFL, original_flags | O_NONBLOCK) < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                    std::string("fcntl(F_SETFL O_NONBLOCK) failed: ") + strerror(errno)));
  }

  int connect_result = connect(sock, addr, addrlen);
  if (connect_result == 0) {
    // Connected immediately - restore blocking mode and return.
    if (fcntl(sock, F_SETFL, original_flags) < 0) {
      return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                      std::string("fcntl(F_SETFL restore) failed: ") + strerror(errno)));
    }
    return {};
  }

  // Only EINPROGRESS leaves a connect pending. EAGAIN means it never started: Linux
  // returns it for a Unix socket whose listener backlog is full.
  if (errno != EINPROGRESS) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("Connection failed: ") + strerror(errno)));
  }

  // Wait for socket to become writable (or timeout).
  struct pollfd pfd {};
  pfd.fd = sock;
  pfd.events = POLLOUT;

  // poll() takes int milliseconds; clamp to int max to avoid overflow.
  int poll_timeout = (timeout_ms > static_cast<uint32_t>(std::numeric_limits<int>::max()))
                         ? std::numeric_limits<int>::max()
                         : static_cast<int>(timeout_ms);

  int poll_result = 0;
  while (true) {
    poll_result = poll(&pfd, 1, poll_timeout);
    if (poll_result >= 0 || errno != EINTR) {
      break;
    }
    // EINTR: retry. We do not adjust the remaining timeout for simplicity;
    // a short signal storm on a long-running connect is acceptable.
  }

  if (poll_result == 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientTimeout, "Connection timed out after " + std::to_string(timeout_ms) + " ms"));
  }
  if (poll_result < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("poll() failed: ") + strerror(errno)));
  }

  // Check whether the connect() actually succeeded.
  int so_error = 0;
  socklen_t so_error_len = sizeof(so_error);
  if (getsockopt(sock, SOL_SOCKET, SO_ERROR, &so_error, &so_error_len) < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("getsockopt(SO_ERROR) failed: ") + strerror(errno)));
  }
  if (so_error != 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("Connection failed: ") + strerror(so_error)));
  }

  // Restore blocking mode so subsequent send/recv use SO_RCVTIMEO/SO_SNDTIMEO.
  if (fcntl(sock, F_SETFL, original_flags) < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                    std::string("fcntl(F_SETFL restore) failed: ") + strerror(errno)));
  }

  return {};
}

}  // namespace

ClientConnection::ClientConnection(ClientConfig config) : config_(std::move(config)) {
  if (config_.timeout_ms == 0) {
    config_.timeout_ms = kDefaultClientTimeoutMs;
  }
  if (config_.connect_timeout_ms == 0) {
    config_.connect_timeout_ms = config_.timeout_ms;
  }
  if (config_.dump_load_timeout_ms == 0) {
    config_.dump_load_timeout_ms = config_.timeout_ms;
  }
  if (config_.dump_verify_timeout_ms == 0) {
    config_.dump_verify_timeout_ms = config_.timeout_ms;
  }
  if (config_.optimize_timeout_ms == 0) {
    config_.optimize_timeout_ms = config_.timeout_ms;
  }
  if (config_.recv_buffer_size == 0) {
    config_.recv_buffer_size = server::protocol::kDefaultClientRecvBufferSize;
  } else if (config_.recv_buffer_size > kMaxClientRecvBufferSize) {
    config_.recv_buffer_size = kMaxClientRecvBufferSize;
  }
  if (config_.max_response_bytes == 0) {
    config_.max_response_bytes = kDefaultMaxClientResponseBytes;
  }
}

ClientConnection::~ClientConnection() {
  Disconnect();
}

Expected<void, Error> ClientConnection::Connect() {
  std::lock_guard<std::mutex> lock(command_mutex_);
  if (sock_ >= 0) {
    return MakeUnexpected(MakeError(ErrorCode::kClientAlreadyConnected, "Already connected"));
  }

  if (!config_.unix_socket_path.empty()) {
    // sockaddr_un::sun_path is a fixed buffer, so a longer path would be
    // truncated into a different socket that may well exist. Reject it by
    // name instead of connecting somewhere the caller never asked for.
    constexpr size_t kMaxUnixSocketPathLength = sizeof(sockaddr_un::sun_path) - 1;
    if (config_.unix_socket_path.size() > kMaxUnixSocketPathLength) {
      return MakeUnexpected(MakeError(
          ErrorCode::kClientInvalidArgument,
          "Unix socket path '" + config_.unix_socket_path + "' is " + std::to_string(config_.unix_socket_path.size()) +
              " bytes, over this platform's limit of " + std::to_string(kMaxUnixSocketPathLength)));
    }

    sock_ = socket(AF_UNIX, SOCK_STREAM, 0);
    if (sock_ < 0) {
      return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                      std::string("Failed to create unix socket: ") + strerror(errno)));
    }

    struct sockaddr_un server_addr {};
    server_addr.sun_family = AF_UNIX;
    std::strncpy(server_addr.sun_path, config_.unix_socket_path.c_str(), sizeof(server_addr.sun_path) - 1);

    // Bounded-timeout connect (non-blocking + poll).
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) - Required for socket API
    auto connect_result = ConnectWithTimeout(sock_, reinterpret_cast<const sockaddr*>(&server_addr),
                                             sizeof(server_addr), config_.connect_timeout_ms);
    if (!connect_result) {
      close(sock_);
      sock_ = -1;
      // Preserve the original error code (kClientTimeout vs kClientConnectionFailed)
      // but augment the message to indicate the unix socket path.
      const auto& orig = connect_result.error();
      return MakeUnexpected(MakeError(orig.code(), std::string("Unix socket ") + orig.message()));
    }

    // Apply send/recv timeouts now that we are connected.
    ApplyPostConnectSocketOptions(sock_, config_.timeout_ms);

    return {};
  }

  // AF_UNSPEC so a host resolving only to an AAAA record, or an IPv6
  // literal, works the same way the server itself resolves api.tcp.bind
  // (connection_acceptor.cpp). getaddrinfo can return more than one
  // candidate (e.g. both A and AAAA records); each is tried in turn so a
  // dead-but-listed address doesn't fail the whole connect.
  struct addrinfo hints {};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* addr_result = nullptr;
  const std::string port_str = std::to_string(config_.port);
  int gai_err = getaddrinfo(config_.host.c_str(), port_str.c_str(), &hints, &addr_result);
  if (gai_err != 0 || addr_result == nullptr) {
    // Surface the gai_strerror text so callers see "Name or service not
    // known" / "Temporary failure in name resolution" / etc. rather than
    // a generic message.
    const char* gai_msg = (gai_err != 0) ? gai_strerror(gai_err) : "no addresses returned";
    return MakeUnexpected(MakeError(
        ErrorCode::kClientConnectionFailed,
        "Failed to resolve host '" + config_.host + "': " + (gai_msg != nullptr ? gai_msg : "unknown error")));
  }

  Error last_error(ErrorCode::kClientConnectionFailed, "No addresses returned for host '" + config_.host + "'");
  for (const struct addrinfo* candidate = addr_result; candidate != nullptr; candidate = candidate->ai_next) {
    int candidate_sock = socket(candidate->ai_family, candidate->ai_socktype, candidate->ai_protocol);
    if (candidate_sock < 0) {
      last_error =
          Error(ErrorCode::kClientConnectionFailed, std::string("Failed to create socket: ") + strerror(errno));
      continue;
    }

    // Bounded-timeout connect (non-blocking + poll).
    auto connect_result =
        ConnectWithTimeout(candidate_sock, candidate->ai_addr, candidate->ai_addrlen, config_.connect_timeout_ms);
    if (connect_result) {
      sock_ = candidate_sock;
      break;
    }
    close(candidate_sock);
    last_error = connect_result.error();
  }
  freeaddrinfo(addr_result);

  if (sock_ < 0) {
    return MakeUnexpected(last_error);
  }

  // Apply send/recv timeouts now that we are connected.
  ApplyPostConnectSocketOptions(sock_, config_.timeout_ms);

  return {};
}

void ClientConnection::Disconnect() {
  std::lock_guard<std::mutex> lock(command_mutex_);
  DisconnectSocket();
}

bool ClientConnection::IsConnected() const {
  std::lock_guard<std::mutex> lock(command_mutex_);
  return sock_ >= 0;
}

Expected<std::string, Error> ClientConnection::SendCommand(const std::string& command) const {
  // SendCommand is public for advanced callers, but it still emits one
  // CRLF-delimited protocol frame. Reject embedded delimiters and every
  // other ASCII control byte before appending the terminator so callers
  // cannot smuggle a second command onto the wire.
  if (auto err = ValidateNoControlCharacters(command, "command"); err.has_value()) {
    return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
  }

  // Serialize concurrent SendCommand() calls so multiple threads do not
  // interleave send()/recv() byte streams on the same socket. The lock
  // is held across both send() and the full recv() loop, so each command
  // observes a complete request/response transaction.
  std::lock_guard<std::mutex> lock(command_mutex_);

  if (sock_ < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kClientNotConnected, "Not connected"));
  }

  // Allocate the configured receive buffer on first use. This keeps unused
  // clients allocation-free and reuses the same buffer for later commands.
  if (recv_buffer_.empty()) {
    recv_buffer_.resize(config_.recv_buffer_size);
  }

  const uint32_t command_timeout_ms = TimeoutForCommand(command);
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(command_timeout_ms);
  auto wait_until_ready = [&](short events, ErrorCode failure_code,
                              std::string_view operation) -> Expected<void, Error> {
    while (true) {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        return MakeUnexpected(MakeError(ErrorCode::kClientTimeout,
                                        "Request timed out after " + std::to_string(command_timeout_ms) + " ms"));
      }
      auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
      if (remaining <= 0) {
        remaining = 1;
      }
      const int poll_timeout =
          remaining > std::numeric_limits<int>::max() ? std::numeric_limits<int>::max() : static_cast<int>(remaining);
      pollfd descriptor{sock_, events, 0};
      const int poll_result = poll(&descriptor, 1, poll_timeout);
      if (poll_result == 0) {
        return MakeUnexpected(MakeError(ErrorCode::kClientTimeout,
                                        "Request timed out after " + std::to_string(command_timeout_ms) + " ms"));
      }
      if (poll_result < 0) {
        if (errno == EINTR) {
          continue;
        }
        return MakeUnexpected(
            MakeError(failure_code, "Failed while waiting to " + std::string(operation) + ": " + strerror(errno)));
      }
      if ((descriptor.revents & POLLNVAL) != 0) {
        return MakeUnexpected(
            MakeError(failure_code, "Socket became invalid while waiting to " + std::string(operation)));
      }
      return {};
    }
  };

  // Once bytes may be on the wire, any exit without a whole reply (an
  // exception included) would leave the rest of it for the next command.
  struct DisconnectUnlessComplete {
    const ClientConnection* connection;
    bool complete = false;
    explicit DisconnectUnlessComplete(const ClientConnection* owner) : connection(owner) {}
    ~DisconnectUnlessComplete() {
      if (!complete) {
        connection->DisconnectSocket();
      }
    }
    DisconnectUnlessComplete(const DisconnectUnlessComplete&) = delete;
    DisconnectUnlessComplete& operator=(const DisconnectUnlessComplete&) = delete;
    DisconnectUnlessComplete(DisconnectUnlessComplete&&) = delete;
    DisconnectUnlessComplete& operator=(DisconnectUnlessComplete&&) = delete;
  } exchange(this);

  // Send command with \r\n terminator
  std::string msg = command + "\r\n";
  size_t total_sent = 0;
  while (total_sent < msg.size()) {
    if (auto ready = wait_until_ready(POLLOUT, ErrorCode::kClientSendFailed, "send command"); !ready) {
      return MakeUnexpected(ready.error());
    }
    ssize_t sent = send(sock_, msg.c_str() + total_sent, msg.size() - total_sent, kSendFlags);
    if (sent < 0) {
      if (errno == EINTR) {
        continue;
      }
      return MakeUnexpected(
          MakeError(ErrorCode::kClientSendFailed, std::string("Failed to send command: ") + strerror(errno)));
    }
    total_sent += static_cast<size_t>(sent);
  }

  // Receive response (loop until complete response is received)
  std::string response;
  detail::ResponseFrameState frame = detail::BeginResponseFrame(command, debug_mode_);

  while (true) {
    if (auto ready = wait_until_ready(POLLIN, ErrorCode::kClientReceiveFailed, "receive response"); !ready) {
      return MakeUnexpected(ready.error());
    }
    // response is appended with an explicit length below, so this buffer
    // does not require a spare byte for NUL termination. Reading its full
    // configured size also keeps recv_buffer_size=1 functional.
    ssize_t received = recv(sock_, recv_buffer_.data(), recv_buffer_.size(), 0);
    if (received <= 0) {
      if (received == 0) {
        return MakeUnexpected(MakeError(ErrorCode::kClientConnectionClosed, "Connection closed by server"));
      }
      if (errno == EINTR) {
        continue;
      }
      return MakeUnexpected(
          MakeError(ErrorCode::kClientReceiveFailed, std::string("Failed to receive response: ") + strerror(errno)));
    }

    const size_t received_size = static_cast<size_t>(received);
    if (received_size > config_.max_response_bytes || response.size() > config_.max_response_bytes - received_size) {
      return MakeUnexpected(MakeError(
          ErrorCode::kClientInvalidResponse,
          "Response exceeds configured max_response_bytes (" + std::to_string(config_.max_response_bytes) + ")"));
    }
#ifdef MYGRAMCLIENT_C_TEST_HOOKS
    testing::FailReplyGrowthIfRequested();
#endif
    response.append(recv_buffer_.data(), received_size);

    // Check if the accumulated response is complete
    if (detail::IsResponseComplete(response, frame)) {
      exchange.complete = true;
      break;
    }
  }
  response.erase(0, frame.frame_start);

  // Remove trailing \r\n (strip all trailing CR/LF characters)
  while (!response.empty() && (response.back() == '\n' || response.back() == '\r')) {
    response.pop_back();
  }

  // Mirror the server's per-connection DEBUG flag from the reply itself, so
  // DEBUG ON/OFF sent through any API frames the next SEARCH/COUNT correctly.
  if (response == proto::kOkDebugOn || response == proto::kOkDebugOff) {
    debug_mode_ = response == proto::kOkDebugOn;
  }

  return response;
}

uint32_t ClientConnection::TimeoutForCommand(std::string_view command) const {
  // Keywords are matched the way the server dispatches them: case-insensitive
  // and split on any whitespace (spec/tcp-commands.md §2.1, §3).
  const auto tokens = detail::TokenizeRequest(command);
  const auto keyword = [&tokens](size_t index, std::string_view name) {
    return index < tokens.size() && detail::EqualsIgnoreAsciiCase(tokens[index].text, name);
  };
  if (keyword(0, "OPTIMIZE")) {
    return config_.optimize_timeout_ms;
  }
  if (keyword(0, "DUMP") && keyword(1, "LOAD")) {
    return config_.dump_load_timeout_ms;
  }
  if (keyword(0, "DUMP") && keyword(1, "VERIFY")) {
    return config_.dump_verify_timeout_ms;
  }
  return config_.timeout_ms;
}

void ClientConnection::DisconnectSocket() const {
  if (sock_ >= 0) {
    close(sock_);
    sock_ = -1;
  }
  // The server's DEBUG flag dies with its connection.
  debug_mode_ = false;
}

}  // namespace mygramdb::client::internal
