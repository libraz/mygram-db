/**
 * @file fake_mysql_server.h
 * @brief Loopback server speaking just enough of the MySQL protocol to connect a client
 *
 * Every statement is acknowledged with OK except the ones a session script
 * overrides, so a test can cut a connection at an exact statement, or answer
 * it with rows, without a live source. Connections are served concurrently. The account must use an empty password.
 */

#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace mygramdb::mysql::testing {

class FakeMysqlServer {
 public:
  /// Name under which a request for the binlog stream is matched and listed among the statements.
  static constexpr const char* kBinlogDump = "binlog dump";

  /// What follows the rows of an answer.
  enum class After : uint8_t { kEof, kSilence, kClose };

  /// Rows returned for statements containing `match`; every row has the same number of values.
  struct Answer {
    std::string match;
    std::vector<std::vector<std::optional<std::string>>> rows;
    std::vector<std::string> columns = {};  ///< Column names; every column is "value" without them
    After after = After::kEof;
  };

  /// How one accepted connection treats statements containing `match`.
  struct Session {
    std::string match;                              ///< Empty = no statement is treated specially
    uint16_t error_code = 0;                        ///< Error to answer with; 0 = close the socket instead of answering
    std::vector<Answer> answers = {};               ///< Result sets for other statements; the first match wins
    std::string unanswered = {};                    ///< Statements containing this are received and never answered
    uint16_t login_error = 0;                       ///< Error to answer the login with; 0 = accept it
    std::string trickled = {};                      ///< Statements containing this get their OK one byte at a time
    std::chrono::milliseconds trickle_interval{0};  ///< Pause before each of those bytes
  };

  /// Connections beyond the end of @p sessions behave like the last one.
  explicit FakeMysqlServer(std::vector<Session> sessions) : sessions_(std::move(sessions)) {
    if (sessions_.empty()) {
      throw std::invalid_argument("FakeMysqlServer needs at least one session");
    }
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    if (listen_fd_ < 0 || ::bind(listen_fd_, reinterpret_cast<sockaddr*>(&address), length) != 0 ||
        ::listen(listen_fd_, 8) != 0 ||
        ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&address), &length) != 0) {
      if (listen_fd_ >= 0) {
        ::close(listen_fd_);
      }
      throw std::runtime_error("FakeMysqlServer could not listen on loopback");
    }
    port_ = ntohs(address.sin_port);
    thread_ = std::thread([this]() { Serve(); });
  }

  ~FakeMysqlServer() {
    stop_.store(true);
    thread_.join();
    for (auto& session : session_threads_) {
      session.join();
    }
    ::close(listen_fd_);
  }

  FakeMysqlServer(const FakeMysqlServer&) = delete;
  FakeMysqlServer& operator=(const FakeMysqlServer&) = delete;
  FakeMysqlServer(FakeMysqlServer&&) = delete;
  FakeMysqlServer& operator=(FakeMysqlServer&&) = delete;

  uint16_t port() const { return port_; }

  /// Connections accepted so far.
  size_t accepted() const { return accepted_.load(); }

  /// Every statement received, in order, across all connections.
  std::vector<std::string> statements() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return statements_;
  }

 private:
  static constexpr int kPollMs = 20;
  static constexpr uint8_t kComQuit = 0x01;
  static constexpr uint8_t kComQuery = 0x03;
  static constexpr uint8_t kComBinlogDump = 0x12;
  static constexpr uint8_t kComBinlogDumpGtid = 0x1E;
  static constexpr uint16_t kUnknownSystemVariable = 1193;

  bool WaitReadable(int fd) const {
    while (!stop_.load()) {
      pollfd entry{fd, POLLIN, 0};
      if (::poll(&entry, 1, kPollMs) > 0) {
        return true;
      }
    }
    return false;
  }

  bool ReadExact(int fd, void* buffer, size_t size) const {
    auto* out = static_cast<uint8_t*>(buffer);
    while (size > 0) {
      if (!WaitReadable(fd)) {
        return false;
      }
      const ssize_t got = ::recv(fd, out, size, 0);
      if (got <= 0) {
        return false;
      }
      out += got;
      size -= static_cast<size_t>(got);
    }
    return true;
  }

  bool ReadPacket(int fd, std::string& payload, uint8_t& sequence) const {
    uint8_t header[4];
    if (!ReadExact(fd, header, sizeof(header))) {
      return false;
    }
    sequence = header[3];
    payload.assign(header[0] | (static_cast<size_t>(header[1]) << 8) | (static_cast<size_t>(header[2]) << 16), '\0');
    return payload.empty() || ReadExact(fd, payload.data(), payload.size());
  }

  void TrickleOk(int fd, std::chrono::milliseconds interval) const {
    const std::string packet = Packet(OkPayload(), 1);
    for (const char byte : packet) {
      const auto due = std::chrono::steady_clock::now() + interval;
      while (!stop_.load() && std::chrono::steady_clock::now() < due) {
        std::this_thread::sleep_for(std::chrono::milliseconds(kPollMs));
      }
      Send(fd, std::string(1, byte));
    }
  }

  static std::string Packet(const std::string& payload, uint8_t sequence) {
    std::string packet;
    packet.push_back(static_cast<char>(payload.size() & 0xFF));
    packet.push_back(static_cast<char>((payload.size() >> 8) & 0xFF));
    packet.push_back(static_cast<char>((payload.size() >> 16) & 0xFF));
    packet.push_back(static_cast<char>(sequence));
    return packet + payload;
  }

  static void WritePacket(int fd, const std::string& payload, uint8_t sequence) { Send(fd, Packet(payload, sequence)); }

  static void Send(int fd, const std::string& packet) {
#ifdef MSG_NOSIGNAL
    constexpr int kFlags = MSG_NOSIGNAL;
#else
    constexpr int kFlags = 0;
#endif
    static_cast<void>(::send(fd, packet.data(), packet.size(), kFlags));
  }

  static std::string Greeting() {
    std::string greeting;
    greeting.push_back(0x0A);                  // protocol version
    greeting.append("8.4.0").push_back('\0');  // server version
    greeting.append("\x01\x00\x00\x00", 4);    // connection id
    greeting.append(8, 'a').push_back('\0');   // scramble, first part
    greeting.append("\x09\xA2", 2);            // LONG_PASSWORD, CONNECT_WITH_DB, PROTOCOL_41, TRANSACTIONS, SECURE
    greeting.push_back(0x2D);                  // utf8mb4
    greeting.append("\x02\x00", 2);            // autocommit
    greeting.append("\x08\x00", 2);            // PLUGIN_AUTH
    greeting.push_back(21);                    // scramble length including its terminator
    greeting.append(10, '\0');                 // reserved
    greeting.append(12, 'b').push_back('\0');  // scramble, second part
    greeting.append("caching_sha2_password").push_back('\0');
    return greeting;
  }

  static std::string OkPayload() { return std::string("\x00\x00\x00\x02\x00\x00\x00", 7); }

  static std::string ErrorPayload(uint16_t code, const std::string& message) {
    std::string payload;
    payload.push_back(static_cast<char>(0xFF));
    payload.push_back(static_cast<char>(code & 0xFF));
    payload.push_back(static_cast<char>(code >> 8));
    return payload + "#HY000" + message;
  }

  static void AppendText(std::string& payload, const std::string& text) {
    // Length-encoded, up to 65535 bytes.
    if (text.size() >= 251) {
      payload.push_back('\xFC');
      payload.push_back(static_cast<char>(text.size() & 0xFF));
      payload.push_back(static_cast<char>(text.size() >> 8));
    } else {
      payload.push_back(static_cast<char>(text.size()));
    }
    payload += text;
  }

  static void WriteRows(int fd, const Answer& answer) {
    const std::string eof("\xFE\x00\x00\x02\x00", 5);
    const size_t columns = answer.rows.empty() ? 1 : answer.rows.front().size();
    uint8_t sequence = 1;
    WritePacket(fd, std::string(1, static_cast<char>(columns)), sequence++);
    for (size_t i = 0; i < columns; ++i) {
      std::string definition;
      const char* name = answer.columns.empty() ? "value" : answer.columns.at(i).c_str();
      for (const char* text : {"def", "", "", "", name, ""}) {
        AppendText(definition, text);
      }
      // Fixed part: utf8mb4, length 255, VAR_STRING, no flags, no decimals
      definition.append("\x0C\x2D\x00\xFF\x00\x00\x00\xFD\x00\x00\x00\x00\x00", 13);
      WritePacket(fd, definition, sequence++);
    }
    WritePacket(fd, eof, sequence++);
    for (const auto& row : answer.rows) {
      std::string payload;
      for (const auto& value : row) {
        if (value) {
          AppendText(payload, *value);
        } else {
          payload.push_back(static_cast<char>(0xFB));
        }
      }
      WritePacket(fd, payload, sequence++);
    }
    if (answer.after == After::kEof) {
      WritePacket(fd, eof, sequence);
    }
  }

  void Serve() {
    while (WaitReadable(listen_fd_)) {
      const int client = ::accept(listen_fd_, nullptr, nullptr);
      if (client < 0) {
        continue;
      }
#ifdef SO_NOSIGPIPE
      const int enabled = 1;
      ::setsockopt(client, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#endif
      const size_t index = accepted_.fetch_add(1);
      const Session& session = sessions_[index < sessions_.size() ? index : sessions_.size() - 1];
      session_threads_.emplace_back([this, client, &session]() {
        ServeSession(client, session);
        ::close(client);
      });
    }
  }

  void ServeSession(int client, const Session& session) {
    std::string payload;
    uint8_t sequence = 0;
    WritePacket(client, Greeting(), 0);
    if (!ReadPacket(client, payload, sequence)) {
      return;
    }
    if (session.login_error != 0) {
      WritePacket(client, ErrorPayload(session.login_error, "refused by the test"), static_cast<uint8_t>(sequence + 1));
      return;
    }
    WritePacket(client, OkPayload(), static_cast<uint8_t>(sequence + 1));
    while (ReadPacket(client, payload, sequence)) {
      const uint8_t command = payload.empty() ? kComQuit : static_cast<uint8_t>(payload[0]);
      if (command == kComQuit) {
        return;
      }
      const bool dump = command == kComBinlogDump || command == kComBinlogDumpGtid;
      if (command == kComQuery || dump) {
        const std::string statement = dump ? kBinlogDump : payload.substr(1);
        {
          std::lock_guard<std::mutex> lock(mutex_);
          statements_.push_back(statement);
        }
        if (!session.unanswered.empty() && statement.find(session.unanswered) != std::string::npos) {
          continue;
        }
        if (!session.trickled.empty() && statement.find(session.trickled) != std::string::npos) {
          TrickleOk(client, session.trickle_interval);
          continue;
        }
        if (!session.match.empty() && statement.find(session.match) != std::string::npos) {
          if (session.error_code == 0) {
            return;
          }
          WritePacket(client, ErrorPayload(session.error_code, "refused by the test"), 1);
          continue;
        }
        const auto answer = std::find_if(session.answers.begin(), session.answers.end(), [&](const Answer& candidate) {
          return statement.find(candidate.match) != std::string::npos;
        });
        if (answer != session.answers.end()) {
          WriteRows(client, *answer);
          if (answer->after == After::kClose) {
            return;
          }
          continue;
        }
        if (statement.find("gtid_binlog_pos") != std::string::npos) {
          WritePacket(client, ErrorPayload(kUnknownSystemVariable, "Unknown system variable 'gtid_binlog_pos'"), 1);
          continue;
        }
      }
      WritePacket(client, OkPayload(), 1);
    }
  }

  std::vector<Session> sessions_;
  int listen_fd_ = -1;
  uint16_t port_ = 0;
  std::atomic<bool> stop_{false};
  std::atomic<size_t> accepted_{0};
  mutable std::mutex mutex_;
  std::vector<std::string> statements_;
  std::vector<std::thread> session_threads_;  ///< Used by thread_ until it is joined
  std::thread thread_;
};

}  // namespace mygramdb::mysql::testing
