/**
 * @file reactor_connection_pipeline_test.cpp
 * @brief Replies to pipelined requests: bytes, order, and how they are gathered into sends
 */

#include <functional>
#include <vector>

#include "query/query_parser.h"
#include "reactor_connection_fixture.h"
#include "utils/error.h"

namespace mygramdb::server {
namespace {

/// Answers GET with its key and padding, after running a per-key hook.
class LookupHandler final : public CommandHandler {
 public:
  using Hook = std::function<void(const std::string& key)>;
  LookupHandler(HandlerContext& context, size_t padding, Hook hook)
      : CommandHandler(context), padding_(padding), hook_(std::move(hook)) {}

  static std::string Reply(const std::string& key, size_t padding) {
    return "OK DOC " + key + " " + std::string(padding, 'p');
  }

  std::string Handle(const query::Query& query, ConnectionContext& /*conn_ctx*/) override {
    if (hook_) {
      hook_(query.primary_key);
    }
    return Reply(query.primary_key, padding_);
  }

 private:
  size_t padding_;
  Hook hook_;
};

std::string Requests(int count) {
  std::string requests;
  for (int i = 0; i < count; ++i) {
    requests += "GET test k" + std::to_string(i) + "\r\n";
  }
  return requests;
}

std::string Replies(int count, size_t padding) {
  std::string replies;
  for (int i = 0; i < count; ++i) {
    replies += LookupHandler::Reply("k" + std::to_string(i), padding) + "\r\n";
  }
  return replies;
}

class ReactorConnectionPipelineTest : public ReactorConnectionTest {
 protected:
  /// Replace the connection with one on a fresh socket pair of @p type.
  void Reconnect(int type, IoReactor* reactor = nullptr,
                 size_t max_write_queue_bytes = ReactorConnection::kDefaultMaxWriteQueueBytes,
                 std::shared_ptr<ReactorMemoryBudget> budget = nullptr) {
    conn_.reset();
    ::close(peer_fd_);
    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, type, 0, fds), 0);
    peer_fd_ = fds[0];
    rc_fd_ = fds[1];
    SetNonBlocking(rc_fd_);
    conn_ = ReactorConnection::Create(rc_fd_, reactor, harness_.dispatcher.get(), pool_.get(), nullptr,
                                      max_write_queue_bytes, std::move(budget));
  }

  void HandleLookups(size_t padding, LookupHandler::Hook hook = nullptr) {
    handler_ = std::make_unique<LookupHandler>(*harness_.hctx, padding, std::move(hook));
    harness_.dispatcher->RegisterHandler(query::QueryType::GET, handler_.get());
  }

  /// One element per send, on a SOCK_SEQPACKET pair.
  std::vector<std::string> ReceiveSends() {
    std::vector<std::string> sends;
    std::vector<char> buffer(256 * 1024);
    ssize_t n = 0;
    while ((n = ::recv(peer_fd_, buffer.data(), buffer.size(), MSG_DONTWAIT)) > 0) {
      sends.emplace_back(buffer.data(), static_cast<size_t>(n));
    }
    return sends;
  }

  static std::string Join(const std::vector<std::string>& parts) {
    std::string joined;
    for (const auto& part : parts) {
      joined += part;
    }
    return joined;
  }

  void TearDown() override {
    while (conn_ != nullptr && conn_->HasInFlightRequest()) {
      std::this_thread::yield();
    }
    ReactorConnectionTest::TearDown();
  }

  std::unique_ptr<LookupHandler> handler_;
};

#ifdef __linux__
TEST_F(ReactorConnectionPipelineTest, RepliesToPipelinedLookupsShareSends) {
  Reconnect(SOCK_SEQPACKET);
  HandleLookups(8);
  constexpr int kCount = 40;
  WriteAll(peer_fd_, Requests(kCount));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));

  const auto sends = ReceiveSends();
  EXPECT_EQ(Join(sends), Replies(kCount, 8));
  EXPECT_EQ(sends.size(), 3U);
}

TEST_F(ReactorConnectionPipelineTest, LargeRepliesAreNotAccumulated) {
  Reconnect(SOCK_SEQPACKET);
  constexpr size_t kPadding = 10 * 1024;
  HandleLookups(kPadding);
  constexpr int kCount = 6;
  WriteAll(peer_fd_, Requests(kCount));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));

  const auto sends = ReceiveSends();
  EXPECT_EQ(Join(sends), Replies(kCount, kPadding));
  for (const auto& send : sends) {
    EXPECT_LE(send.size(), ReactorConnection::kMaxHeldReplyBytes + kPadding);
  }
}
#endif

TEST_F(ReactorConnectionPipelineTest, ReplyIsNotHeldBehindAnotherCommand) {
  HandleLookups(0);
  std::promise<void> entered;
  auto entered_future = entered.get_future();
  std::promise<void> release;
  GatedCommandHandler gated(*harness_.hctx, GatedHandlerBehavior::kReturn, entered, release.get_future().share());
  PromiseReleaseGuard release_guard(release);
  release_guard.WaitForDrain(*conn_);
  harness_.dispatcher->RegisterHandler(query::QueryType::INFO, &gated);

  WriteAll(peer_fd_, "GET test k0\r\nGET test k1\r\nINFO\r\nGET test k2\r\n");
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(2, 0)) << "finished replies must leave before the next command runs";

  release_guard.Release();
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), "OK gated response\r\nOK DOC k2 \r\n");
}

TEST_F(ReactorConnectionPipelineTest, ImmediateCloseMidBatchDeliversFinishedReplies) {
  HandleLookups(0, [this](const std::string& key) {
    if (key == "k3") {
      (void)conn_->OnError();
    }
  });
  WriteAll(peer_fd_, Requests(6));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(3, 0));
}

TEST_F(ReactorConnectionPipelineTest, ErrorCloseMidBatchFollowsFinishedReplies) {
  HandleLookups(0, [this](const std::string& key) {
    if (key == "k3") {
      (void)conn_->SendReadOverflowErrorForTest("request too large", mygram::utils::ErrorCode::kNetworkInvalidRequest);
    }
  });
  WriteAll(peer_fd_, Requests(6));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(3, 0) + "ERROR 6007 request too large\r\n");
}

TEST_F(ReactorConnectionPipelineTest, ThrowingLookupMidBatchFollowsFinishedReplies) {
  HandleLookups(0, [](const std::string& key) {
    if (key == "k3") {
      throw std::runtime_error("injected");
    }
  });
  WriteAll(peer_fd_, Requests(6));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  const std::string received = ReceiveAvailable(peer_fd_);
  const std::string finished = Replies(3, 0);
  ASSERT_EQ(received.substr(0, finished.size()), finished);
  const std::string error = received.substr(finished.size());
  EXPECT_EQ(error.rfind("ERROR ", 0), 0U) << error;
  EXPECT_NE(error.find("internal server error\r\n"), std::string::npos) << error;
}

TEST_F(ReactorConnectionPipelineTest, HalfCloseBehindTheBatchDeliversEveryReply) {
  HandleLookups(0);
  WriteAll(peer_fd_, Requests(20));
  ASSERT_EQ(::shutdown(peer_fd_, SHUT_WR), 0);
  (void)conn_->OnReadable();
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(20, 0));
}

TEST_F(ReactorConnectionPipelineTest, HeldRepliesDoNotTripTheWriteQueueLimit) {
  constexpr size_t kPadding = 40;
  Reconnect(SOCK_STREAM, nullptr, /*max_write_queue_bytes=*/80);
  HandleLookups(kPadding);
  WriteAll(peer_fd_, Requests(20));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_FALSE(conn_->IsClosing());
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(20, kPadding));
}

TEST_F(ReactorConnectionPipelineTest, HeldRepliesDoNotExhaustTheSharedBudget) {
  constexpr int kCount = 20;
  constexpr size_t kPadding = 500;
  // Room for the queued requests and one reply, not for two.
  const size_t request_bytes = Requests(kCount).size() + kCount * ReactorConnection::kQueueEntryOverheadBytes;
  auto budget = std::make_shared<ReactorMemoryBudget>(request_bytes + 900);
  Reconnect(SOCK_STREAM, nullptr, ReactorConnection::kDefaultMaxWriteQueueBytes, budget);
  HandleLookups(kPadding);
  WriteAll(peer_fd_, Requests(kCount));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_FALSE(conn_->IsClosing());
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(kCount, kPadding));
  EXPECT_EQ(budget->UsedBytes(), 0U);
}

/// Live reactor, a reader slower than the server, and enough frames to pause reads.
TEST_F(ReactorConnectionPipelineTest, SlowReaderReceivesEveryReplyInOrder) {
  constexpr int kCount = 4000;
  constexpr size_t kPadding = 900;
  IoReactor reactor(ReactorConfig{});
  ASSERT_TRUE(reactor.Start());
  Reconnect(SOCK_STREAM, &reactor);
  int send_buffer_bytes = 8 * 1024;
  ASSERT_EQ(::setsockopt(rc_fd_, SOL_SOCKET, SO_SNDBUF, &send_buffer_bytes, sizeof(send_buffer_bytes)), 0);
  std::atomic<bool> saw_pause{false};
  HandleLookups(kPadding, [this, &saw_pause](const std::string& /*key*/) {
    if (conn_->ReadPausedForTest()) {
      saw_pause = true;
    }
  });
  ASSERT_TRUE(reactor.Register(conn_));

  std::thread writer([this]() {
    const std::string requests = Requests(kCount);
    for (size_t sent = 0; sent < requests.size();) {
      const ssize_t n = ::send(peer_fd_, requests.data() + sent, requests.size() - sent, 0);
      if (n <= 0) {
        return;
      }
      sent += static_cast<size_t>(n);
    }
  });
  const std::string expected = Replies(kCount, kPadding);
  std::string received;
  char buffer[1500];
  while (received.size() < expected.size() && WaitReadable(peer_fd_, 5000)) {
    const ssize_t n = ::recv(peer_fd_, buffer, sizeof(buffer), 0);
    if (n <= 0) {
      break;
    }
    received.append(buffer, static_cast<size_t>(n));
    if (received.size() % 7 == 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
  }
  writer.join();
  EXPECT_TRUE(received == expected) << "received " << received.size() << " of " << expected.size() << " bytes";
  EXPECT_TRUE(saw_pause) << "the run must cross the pause watermark";
  EXPECT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(conn_->PendingWriteBytes(), 0U);
  reactor.Stop();
}

}  // namespace
}  // namespace mygramdb::server
