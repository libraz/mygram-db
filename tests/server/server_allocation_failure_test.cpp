/**
 * @file server_allocation_failure_test.cpp
 * @brief Running out of memory costs one connection, not the server or its bookkeeping
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <arpa/inet.h>
#include <netinet/in.h>
#include <spdlog/spdlog.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <new>

#include "reactor_connection_fixture.h"
#include "server/connection_acceptor.h"
#include "server/http_server.h"
#include "server/rate_limiter.h"
#include "server/tcp_server.h"

namespace {

/// Refuses allocations of the thread that makes allocation number `occurrence` of a size in the range.
struct FailurePlan {
  std::atomic<uint64_t> generation{0};
  std::atomic<size_t> min_size{std::numeric_limits<size_t>::max()};
  std::atomic<size_t> max_size{0};
  std::atomic<int64_t> occurrence{0};
  std::atomic<int64_t> skip{0};
  std::atomic<int64_t> refusals{0};
  std::atomic<int64_t> refused{0};
  std::atomic<const void*> spared_thread{nullptr};

  /// The thread that makes the chosen allocation is refused @p count allocations, after @p skipped more of them.
  void Arm(size_t smallest, size_t largest, int64_t nth, int64_t skipped, int64_t count) {
    Disarm();
    refused = 0;
    occurrence = nth;
    skip = skipped;
    refusals = count;
    max_size = largest;
    min_size = smallest;
  }

  /// The calling thread is refused @p count allocations, after @p skipped more of them.
  void ArmThisThread(int64_t skipped, int64_t count);

  /// Every thread but the calling one is refused every allocation.
  void ArmOtherThreads();

  void Disarm() {
    spared_thread = nullptr;
    min_size = std::numeric_limits<size_t>::max();
    ++generation;
  }
};

FailurePlan g_plan;
thread_local uint64_t t_generation = 0;
thread_local int64_t t_skip = 0;
thread_local int64_t t_refusals = 0;

void FailurePlan::ArmThisThread(int64_t skipped, int64_t count) {
  Disarm();
  refused = 0;
  t_generation = generation;
  t_skip = skipped;
  t_refusals = count;
}

void FailurePlan::ArmOtherThreads() {
  Disarm();
  refused = 0;
  spared_thread = &t_refusals;
}

bool RefuseAllocation(std::size_t size) {
  if (const void* spared = g_plan.spared_thread; spared != nullptr) {
    if (spared == &t_refusals) {
      return false;
    }
    ++g_plan.refused;
    return true;
  }
  if (size >= g_plan.min_size && size <= g_plan.max_size && g_plan.occurrence.fetch_sub(1) == 1) {
    t_generation = g_plan.generation;
    t_skip = g_plan.skip;
    t_refusals = g_plan.refusals;
  }
  if (t_refusals == 0 || t_generation != g_plan.generation) {
    return false;
  }
  if (t_skip > 0) {
    --t_skip;
    return false;
  }
  --t_refusals;
  ++g_plan.refused;
  return true;
}

}  // namespace

// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
[[gnu::noinline]] void* operator new(std::size_t size) {
  void* memory = RefuseAllocation(size) ? nullptr : std::malloc(size == 0 ? 1 : size);
  if (memory == nullptr) {
    throw std::bad_alloc();
  }
  return memory;
}

// Replaced too: AddressSanitizer brings its own, whose memory the delete below must not free.
[[gnu::noinline]] void* operator new(std::size_t size, const std::nothrow_t& /*tag*/) noexcept {
  try {
    return ::operator new(size);
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}

// Not inlined: GCC would see free() on a pointer from operator new and warn of a mismatch.
[[gnu::noinline]] void operator delete(void* memory) noexcept {
  std::free(memory);
}

[[gnu::noinline]] void operator delete(void* memory, std::size_t /*size*/) noexcept {
  std::free(memory);
}
// NOLINTEND(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)

namespace mygramdb::server {
namespace {

template <typename Condition>
bool WaitUntil(Condition&& condition) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!condition()) {
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

TEST(RateLimiterAllocationFailureTest, ClientIsTrackedWholeOrNotAtAll) {
  // Longer than a small string, so each copy of it allocates.
  const std::string client = "2001:0db8:0000:0000:0000:0000:0000:0001";
  const std::string other = "2001:0db8:0000:0000:0000:0000:0000:0002";
  bool refused = true;
  for (int64_t failing = 0; refused; ++failing) {
    SCOPED_TRACE(failing);
    RateLimiter limiter(10, 1, /*max_clients=*/1);
    g_plan.ArmThisThread(failing, 1);
    try {
      (void)limiter.AllowRequest(client);
    } catch (const std::bad_alloc&) {
    }
    g_plan.Disarm();
    refused = g_plan.refused > 0;
    EXPECT_EQ(limiter.GetTrackedClientCount(), refused ? 0U : 1U);
    EXPECT_TRUE(limiter.AllowRequest(client));
    EXPECT_TRUE(limiter.AllowRequest(other));
    EXPECT_EQ(limiter.GetTrackedClientCount(), 1U);
  }
}

TEST(ThreadPoolAllocationFailureTest, WorkerOutlivesATaskWhoseFailureCannotBeLogged) {
  ThreadPool pool(1);
  const auto fail = [&pool](auto exception) {
    ASSERT_TRUE(pool.Submit([exception]() {
      g_plan.ArmThisThread(0, std::numeric_limits<int64_t>::max());
      throw exception;
    }));
    EXPECT_TRUE(WaitUntil([] { return g_plan.refused > 0; }));
    g_plan.Disarm();
    std::atomic<bool> ran{false};
    ASSERT_TRUE(pool.Submit([&ran]() { ran = true; }));
    EXPECT_TRUE(WaitUntil([&ran] { return ran.load(); }));
    g_plan.refused = 0;
  };
  fail(std::bad_alloc());
  fail(0);
}

TEST(ThreadPoolAllocationFailureTest, ShutdownRunsQueuedTasks) {
  ThreadPool pool(1);
  std::atomic<bool> release{false};
  std::atomic<bool> ran{false};
  ASSERT_TRUE(pool.Submit([&release]() { WaitUntil([&release] { return release.load(); }); }));
  ASSERT_TRUE(pool.Submit([&ran]() { ran = true; }));
  const auto level = spdlog::get_level();
  spdlog::set_level(spdlog::level::debug);
  g_plan.ArmThisThread(0, std::numeric_limits<int64_t>::max());
  release = true;
  pool.Shutdown();
  g_plan.Disarm();
  spdlog::set_level(level);
  EXPECT_TRUE(ran);
}

TEST(IoReactorAllocationFailureTest, FailedStartIsReportedToTheCaller) {
  // The buffer for the events of one poll, which the event loop would otherwise allocate itself.
  constexpr size_t kBuffer = 64 * sizeof(reactor::ReadyEvent);
  IoReactor reactor{ReactorConfig{}};
  g_plan.Arm(kBuffer, kBuffer, 1, 0, 1);
  EXPECT_THROW((void)reactor.Start(), std::bad_alloc);
  g_plan.Disarm();
  EXPECT_EQ(g_plan.refused.load(), 1);
  EXPECT_FALSE(reactor.IsRunning());
}

TEST(IoReactorAllocationFailureTest, FailedStartLeavesAReactorThatCanStart) {
  int64_t failing = 0;
  for (bool refused = true; refused; ++failing) {
    SCOPED_TRACE(failing);
    IoReactor reactor{ReactorConfig{}};
    g_plan.ArmThisThread(failing, 1);
    try {
      (void)reactor.Start();
    } catch (const std::bad_alloc&) {
    }
    g_plan.Disarm();
    refused = g_plan.refused > 0;
    reactor.Stop();
    EXPECT_TRUE(reactor.Start());
    reactor.Stop();
  }
  EXPECT_GT(failing, 1);
}

/// Has no memory for the text of a failed wake-up.
class UnwakeableMultiplexer final : public reactor::EventMultiplexer {
 public:
  using Result = mygram::utils::Expected<void, mygram::utils::Error>;
  Result Open() override { return {}; }
  Result Add(int /*fd*/, uint8_t /*interest*/, reactor::RegistrationToken /*token*/) override { return {}; }
  Result Modify(int /*fd*/, uint8_t /*interest*/, reactor::RegistrationToken /*token*/) override { return {}; }
  Result Remove(int /*fd*/) override { return {}; }
  Result Poll(int /*timeout_ms*/, std::vector<reactor::ReadyEvent>& /*out*/) override {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    return {};
  }
  const char* Name() const override { return "unwakeable"; }
  Result Wake() override { throw std::bad_alloc(); }
};

TEST(IoReactorAllocationFailureTest, StopEndsWhenTheWakeUpFails) {
  IoReactor reactor{ReactorConfig{}};
  reactor.SetMultiplexerFactoryForTest([] { return std::make_unique<UnwakeableMultiplexer>(); });
  ASSERT_TRUE(reactor.Start());
  EXPECT_NO_THROW(reactor.Stop());
}

TEST(IoReactorAllocationFailureTest, EventLoopStartsWithoutAllocating) {
  IoReactor reactor{ReactorConfig{}};
  g_plan.ArmOtherThreads();
  ASSERT_TRUE(reactor.Start());
  reactor.Stop();
  g_plan.Disarm();
  EXPECT_EQ(g_plan.refused.load(), 0);
}

class AcceptThreadAllocationFailureTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ServerConfig config;
    config.port = 0;
    config.host = "127.0.0.1";
    acceptor_ = std::make_unique<ConnectionAcceptor>(config);
    acceptor_->SetReactorHandler([](int /*fd*/) { return false; });
    ASSERT_TRUE(acceptor_->Start());
  }

  void TearDown() override {
    g_plan.Disarm();
    spdlog::set_level(level_);
  }

  const spdlog::level::level_enum level_ = spdlog::get_level();
  std::unique_ptr<ConnectionAcceptor> acceptor_;
};

TEST_F(AcceptThreadAllocationFailureTest, StartsAndEndsWithoutAllocating) {
  spdlog::set_level(spdlog::level::info);
  g_plan.ArmOtherThreads();
  ASSERT_TRUE(acceptor_->StartAccepting());
  acceptor_->Stop();
  g_plan.Disarm();
  EXPECT_EQ(g_plan.refused.load(), 0);
}

TEST_F(AcceptThreadAllocationFailureTest, DropsDebugLinesItCannotBuild) {
  spdlog::set_level(spdlog::level::debug);
  g_plan.ArmOtherThreads();
  ASSERT_TRUE(acceptor_->StartAccepting());
  EXPECT_TRUE(WaitUntil([] { return g_plan.refused > 0; }));
  g_plan.ArmOtherThreads();
  acceptor_->Stop();
  g_plan.Disarm();
  EXPECT_GT(g_plan.refused.load(), 0);
}

class TcpServerAllocationFailureTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ServerConfig config;
    config.port = 0;
    config.host = "127.0.0.1";
    config.allow_cidrs = {"127.0.0.1/32"};
    // A connection counted twice or never uncounted leaves no room for the next one.
    config.max_connections = 1;
    // No such directory: the scan of an existing one allocates inside libstdc++, which ends the process on failure.
    server_ = std::make_unique<TcpServer>(config, std::unordered_map<std::string, TableContext*>{},
                                          ::testing::TempDir() + "no_dump_directory");
    ASSERT_TRUE(server_->Start());
  }

  void TearDown() override {
    g_plan.Disarm();
    EXPECT_TRUE(server_->Stop());
  }

  int Connect() const {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server_->GetPort());
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(::connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)), 0);
    return fd;
  }

  /// Whether a new connection is answered, and leaves nothing behind.
  bool Serves() const {
    const int fd = Connect();
    const bool sent = ::send(fd, "BOGUS\r\n", 7, 0) == 7;
    const bool answered = sent && WaitReadable(fd) && ReceiveAvailable(fd).rfind("ERROR 3", 0) == 0;
    ::close(fd);
    return answered && WaitUntil([this] { return server_->GetConnectionCount() == 0; });
  }

  std::unique_ptr<TcpServer> server_;
};

TEST_F(TcpServerAllocationFailureTest, ReadBufferGrowthCostsOneConnection) {
  ASSERT_TRUE(Serves());
  const int fd = Connect();
  constexpr size_t kGrowth = 32768;
  const std::string tail(4 * kGrowth, 'x');
  g_plan.Arm(kGrowth, ReactorConnection::kMaxReadBufferBytes, 1, 0, 1);
  ASSERT_EQ(::send(fd, tail.data(), tail.size(), 0), static_cast<ssize_t>(tail.size()));
  EXPECT_TRUE(WaitUntil([] { return g_plan.refused > 0; }));
  g_plan.Disarm();
  EXPECT_TRUE(WaitUntil([this] { return server_->GetConnectionCount() == 0; }));
  ::close(fd);
  EXPECT_TRUE(Serves());
}

TEST_F(TcpServerAllocationFailureTest, AcceptingCostsOneConnection) {
  ASSERT_TRUE(Serves());
  // The connection object starts the plan; no other allocation of the accept thread has its size.
  constexpr size_t kObject = sizeof(ReactorConnection);
  int64_t failing = 0;
  for (bool refused = true; refused; ++failing) {
    SCOPED_TRACE(failing);
    g_plan.Arm(kObject, kObject + 64, 1, failing, 1);
    const int fd = Connect();
    ASSERT_TRUE(WaitUntil([] { return g_plan.occurrence <= 0; }));
    // Closed by the server when refused, else idle.
    (void)WaitReadable(fd, 50);
    refused = g_plan.refused > 0;
    g_plan.Disarm();
    ::close(fd);
    ASSERT_TRUE(WaitUntil([this] { return server_->GetConnectionCount() == 0; }));
    ASSERT_TRUE(Serves());
  }
  // Refused at least: the object, one entry in the multiplexer and two in the reactor.
  EXPECT_GT(failing, 4);
}

TEST_F(TcpServerAllocationFailureTest, DestructorEndsConnectionsAndThreads) {
  const auto level = spdlog::get_level();
  for (const auto tried : {spdlog::level::info, spdlog::level::debug}) {
    SCOPED_TRACE(tried);
    SetUp();
    const int fd = Connect();
    ASSERT_TRUE(WaitUntil([this] { return server_->GetConnectionCount() == 1; }));
    spdlog::set_level(tried);
    g_plan.ArmThisThread(0, std::numeric_limits<int64_t>::max());
    server_.reset();
    g_plan.Disarm();
    spdlog::set_level(level);
    EXPECT_GT(g_plan.refused.load(), 0);
    char byte = 0;
    EXPECT_EQ(::recv(fd, &byte, 1, 0), 0);
    ::close(fd);
  }
  SetUp();
}

TEST_F(TcpServerAllocationFailureTest, FailedStartLeavesAServerThatCanStart) {
  for (const int64_t count : {int64_t{1}, std::numeric_limits<int64_t>::max()}) {
    int64_t failing = 0;
    for (bool refused = true; refused; ++failing) {
      SCOPED_TRACE(std::to_string(failing) + " of " + std::to_string(count));
      ASSERT_TRUE(server_->Stop());
      g_plan.ArmThisThread(failing, count);
      try {
        (void)server_->Start();
      } catch (const std::bad_alloc&) {
      }
      g_plan.Disarm();
      refused = g_plan.refused > 0;
    }
    EXPECT_GT(failing, 1);
    EXPECT_TRUE(Serves());
  }
}

class HttpServerAllocationFailureTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Bound without listening, so the port is taken until the holder is closed.
    holder_ = ::socket(AF_INET, SOCK_STREAM, 0);
    socklen_t size = sizeof(address_);
    address_.sin_family = AF_INET;
    address_.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(::bind(holder_, reinterpret_cast<const sockaddr*>(&address_), size), 0);
    ASSERT_EQ(::getsockname(holder_, reinterpret_cast<sockaddr*>(&address_), &size), 0);
    config_.bind = "127.0.0.1";
    config_.port = ntohs(address_.sin_port);
    config_.allow_cidrs = {"127.0.0.1/32"};
  }

  void TearDown() override {
    g_plan.Disarm();
    ReleasePort();
  }

  void ReleasePort() {
    if (holder_ >= 0) {
      ::close(holder_);
      holder_ = -1;
    }
  }

  /// Whether a request on @p fd is answered. Its worker allocates nothing between the answer and the next request.
  static bool Answers(int fd, const std::string& connection) {
    const std::string request = "GET /health/live HTTP/1.1\r\nHost: x\r\nConnection: " + connection + "\r\n\r\n";
    return ::send(fd, request.data(), request.size(), 0) == static_cast<ssize_t>(request.size()) && WaitReadable(fd) &&
           ReceiveAvailable(fd).rfind("HTTP/1.1 200", 0) == 0;
  }

  /// Whether a request is answered. The accept loop and its workers are up after that.
  bool Serves() const {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    const bool answered =
        ::connect(fd, reinterpret_cast<const sockaddr*>(&address_), sizeof(address_)) == 0 && Answers(fd, "close");
    ::close(fd);
    return answered;
  }

  /// Start a server with each allocation of the start refused in turn, alone or with all that follow, and end it.
  template <typename End>
  void RefuseEachAllocationOfAStart(End&& end) {
    for (const int64_t count : {int64_t{1}, std::numeric_limits<int64_t>::max()}) {
      int64_t failing = 0;
      for (bool refused = true; refused; ++failing) {
        SCOPED_TRACE(std::to_string(failing) + " of " + std::to_string(count));
        HttpServer server(config_, {});
        g_plan.ArmThisThread(failing, count);
        try {
          (void)server.Start();
        } catch (const std::bad_alloc&) {
        }
        g_plan.Disarm();
        refused = g_plan.refused > 0;
        end(server);
      }
      EXPECT_GT(failing, 1);
    }
  }

  HttpServerConfig config_;
  sockaddr_in address_{};
  int holder_ = -1;
};

TEST_F(HttpServerAllocationFailureTest, StopEndsAndCanBeRepeated) {
  ReleasePort();
  HttpServer server(config_, {});
  ASSERT_TRUE(server.Start());
  g_plan.ArmThisThread(0, std::numeric_limits<int64_t>::max());
  EXPECT_NO_THROW(server.Stop());
  g_plan.Disarm();
  EXPECT_GT(g_plan.refused.load(), 0);
  EXPECT_FALSE(server.IsRunning());
  server.Stop();
  ASSERT_TRUE(server.Start());
  EXPECT_TRUE(Serves());
}

TEST_F(HttpServerAllocationFailureTest, ListenerThatFailsLeavesAStoppedServer) {
  ReleasePort();
  HttpServer server(config_, {});
  ASSERT_TRUE(server.Start());
  ASSERT_TRUE(Serves());
  g_plan.ArmOtherThreads();
  server.ForceListenerExitForTesting();
  EXPECT_TRUE(WaitUntil([&server] { return !server.IsRunning(); }));
  g_plan.Disarm();
  EXPECT_GT(g_plan.refused.load(), 0);
  server.Stop();
  ASSERT_TRUE(server.Start());
  EXPECT_TRUE(Serves());
}

TEST_F(HttpServerAllocationFailureTest, ConnectionOverTheLimitIsRefusedWithoutItsLogLine) {
  ReleasePort();
  config_.max_connections = 1;
  HttpServer server(config_, {});
  ASSERT_TRUE(server.Start());
  const int held = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_EQ(::connect(held, reinterpret_cast<const sockaddr*>(&address_), sizeof(address_)), 0);
  // The count alone goes up before the connection is queued, which allocates as well.
  ASSERT_TRUE(Answers(held, "keep-alive"));
  ASSERT_EQ(server.GetActiveConnectionCount(), 1U);
  g_plan.ArmOtherThreads();
  EXPECT_FALSE(Serves());
  g_plan.Disarm();
  EXPECT_GT(g_plan.refused.load(), 0);
  EXPECT_TRUE(server.IsRunning());
  ::close(held);
  EXPECT_TRUE(WaitUntil([this] { return Serves(); }));
}

TEST_F(HttpServerAllocationFailureTest, ListenerWithoutWorkersFailsTheStart) {
  ReleasePort();
  HttpServer server(config_, {});
  g_plan.ArmOtherThreads();
  const auto started = server.Start();
  g_plan.Disarm();
  EXPECT_GT(g_plan.refused.load(), 0);
  EXPECT_FALSE(started);
  EXPECT_FALSE(server.IsRunning());
  server.Stop();
  ASSERT_TRUE(server.Start());
  EXPECT_TRUE(Serves());
}

TEST_F(HttpServerAllocationFailureTest, FailedStartLeavesAServerThatCanStart) {
  ReleasePort();
  RefuseEachAllocationOfAStart([this](HttpServer& server) {
    server.Stop();
    ASSERT_TRUE(server.Start());
    EXPECT_TRUE(Serves());
  });
}

TEST_F(HttpServerAllocationFailureTest, FailedBindLeavesAServerThatCanBeDestroyed) {
  RefuseEachAllocationOfAStart([](HttpServer& server) { EXPECT_FALSE(server.IsRunning()); });
}

class DrainAllocationFailureTest : public ReactorConnectionTest {
 protected:
  /// Refuse @p refusals allocations in a row from the one that refills the frame queue in the drain worker.
  void FailRefill(int64_t refusals) {
    constexpr size_t kFrameBytes = 500;
    std::string requests;
    for (int i = 0; i < 8; ++i) {
      requests += std::string(kFrameBytes, 'x') + "\r\n";
    }
    IoReactor reactor{ReactorConfig{}};
    std::atomic<int> closed{0};
    reactor.SetCloseCallback([&closed](int /*fd*/) { ++closed; });
    ASSERT_TRUE(reactor.Start());
    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    auto conn = ReactorConnection::Create(fds[1], &reactor, harness_.dispatcher.get(), pool_.get(), nullptr,
                                          ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                          /*max_pending_frames=*/4);
    const std::weak_ptr<ReactorConnection> alive = conn;
    WriteAll(fds[0], requests);
    // The event loop queues three frames and pauses; the fourth is extracted by the drain worker.
    // A standard library may round the allocation of a string up.
    const size_t allocated = std::string(kFrameBytes, 'x').capacity() + 1;
    g_plan.Arm(allocated, allocated, 4, 0, refusals);
    ASSERT_TRUE(reactor.Register(std::move(conn)));
    EXPECT_TRUE(WaitUntil([] { return g_plan.refused > 0; }));
    EXPECT_TRUE(WaitUntil([&closed] { return closed == 1; }));
    g_plan.Disarm();
    EXPECT_EQ(reactor.ConnectionCount(), 0U);
    EXPECT_TRUE(WaitUntil([&alive] { return alive.expired(); }));
    // The pointer expires before the destructor on the drain worker gives the budget back.
    EXPECT_TRUE(WaitUntil([&reactor] { return reactor.MemoryBudget()->UsedBytes() == 0; }))
        << reactor.MemoryBudget()->UsedBytes() << " bytes are still charged";
    reactor.Stop();
    ::close(fds[0]);
  }
};

TEST_F(DrainAllocationFailureTest, ConnectionIsRegisteredWholeOrNotAtAll) {
  int64_t failing = 0;
  for (bool refused = true; refused; ++failing) {
    SCOPED_TRACE(failing);
    IoReactor reactor{ReactorConfig{}};
    ASSERT_TRUE(reactor.Start());
    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    auto conn = ReactorConnection::Create(fds[1], &reactor, harness_.dispatcher.get(), pool_.get(), nullptr);
    g_plan.ArmThisThread(failing, 1);
    try {
      (void)reactor.Register(conn);
    } catch (const std::bad_alloc&) {
    }
    g_plan.Disarm();
    refused = g_plan.refused > 0;
    EXPECT_EQ(reactor.ConnectionCount(), refused ? 0U : 1U);
    if (refused) {
      EXPECT_TRUE(reactor.Register(conn));
    }
    EXPECT_EQ(reactor.ConnectionCount(), 1U);
    reactor.Stop();
    ::close(fds[0]);
  }
  // Two entries in the reactor and at least one in the multiplexer.
  EXPECT_GT(failing, 2);
}

TEST_F(DrainAllocationFailureTest, FailedRefillGivesBackTheSharedBudget) {
  FailRefill(1);
}

TEST_F(DrainAllocationFailureTest, ConnectionIsClosedWhenTheFailureCannotBeLogged) {
  for (int64_t refusals = 2; refusals <= 12; ++refusals) {
    SCOPED_TRACE(refusals);
    FailRefill(refusals);
  }
}

}  // namespace
}  // namespace mygramdb::server
