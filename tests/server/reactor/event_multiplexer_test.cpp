/**
 * @file event_multiplexer_test.cpp
 * @brief Parameterised test suite for all EventMultiplexer backends.
 *
 * Each TYPED_TEST runs against MockEventMultiplexer and—when the build
 * platform matches—against the real kernel backend (EpollMultiplexer on
 * Linux, KqueueMultiplexer on macOS/BSD).  Backend-specific behaviour is
 * guarded with `if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>)`
 * so the test binary compiles on every platform without dead-code warnings.
 */

#include "server/reactor/event_multiplexer.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "mock_event_multiplexer.h"

#if defined(__linux__)
#include "server/reactor/epoll_multiplexer.h"
#endif

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
#include "server/reactor/kqueue_multiplexer.h"
#endif

namespace mygramdb::server::reactor {

// ---------------------------------------------------------------------------
// Type list
// ---------------------------------------------------------------------------

using BackendTypes = ::testing::Types<MockEventMultiplexer
#if defined(__linux__)
                                      ,
                                      EpollMultiplexer
#endif
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
                                      ,
                                      KqueueMultiplexer
#endif
                                      >;

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

template <typename MuxT>
class EventMultiplexerTest : public ::testing::Test {
 protected:
  std::unique_ptr<MuxT> mux;

  void SetUp() override {
    mux = std::make_unique<MuxT>();
    ASSERT_TRUE(mux->Open().has_value()) << "Open() failed in SetUp";
  }

  void TearDown() override {
    if constexpr (std::is_same_v<MuxT, MockEventMultiplexer>) {
      mux->Shutdown();
    }
    for (int fd : open_fds_) {
      ::close(fd);
    }
    open_fds_.clear();
  }

  /// Create a connected Unix-domain socketpair and track both fds for cleanup.
  std::pair<int, int> MakeSocketPair() {
    int fds[2] = {-1, -1};
    EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0) << "socketpair failed";
    open_fds_.push_back(fds[0]);
    open_fds_.push_back(fds[1]);
    return {fds[0], fds[1]};
  }

  /// Set fd non-blocking (best-effort; not required by these tests).
  void SetNonblocking(int /*fd*/) {}

  /// Remove fd from the tracked cleanup set (caller will close it manually).
  void UntrackFd(int fd) { open_fds_.erase(std::remove(open_fds_.begin(), open_fds_.end(), fd), open_fds_.end()); }

 private:
  std::vector<int> open_fds_;
};

/// Names each instantiation after the kind of backend it runs against.
struct BackendNames {
  template <typename MuxT>
  static std::string GetName(int /*index*/) {
    return std::is_same_v<MuxT, MockEventMultiplexer> ? "Mock" : "Kernel";
  }
};

TYPED_TEST_SUITE(EventMultiplexerTest, BackendTypes, BackendNames);

// ---------------------------------------------------------------------------
// 1. OpenReturnsAlreadyOpenOnSecondCall
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, OpenReturnsAlreadyOpenOnSecondCall) {
  // SetUp already called Open() once.
  auto result = this->mux->Open();
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kNetworkReactorAlreadyOpen);
}

// ---------------------------------------------------------------------------
// 2. AddThenRemoveIsClean
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, AddThenRemoveIsClean) {
  auto [r, w] = this->MakeSocketPair();
  ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());
  ASSERT_TRUE(this->mux->Remove(r).has_value());
}

// ---------------------------------------------------------------------------
// 3. RemoveUnknownFdIsIdempotent
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, RemoveUnknownFdIsIdempotent) {
  // 999999 is almost certainly not a valid registered fd.
  EXPECT_TRUE(this->mux->Remove(999999).has_value());
}

// ---------------------------------------------------------------------------
// 4. ModifyUnknownFdFails
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, ModifyUnknownFdFails) {
  auto result = this->mux->Modify(999999, event::kReadable);
  EXPECT_FALSE(result.has_value());
}

// ---------------------------------------------------------------------------
// 5. PollZeroTimeoutReturnsImmediately
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, PollZeroTimeoutReturnsImmediately) {
  auto [r, w] = this->MakeSocketPair();
  ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());

  std::vector<ReadyEvent> out;
  auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(this->mux->Poll(0, out).has_value());
  auto elapsed = std::chrono::steady_clock::now() - start;

  // No data written, so nothing readable; timeout 0 returns immediately.
  EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count(), 50);
  // For Mock with no injected events: out is empty.
  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    EXPECT_TRUE(out.empty());
  }
}

// ---------------------------------------------------------------------------
// 6. PollDetectsReadable
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, PollDetectsReadable) {
  std::vector<ReadyEvent> out;

  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    ASSERT_TRUE(this->mux->Add(42, event::kReadable).has_value());
    this->mux->InjectReadable(42);
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].fd, 42);
    EXPECT_NE(out[0].events & event::kReadable, 0);
  } else {
    auto [r, w] = this->MakeSocketPair();
    ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());
    char c = 'x';
    ASSERT_EQ(::write(w, &c, 1), 1);
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0].fd, r);
    EXPECT_NE(out[0].events & event::kReadable, 0);
  }
}

// ---------------------------------------------------------------------------
// 7. PollDetectsHangupOnPeerClose
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, PollDetectsHangupOnPeerClose) {
  std::vector<ReadyEvent> out;

  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    ASSERT_TRUE(this->mux->Add(77, event::kReadable).has_value());
    this->mux->InjectHangup(77);
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    ASSERT_EQ(out.size(), 1U);
    EXPECT_NE(out[0].events & event::kHangup, 0);
  } else {
    auto [r, w] = this->MakeSocketPair();
    ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());
    // Close the peer; the kernel delivers a hangup/EOF on r.
    this->UntrackFd(w);
    ::close(w);
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    ASSERT_GE(out.size(), 1U);
    EXPECT_NE(out[0].events & event::kHangup, 0);
  }
}

// ---------------------------------------------------------------------------
// 8. DisarmingReadAfterEofDoesNotRefire
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, DisarmingReadAfterEofDoesNotRefire) {
  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    GTEST_SKIP() << "Kernel level-trigger behaviour is not modelled by the mock";
  } else {
    auto [server_end, peer_end] = this->MakeSocketPair();
    ASSERT_TRUE(this->mux->Add(server_end, event::kReadable).has_value());
    ASSERT_EQ(::shutdown(peer_end, SHUT_WR), 0);

    std::vector<ReadyEvent> out;
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    ASSERT_FALSE(out.empty());
    bool saw_eof = false;
    for (const auto& ready : out) {
      if (ready.fd == server_end && (ready.events & (event::kReadable | event::kHangup)) != event::kNone) {
        saw_eof = true;
      }
    }
    ASSERT_TRUE(saw_eof);

    char byte = 0;
    ASSERT_EQ(::recv(server_end, &byte, 1, 0), 0);
    ASSERT_TRUE(this->mux->Modify(server_end, event::kNone).has_value());

    // EOF is level-ready. If the backend leaves its EOF source armed, every
    // non-blocking poll below returns immediately with the same fd.
    for (int iteration = 0; iteration < 100; ++iteration) {
      ASSERT_TRUE(this->mux->Poll(0, out).has_value()) << "iteration " << iteration;
      EXPECT_TRUE(out.empty()) << "EOF re-fired after read disarm at iteration " << iteration;
    }
  }
}

// A Unix-domain peer that closes completely raises a hangup the kernel does not
// let a poller mask. With no interest armed it must stay silent, or the event
// loop spins until the in-flight request finishes.
TYPED_TEST(EventMultiplexerTest, NoInterestSilencesHangupUntilRearmed) {
  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    GTEST_SKIP() << "Kernel level-trigger behaviour is not modelled by the mock";
  } else {
    auto [server_end, peer_end] = this->MakeSocketPair();
    ASSERT_TRUE(this->mux->Add(server_end, event::kReadable).has_value());
    this->UntrackFd(peer_end);
    ::close(peer_end);

    std::vector<ReadyEvent> out;
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    ASSERT_FALSE(out.empty());

    ASSERT_TRUE(this->mux->Modify(server_end, event::kNone).has_value());
    ASSERT_TRUE(this->mux->Poll(0, out).has_value());
    EXPECT_TRUE(out.empty()) << "hangup reported with no interest armed";
    EXPECT_TRUE(this->mux->Modify(server_end, event::kNone).has_value()) << "disarming twice must succeed";

    ASSERT_TRUE(this->mux->Modify(server_end, event::kReadable).has_value());
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    EXPECT_FALSE(out.empty()) << "re-armed interest must report the hangup again";
    EXPECT_TRUE(this->mux->Remove(server_end).has_value());
  }
}

// ---------------------------------------------------------------------------
// 9. LevelTriggeredRefires
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, LevelTriggeredRefires) {
  std::vector<ReadyEvent> out;

  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    ASSERT_TRUE(this->mux->Add(55, event::kReadable).has_value());
    this->mux->InjectReadable(55);
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    ASSERT_EQ(out.size(), 1U);
    // Inject again to simulate level-triggered re-report.
    this->mux->InjectReadable(55);
    out.clear();
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    ASSERT_EQ(out.size(), 1U);
  } else {
    auto [r, w] = this->MakeSocketPair();
    ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());
    char c = 'x';
    ASSERT_EQ(::write(w, &c, 1), 1);

    // Give the kernel a moment to deliver.
    std::this_thread::sleep_for(std::chrono::milliseconds(10));

    // First poll — readable.
    ASSERT_TRUE(this->mux->Poll(200, out).has_value());
    ASSERT_GE(out.size(), 1U) << "first Poll did not see readable event";
    EXPECT_NE(out[0].events & event::kReadable, 0);

    // Do NOT drain the socket. Level-triggered: second poll must re-fire.
    out.clear();
    ASSERT_TRUE(this->mux->Poll(200, out).has_value());
    ASSERT_GE(out.size(), 1U) << "level-triggered re-fire missing on second Poll";
    EXPECT_NE(out[0].events & event::kReadable, 0);
  }
}

// ---------------------------------------------------------------------------
// 9. WritableDetectedOnEmptyBuffer
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, WritableDetectedOnEmptyBuffer) {
  std::vector<ReadyEvent> out;

  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    ASSERT_TRUE(this->mux->Add(33, event::kWritable).has_value());
    this->mux->InjectWritable(33);
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    ASSERT_EQ(out.size(), 1U);
    EXPECT_NE(out[0].events & event::kWritable, 0);
  } else {
    auto [r, w] = this->MakeSocketPair();
    // Arm writable on r: an un-full socket buffer is immediately writable.
    ASSERT_TRUE(this->mux->Add(r, event::kWritable).has_value());
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    ASSERT_GE(out.size(), 1U);
    EXPECT_NE(out[0].events & event::kWritable, 0);
  }
}

// ---------------------------------------------------------------------------
// 10. ModifyArmsAndDisarmsWritable
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, ModifyArmsAndDisarmsWritable) {
  std::vector<ReadyEvent> out;

  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    ASSERT_TRUE(this->mux->Add(11, event::kReadable).has_value());
    // No injected events; Poll(0) returns empty.
    ASSERT_TRUE(this->mux->Poll(0, out).has_value());
    EXPECT_TRUE(out.empty());

    // Arm writable.
    ASSERT_TRUE(this->mux->Modify(11, event::kReadable | event::kWritable).has_value());
    this->mux->InjectWritable(11);
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    EXPECT_GE(out.size(), 1U);

    // Disarm writable; no more injected events.
    ASSERT_TRUE(this->mux->Modify(11, event::kReadable).has_value());
    out.clear();
    ASSERT_TRUE(this->mux->Poll(0, out).has_value());
    EXPECT_TRUE(out.empty());
  } else {
    auto [r, w] = this->MakeSocketPair();
    // Register readable-only; nothing readable yet.
    ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());
    ASSERT_TRUE(this->mux->Poll(0, out).has_value());
    EXPECT_TRUE(out.empty());

    // Add writable interest; socket buffer is empty so immediately writable.
    ASSERT_TRUE(this->mux->Modify(r, event::kReadable | event::kWritable).has_value());
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    bool found_writable = false;
    for (const auto& ev : out) {
      if ((ev.events & event::kWritable) != 0) {
        found_writable = true;
      }
    }
    EXPECT_TRUE(found_writable);

    // Disarm writable; Poll(0) should return empty (nothing readable either).
    ASSERT_TRUE(this->mux->Modify(r, event::kReadable).has_value());
    out.clear();
    ASSERT_TRUE(this->mux->Poll(0, out).has_value());
    EXPECT_TRUE(out.empty());
  }
}

// ---------------------------------------------------------------------------
// 11. PollBatchReturnsMultiple
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, PollBatchReturnsMultiple) {
  constexpr int kCount = 5;
  std::vector<ReadyEvent> out;

  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    for (int i = 100; i < 100 + kCount; ++i) {
      ASSERT_TRUE(this->mux->Add(i, event::kReadable).has_value());
      this->mux->InjectReadable(i);
    }
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    EXPECT_EQ(static_cast<int>(out.size()), kCount);
  } else {
    std::vector<std::pair<int, int>> pairs;
    for (int i = 0; i < kCount; ++i) {
      pairs.push_back(this->MakeSocketPair());
    }
    for (auto& [r, w] : pairs) {
      ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());
      char c = 'x';
      ASSERT_EQ(::write(w, &c, 1), 1);
    }
    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    EXPECT_EQ(static_cast<int>(out.size()), kCount);
  }
}

// ---------------------------------------------------------------------------
// 12. PollOutVectorIsReused
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, PollOutVectorIsReused) {
  std::vector<ReadyEvent> out;

  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    ASSERT_TRUE(this->mux->Add(200, event::kReadable).has_value());
    this->mux->InjectReadable(200);
    ASSERT_TRUE(this->mux->Poll(100, out).has_value());
    ASSERT_EQ(out.size(), 1U);

    // Second call with same vector — must clear first.
    ASSERT_TRUE(this->mux->Poll(0, out).has_value());
    EXPECT_TRUE(out.empty()) << "Poll did not clear out on second call";
  } else {
    auto [r, w] = this->MakeSocketPair();
    ASSERT_TRUE(this->mux->Add(r, event::kReadable).has_value());
    char c = 'x';
    ASSERT_EQ(::write(w, &c, 1), 1);

    ASSERT_TRUE(this->mux->Poll(500, out).has_value());
    ASSERT_GE(out.size(), 1U);
    // Drain the byte so nothing is readable on second Poll.
    char buf = 0;
    (void)::recv(r, &buf, 1, MSG_DONTWAIT);

    out.push_back(ReadyEvent{-1, 0xFF});  // sentinel; must be cleared
    ASSERT_TRUE(this->mux->Poll(0, out).has_value());
    for (const auto& ev : out) {
      EXPECT_NE(ev.fd, -1) << "Poll did not clear the out vector";
    }
  }
}

// ---------------------------------------------------------------------------
// 13. DestructorClosesPollerFd (real backends only)
// ---------------------------------------------------------------------------
TYPED_TEST(EventMultiplexerTest, DestructorClosesPollerFd) {
  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    GTEST_SKIP() << "Destructor fd check not applicable to MockEventMultiplexer";
  } else {
    // Destroy the mux; this must not crash or abort.
    this->mux.reset();
    // Recreate and open a fresh one to confirm no fd-space corruption.
    this->mux = std::make_unique<TypeParam>();
    EXPECT_TRUE(this->mux->Open().has_value());
  }
}

// ===========================================================================
// Mock-only non-typed tests
// ===========================================================================

TEST(MockEventMultiplexerTest, WaitForPollCalled) {
  MockEventMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  std::vector<ReadyEvent> out;
  std::atomic<bool> thread_started{false};

  // Background thread blocks on Poll(-1, …).
  std::thread poller([&]() {
    thread_started.store(true);
    (void)mux.Poll(-1, out);
  });

  // Ensure the thread has at least started before we wait.
  while (!thread_started.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  // Inject an event to unblock Poll.
  mux.InjectReadable(1);

  EXPECT_TRUE(mux.WaitForPollCalled(1, std::chrono::milliseconds(1000)));

  mux.Shutdown();
  poller.join();
}

TEST(MockEventMultiplexerTest, RegisteredFdsReturnsExactSet) {
  MockEventMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  ASSERT_TRUE(mux.Add(10, event::kReadable).has_value());
  ASSERT_TRUE(mux.Add(20, event::kWritable).has_value());
  ASSERT_TRUE(mux.Add(30, event::kReadable | event::kWritable).has_value());

  auto fds = mux.RegisteredFds();
  ASSERT_EQ(fds.size(), 3U);
  std::sort(fds.begin(), fds.end());
  EXPECT_EQ(fds[0], 10);
  EXPECT_EQ(fds[1], 20);
  EXPECT_EQ(fds[2], 30);

  EXPECT_EQ(mux.InterestFor(10), event::kReadable);
  EXPECT_EQ(mux.InterestFor(20), event::kWritable);
  EXPECT_EQ(mux.InterestFor(30), event::kReadable | event::kWritable);
  EXPECT_EQ(mux.InterestFor(99), 0);

  ASSERT_TRUE(mux.Remove(20).has_value());
  auto fds2 = mux.RegisteredFds();
  EXPECT_EQ(fds2.size(), 2U);
}

TEST(MockEventMultiplexerTest, PollCallCountIncrementsEachCall) {
  MockEventMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());
  std::vector<ReadyEvent> out;

  EXPECT_EQ(mux.PollCallCount(), 0);
  (void)mux.Poll(0, out);
  EXPECT_EQ(mux.PollCallCount(), 1);
  (void)mux.Poll(0, out);
  EXPECT_EQ(mux.PollCallCount(), 2);
}

TEST(MockEventMultiplexerTest, InjectErrorDeliversKErrorBit) {
  MockEventMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());
  ASSERT_TRUE(mux.Add(50, event::kReadable).has_value());

  mux.InjectError(50, ECONNRESET);

  std::vector<ReadyEvent> out;
  ASSERT_TRUE(mux.Poll(100, out).has_value());
  ASSERT_EQ(out.size(), 1U);
  EXPECT_NE(out[0].events & event::kError, 0);
}

// ===========================================================================
// Kqueue-specific tests
// ===========================================================================
//
// Concurrent Modify() on the same fd must keep the kernel filter set and
// `interest_` consistent, so Remove() emits the correct EV_DELETE for
// residual filters. The read, the syscall, and the write happen in a single
// critical section; the test races many threads on a single fd (TSan flags
// any data race on `interest_`, and a leaked kqueue filter fails Remove()).

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)

// kevent(2) does not report partial application of a change list, so the
// implementation issues one kevent() syscall per change record and updates the
// `applied_interest` running mask after each successful syscall. This keeps
// `interest_` in step with the kernel filter set, so Remove() emits EV_DELETE
// for every applied filter. The tests below exercise these code paths.

// Verify that toggling both filters via Modify never leaves a stale EVFILT_*
// behind. This is the basic correctness invariant the per-record loop is
// supposed to preserve. Each iteration flips both bits at once, which is
// exactly the multi-record case.
TEST(KqueueMultiplexerTest, ApplyInterestBothFiltersFlipCleanly) {
  KqueueMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  const int r = fds[0];
  const int w = fds[1];

  // Start with both filters armed; this exercises a 2-record Add path.
  ASSERT_TRUE(mux.Add(r, event::kReadable | event::kWritable).has_value());

  // Now flip the entire interest off via Modify(kNone). This is a 2-record
  // Modify path (EV_DELETE on EVFILT_READ + EV_DELETE on EVFILT_WRITE).
  ASSERT_TRUE(mux.Modify(r, event::kNone).has_value());

  // Poll: with no interest armed, the only thing the kernel may still
  // surface is a hangup if the peer closed (it didn't), so out should be
  // empty. If the previous Modify had only succeeded for one filter and the
  // map were out of sync, a stale EVFILT_WRITE would re-fire here.
  std::vector<ReadyEvent> out;
  ASSERT_TRUE(mux.Poll(50, out).has_value());
  EXPECT_TRUE(out.empty()) << "stale filter survived Modify(kNone) — applied_interest tracking broken";

  // And re-arm both: the map must have correctly recorded that no filters
  // are armed, so this should succeed cleanly without "duplicate fd" errors
  // from the kernel.
  ASSERT_TRUE(mux.Modify(r, event::kReadable | event::kWritable).has_value());

  // Final teardown.
  ASSERT_TRUE(mux.Remove(r).has_value());
  ::close(r);
  ::close(w);
}

// White-box test: after Add() on a closed fd fails, Remove() must remain a
// strict no-op. The previous batched implementation could plausibly leave a
// half-applied filter behind on certain kernels (a filter would survive in
// the kqueue even though Add returned an error). With the per-record loop,
// the failure is observed before any second filter is installed, and the
// `applied_interest` running mask captures exactly which filters made it.
TEST(KqueueMultiplexerTest, AddOnClosedFdFailsCleanlyAndRemoveIsNoop) {
  KqueueMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  const int closed_fd = fds[0];
  ::close(fds[1]);
  ::close(closed_fd);

  // Closed fd: every kevent(EV_ADD) call against it returns EBADF. With the
  // per-record loop, the first kevent fails, applied stays 0, and the
  // function returns an error without touching `interest_`.
  auto add = mux.Add(closed_fd, event::kReadable | event::kWritable);
  EXPECT_FALSE(add.has_value());
  if (!add.has_value()) {
    EXPECT_EQ(add.error().code(), mygram::utils::ErrorCode::kNetworkReactorRegisterFailed);
  }

  // Remove() must be a strict no-op: nothing in `interest_`, nothing to
  // clean up. (If a stale interest_
  // entry leak in, Remove would attempt EV_DELETE on a closed fd and either
  // swallow EBADF — fine — or surface a different errno — bad.)
  EXPECT_TRUE(mux.Remove(closed_fd).has_value());
}

// Partial failure of Modify: register a fd successfully with kReadable, then
// close it from underneath the multiplexer. A subsequent Modify that wants
// to ADD kWritable will see EBADF and fail. Modify guarantees that the
// `interest_` map after the failure reflects exactly what's still armed in
// the kernel — which, since the syscall failed, is the original kReadable.
//
// With per-record syscalls we know exactly what got through, so the
// post-failure state is deterministic.
TEST(KqueueMultiplexerTest, ModifyPartialFailurePreservesArmedFilters) {
  KqueueMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  const int r = fds[0];
  const int w = fds[1];

  // Arm kReadable cleanly first. After this call the kqueue contains an
  // EVFILT_READ for `r` and `interest_[r] == kReadable`.
  ASSERT_TRUE(mux.Add(r, event::kReadable).has_value());

  // Close the fd from under the multiplexer. The kernel automatically drops
  // any associated kevent filters when an fd is fully closed (kqueue manual,
  // "Closing of file descriptors"), so EVFILT_READ for `r` is now gone too,
  // but the multiplexer's `interest_` map still says kReadable.
  ::close(r);
  ::close(w);

  // Now ask the multiplexer to add kWritable on top. The diff is "no change
  // for kReadable, EV_ADD EVFILT_WRITE". The single kevent() in the per-
  // record loop targets the closed fd and fails with EBADF.
  auto mod = mux.Modify(r, event::kReadable | event::kWritable);
  EXPECT_FALSE(mod.has_value());
  if (!mod.has_value()) {
    EXPECT_EQ(mod.error().code(), mygram::utils::ErrorCode::kNetworkReactorModifyFailed);
  }

  // Best-observable post-condition: a follow-up Remove() must succeed. The
  // kqueue swallows EBADF on EV_DELETE (idempotent teardown), so a stale
  // list would not blow up either way — but Remove() emits only the
  // EV_DELETE entries that were actually in the kernel right before the
  // close, which is the cleaner contract.
  EXPECT_TRUE(mux.Remove(r).has_value());
}

// Defensive coverage: if Modify partially fails midway through a 2-record
// diff (kReadable→kWritable for example, where we EV_DELETE the read and
// then EV_ADD the write), the map should record the half that succeeded.
// We can observe this only indirectly by following up with Remove() and
// verifying the multiplexer does not return an error pointing at a
// non-existent filter — i.e. it correctly ignores filters that were never
// armed.
TEST(KqueueMultiplexerTest, RemoveAfterPartialModifyTolerated) {
  KqueueMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  const int r = fds[0];
  const int w = fds[1];

  // Add kReadable, then Modify to swap to kWritable. This generates a
  // 2-record diff: EV_DELETE EVFILT_READ + EV_ADD EVFILT_WRITE. Both
  // syscalls succeed in the happy path, but the per-record loop also
  // ensures that if the second one had failed, `interest_` would correctly
  // remember "no filters armed" rather than incorrectly remember "kReadable
  // still armed".
  ASSERT_TRUE(mux.Add(r, event::kReadable).has_value());
  ASSERT_TRUE(mux.Modify(r, event::kWritable).has_value());

  // Remove must emit exactly EV_DELETE EVFILT_WRITE (and nothing for
  // EVFILT_READ, which was already deleted by the Modify). The kernel
  // returns ENOENT if you try to delete a non-existent filter, so a stale
  // EVFILT_READ delete attempt would either be silently swallowed (kqueue
  // auto-suppresses ENOENT in our Remove() implementation) or surface as
  // an error. Either way, this sequence must succeed.
  EXPECT_TRUE(mux.Remove(r).has_value());

  ::close(r);
  ::close(w);
}

TEST(KqueueMultiplexerTest, RemoveFailurePreservesRegistrationForRetry) {
  KqueueMultiplexer mux([](int /*fd*/, int16_t /*filter*/) {
    errno = EIO;
    return -1;
  });
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  ASSERT_TRUE(mux.Add(fds[0], event::kReadable | event::kWritable).has_value());
  ASSERT_EQ(mux.RegistrationCountForTest(), 1U);

  const auto remove = mux.Remove(fds[0]);
  ASSERT_FALSE(remove.has_value());
  EXPECT_EQ(remove.error().code(), mygram::utils::ErrorCode::kNetworkReactorRemoveFailed);
  EXPECT_EQ(mux.RegistrationCountForTest(), 1U)
      << "failed EV_DELETE must retain bookkeeping for the filters that may still be armed";

  ::close(fds[0]);
  ::close(fds[1]);
}

TEST(KqueueMultiplexerTest, ConcurrentModifyDoesNotRace) {
  KqueueMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  const int r = fds[0];
  const int w = fds[1];

  ASSERT_TRUE(mux.Add(r, event::kReadable).has_value());

  // Hammer Modify() from N threads. Each thread alternates between
  // kReadable and kReadable|kWritable so that every iteration emits a real
  // kevent() change record (not the same-interest fast path). With the old
  // unlocked-syscall design, the map and the kernel filter set diverge.
  constexpr int kThreads = 8;
  constexpr int kIterations = 200;
  std::atomic<bool> any_failure{false};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    workers.emplace_back([&mux, &any_failure, r, t]() {
      for (int i = 0; i < kIterations; ++i) {
        const uint8_t mask =
            ((t + i) & 1) != 0 ? static_cast<uint8_t>(event::kReadable | event::kWritable) : event::kReadable;
        auto res = mux.Modify(r, mask);
        if (!res.has_value()) {
          any_failure.store(true, std::memory_order_relaxed);
          return;
        }
      }
    });
  }
  for (auto& th : workers) {
    th.join();
  }
  EXPECT_FALSE(any_failure.load());

  // Quiesce: install a deterministic final interest.
  ASSERT_TRUE(mux.Modify(r, event::kReadable).has_value());

  // Tear down. If the race had left a stale EVFILT_WRITE in the kernel that
  // the map didn't know about, Remove() would emit no EV_DELETE for it and
  // a subsequent Poll() would re-fire the writable event below. Remove() is
  // consistent with the kernel.
  ASSERT_TRUE(mux.Remove(r).has_value());

  // Re-add as write-only on the same fd. The peer end is empty so the
  // socket is immediately writable; if a stale EVFILT_WRITE leaked through
  // a previous Remove(), Poll() may double-deliver, but at minimum the
  // sequence must succeed without errors.
  ASSERT_TRUE(mux.Add(r, event::kWritable).has_value());
  std::vector<ReadyEvent> out;
  ASSERT_TRUE(mux.Poll(100, out).has_value());
  ASSERT_TRUE(mux.Remove(r).has_value());

  ::close(r);
  ::close(w);
}

#endif  // __APPLE__ || BSD family

#if defined(__linux__)

TEST(EpollMultiplexerTest, RemoveFailureClearsUserspaceRegistrationMaps) {
  EpollMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  ASSERT_TRUE(mux.Add(fds[0], event::kReadable).has_value());
  ASSERT_EQ(mux.RegistrationCountForTest(), 1U);

  const int null_fd = ::open("/dev/null", O_RDONLY);
  ASSERT_GE(null_fd, 0);
  ASSERT_EQ(::dup2(null_fd, mux.BackendFdForTest()), mux.BackendFdForTest());
  ::close(null_fd);

  const auto remove = mux.Remove(fds[0]);
  ASSERT_FALSE(remove.has_value());
  EXPECT_EQ(remove.error().code(), mygram::utils::ErrorCode::kNetworkReactorRemoveFailed);
  EXPECT_EQ(mux.RegistrationCountForTest(), 0U)
      << "unexpected epoll_ctl errors must not retain unreachable fd/token mappings";

  ::close(fds[0]);
  ::close(fds[1]);
}

// The self-wake path is specific to this backend: it is an eventfd registered
// on the same epoll instance as the connection fds. Poll() has to drain it and
// drop it, because surfacing it would hand the reactor a ready fd that belongs
// to no connection.
TEST(EpollMultiplexerTest, WakeUnblocksPollWithoutSurfacingTheWakeDescriptor) {
  EpollMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  std::vector<ReadyEvent> out;
  std::atomic<bool> returned{false};
  std::thread waiter([&] {
    // A long timeout: the only thing that should end this wait is the Wake().
    ASSERT_TRUE(mux.Poll(30000, out).has_value());
    returned.store(true, std::memory_order_release);
  });

  // Give the waiter a chance to reach epoll_wait. A Wake() issued before it
  // gets there still works -- eventfd keeps a counter -- so this is only to
  // make the test exercise the blocked case rather than assume it.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ASSERT_TRUE(mux.Wake().has_value());

  waiter.join();
  EXPECT_TRUE(returned.load(std::memory_order_acquire));
  EXPECT_TRUE(out.empty()) << "the self-wake descriptor was reported to the caller as a ready event";
}

// eventfd accumulates a counter, so several Wake() calls collapse into a single
// readable notification. The drain has to clear the whole counter: if it left a
// residue, the next Poll() would return immediately with nothing ready and the
// reactor would spin.
TEST(EpollMultiplexerTest, RepeatedWakesDrainCompletely) {
  EpollMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  for (int i = 0; i < 16; ++i) {
    ASSERT_TRUE(mux.Wake().has_value());
  }

  std::vector<ReadyEvent> out;
  ASSERT_TRUE(mux.Poll(0, out).has_value());
  EXPECT_TRUE(out.empty());

  // Whether the counter was cleared is not visible in `out` -- the wake entry
  // is dropped either way. It is visible in whether the next Poll() waits: a
  // residual count keeps the eventfd readable, so the wait returns at once and
  // the reactor spins through its loop burning a core.
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(mux.Poll(200, out).has_value());
  const auto waited = std::chrono::steady_clock::now() - start;

  EXPECT_TRUE(out.empty());
  EXPECT_GE(std::chrono::duration_cast<std::chrono::milliseconds>(waited).count(), 150)
      << "Poll() returned early, so the wake counter still had a residue to report";
}

// Registrations are addressed by token, not by fd, so that a closed fd whose
// number has been reused cannot be mistaken for the connection that used to
// hold it. Modify must therefore refuse a token that does not match the
// registration currently held for that fd.
TEST(EpollMultiplexerTest, ModifyWithAStaleRegistrationTokenIsRefused) {
  EpollMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

  constexpr RegistrationToken kCurrent = 4242;
  constexpr RegistrationToken kStale = 4241;
  ASSERT_TRUE(mux.Add(fds[0], event::kReadable, kCurrent).has_value());

  const auto stale = mux.Modify(fds[0], event::kReadable | event::kWritable, kStale);
  ASSERT_FALSE(stale.has_value()) << "a modify for a superseded registration was applied";
  EXPECT_EQ(stale.error().code(), mygram::utils::ErrorCode::kNetworkReactorModifyFailed);

  // The matching token still works, so the refusal above is about the token
  // rather than the fd having been dropped.
  EXPECT_TRUE(mux.Modify(fds[0], event::kReadable | event::kWritable, kCurrent).has_value());

  ASSERT_TRUE(mux.Remove(fds[0]).has_value());
  ::close(fds[0]);
  ::close(fds[1]);
}

// The token the caller supplied is what comes back on the ready event. The
// reactor uses it to reject events for a registration it has already torn down,
// so a backend that substituted its own value would defeat that check.
TEST(EpollMultiplexerTest, PollReturnsTheRegistrationTokenTheCallerSupplied) {
  EpollMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

  constexpr RegistrationToken kToken = 987654321;
  ASSERT_TRUE(mux.Add(fds[0], event::kReadable, kToken).has_value());
  ASSERT_EQ(::write(fds[1], "x", 1), 1);

  std::vector<ReadyEvent> out;
  ASSERT_TRUE(mux.Poll(1000, out).has_value());
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0].fd, fds[0]);
  EXPECT_EQ(out[0].registration_token, kToken);
  EXPECT_NE(out[0].events & event::kReadable, 0);

  ASSERT_TRUE(mux.Remove(fds[0]).has_value());
  ::close(fds[0]);
  ::close(fds[1]);
}

// epoll rejects a second EPOLL_CTL_ADD for the same fd with EEXIST. The failure
// must not disturb the registration that is already there, or the fd would be
// left armed in the kernel with no way to address it.
TEST(EpollMultiplexerTest, DuplicateAddFailsAndLeavesTheFirstRegistrationIntact) {
  EpollMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);

  constexpr RegistrationToken kFirst = 111;
  ASSERT_TRUE(mux.Add(fds[0], event::kReadable, kFirst).has_value());
  ASSERT_EQ(mux.RegistrationCountForTest(), 1U);

  const auto duplicate = mux.Add(fds[0], event::kWritable, 222);
  ASSERT_FALSE(duplicate.has_value()) << "the same fd was registered twice";
  EXPECT_EQ(duplicate.error().code(), mygram::utils::ErrorCode::kNetworkReactorRegisterFailed);
  EXPECT_EQ(mux.RegistrationCountForTest(), 1U);

  // The original token is still the one that addresses this fd.
  EXPECT_TRUE(mux.Modify(fds[0], event::kReadable, kFirst).has_value());

  ASSERT_TRUE(mux.Remove(fds[0]).has_value());
  ::close(fds[0]);
  ::close(fds[1]);
}

// Add and Remove run from worker threads while the event loop polls, so the two
// registration maps have to stay in step under concurrency. A divergence shows
// up as a leftover entry once the churn stops.
TEST(EpollMultiplexerTest, ConcurrentRegistrationChurnLeavesNoResidue) {
  EpollMultiplexer mux;
  ASSERT_TRUE(mux.Open().has_value());

  constexpr int kThreads = 8;
  constexpr int kIterations = 100;

  std::vector<std::thread> workers;
  std::atomic<bool> any_failure{false};
  workers.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    workers.emplace_back([&mux, &any_failure, t]() {
      int fds[2] = {-1, -1};
      if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) {
        any_failure.store(true, std::memory_order_relaxed);
        return;
      }
      const auto token = static_cast<RegistrationToken>(t + 1) * 1000;
      for (int i = 0; i < kIterations; ++i) {
        if (!mux.Add(fds[0], event::kReadable, token).has_value() ||
            !mux.Modify(fds[0], event::kReadable | event::kWritable, token).has_value() ||
            !mux.Remove(fds[0]).has_value()) {
          any_failure.store(true, std::memory_order_relaxed);
          break;
        }
      }
      ::close(fds[0]);
      ::close(fds[1]);
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }

  EXPECT_FALSE(any_failure.load()) << "a registration operation failed while others were in flight";
  EXPECT_EQ(mux.RegistrationCountForTest(), 0U) << "registration bookkeeping outlived the descriptors it tracked";
}

#endif

// ===========================================================================
// One contract, checked against every backend this build has
// ===========================================================================
//
// Only one kernel backend compiles on a given platform, so no build can run
// epoll and kqueue against each other; a true cross-implementation comparison
// in one process is impossible. What is possible is to state the contract from
// event_multiplexer.h once and hold whichever backends this build does have to
// it, so that each platform checks its own implementation against the same
// assertions the other must satisfy. Where the assertions below have to branch
// on the backend, they branch on the *stimulus* — how an fd is made ready —
// and not on what is then asserted.
//
// Two places where the backends do not agree are recorded at the end of this
// section rather than asserted as a shared contract.

/// Make @p fd readable in whatever way this backend supports, and return the
/// fd Poll() is expected to report.
template <typename MuxT>
int ArmReadable(MuxT& mux, const std::pair<int, int>& socket_pair, RegistrationToken token) {
  EXPECT_TRUE(mux.Add(socket_pair.first, event::kReadable, token).has_value());
  if constexpr (std::is_same_v<MuxT, MockEventMultiplexer>) {
    mux.InjectReadable(socket_pair.first);
  } else {
    const char byte = 'x';
    EXPECT_EQ(::write(socket_pair.second, &byte, 1), 1);
  }
  return socket_pair.first;
}

// Registration bookkeeping is what Remove() has to clear; a backend that leaks
// an entry keeps an fd addressable after the reactor has torn it down.
TYPED_TEST(EventMultiplexerTest, RegistrationCountTracksAddAndRemove) {
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 0U);

  auto first = this->MakeSocketPair();
  auto second = this->MakeSocketPair();
  ASSERT_TRUE(this->mux->Add(first.first, event::kReadable).has_value());
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 1U);
  ASSERT_TRUE(this->mux->Add(second.first, event::kReadable | event::kWritable).has_value());
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 2U);

  // Modify does not change the registration set.
  ASSERT_TRUE(this->mux->Modify(second.first, event::kReadable).has_value());
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 2U);

  ASSERT_TRUE(this->mux->Remove(first.first).has_value());
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 1U);
  // Removing an fd that is not registered leaves the set alone.
  ASSERT_TRUE(this->mux->Remove(first.first).has_value());
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 1U);
  ASSERT_TRUE(this->mux->Remove(second.first).has_value());
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 0U);
}

// The token the caller supplied is what has to come back on the ready event:
// the reactor uses it to reject events for a registration it already tore down,
// so a backend that substituted its own value would defeat that check.
TYPED_TEST(EventMultiplexerTest, PollReturnsTheRegistrationTokenTheCallerSupplied) {
  constexpr RegistrationToken kToken = 987654321;
  auto pair = this->MakeSocketPair();
  const int expected_fd = ArmReadable(*this->mux, pair, kToken);

  std::vector<ReadyEvent> out;
  ASSERT_TRUE(this->mux->Poll(1000, out).has_value());
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0].fd, expected_fd);
  EXPECT_EQ(out[0].registration_token, kToken);
  EXPECT_NE(out[0].events & event::kReadable, 0);
}

// A registration is addressed by token, not by fd, so that a closed fd whose
// number was reused cannot be mistaken for the connection that used to hold it.
TYPED_TEST(EventMultiplexerTest, ModifyWithAStaleRegistrationTokenIsRefused) {
  constexpr RegistrationToken kCurrent = 4242;
  constexpr RegistrationToken kStale = 4241;
  auto pair = this->MakeSocketPair();
  ASSERT_TRUE(this->mux->Add(pair.first, event::kReadable, kCurrent).has_value());

  const auto stale = this->mux->Modify(pair.first, event::kReadable | event::kWritable, kStale);
  ASSERT_FALSE(stale.has_value()) << "a modify for a superseded registration was applied";
  EXPECT_EQ(stale.error().code(), mygram::utils::ErrorCode::kNetworkReactorModifyFailed);

  // The matching token still works, so the refusal is about the token and not
  // about the fd having been dropped.
  EXPECT_TRUE(this->mux->Modify(pair.first, event::kReadable | event::kWritable, kCurrent).has_value());

  // The default sentinel means "do not check", which is what every caller that
  // does not track tokens relies on.
  EXPECT_TRUE(this->mux->Modify(pair.first, event::kReadable, kInvalidRegistrationToken).has_value());
}

// Remove() unregisters; a later Modify has nothing left to address.
TYPED_TEST(EventMultiplexerTest, ModifyAfterRemoveIsRefused) {
  auto pair = this->MakeSocketPair();
  ASSERT_TRUE(this->mux->Add(pair.first, event::kReadable).has_value());
  ASSERT_TRUE(this->mux->Remove(pair.first).has_value());

  const auto after_remove = this->mux->Modify(pair.first, event::kReadable);
  ASSERT_FALSE(after_remove.has_value());
  EXPECT_EQ(after_remove.error().code(), mygram::utils::ErrorCode::kNetworkReactorModifyFailed);
}

// Stop() publishes running_=false and calls Wake() to break a blocked Poll()
// immediately instead of waiting out poll_timeout_ms. The wake mechanism is
// backend specific but the observable behaviour is not: the blocked Poll comes
// back, and it comes back with nothing, because the wake-up bookkeeping event
// belongs to no connection.
TYPED_TEST(EventMultiplexerTest, WakeUnblocksPollWithoutSurfacingAWakeEvent) {
  std::vector<ReadyEvent> out;
  std::atomic<bool> returned{false};
  std::thread waiter([&] {
    // A long timeout: only the Wake() should end this wait.
    EXPECT_TRUE(this->mux->Poll(30000, out).has_value());
    returned.store(true, std::memory_order_release);
  });

  // Give the waiter a chance to reach the blocking call. A Wake() issued before
  // it gets there still works, so this only makes the test exercise the blocked
  // case rather than assume it.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ASSERT_TRUE(this->mux->Wake().has_value());

  waiter.join();
  EXPECT_TRUE(returned.load(std::memory_order_acquire));
  EXPECT_TRUE(out.empty()) << "the wake-up bookkeeping event was reported to the caller";
}

// A Wake() with nobody inside Poll() is latched, not lost: the next Poll()
// observes it and returns at once. It must also be consumed by that Poll, or
// the reactor would spin through its loop returning nothing on every pass.
TYPED_TEST(EventMultiplexerTest, WakeBeforePollIsLatchedAndConsumedByOnePoll) {
  for (int i = 0; i < 4; ++i) {
    ASSERT_TRUE(this->mux->Wake().has_value());
  }

  std::vector<ReadyEvent> out;
  const auto first_start = std::chrono::steady_clock::now();
  ASSERT_TRUE(this->mux->Poll(5000, out).has_value());
  const auto first_waited = std::chrono::steady_clock::now() - first_start;
  EXPECT_TRUE(out.empty());
  EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(first_waited).count(), 1000)
      << "a latched wake did not release the next Poll()";

  // Repeated wakes collapse into one notification, and the whole of it is
  // consumed: this Poll has to wait out its timeout.
  const auto second_start = std::chrono::steady_clock::now();
  ASSERT_TRUE(this->mux->Poll(200, out).has_value());
  const auto second_waited = std::chrono::steady_clock::now() - second_start;
  EXPECT_TRUE(out.empty());
  EXPECT_GE(std::chrono::duration_cast<std::chrono::milliseconds>(second_waited).count(), 150)
      << "Poll() returned early, so the wake signal still had a residue to report";
}

// ---------------------------------------------------------------------------
// Where the backends do not agree
// ---------------------------------------------------------------------------
//
// The two assertions below are recorded as observed. Neither behaviour is
// stated by the EventMultiplexer contract, and the backends answer differently,
// so a caller that relies on either is relying on the platform it happens to
// run on.

// Registering the same fd twice: epoll's EPOLL_CTL_ADD returns EEXIST and the
// first registration survives, and the mock refuses for the same reason. kqueue
// has no such kernel check — EV_ADD on an already-armed filter is an update —
// so the second call succeeds and replaces the recorded token.
TYPED_TEST(EventMultiplexerTest, DuplicateAddIsAnsweredDifferentlyPerBackend) {
  constexpr RegistrationToken kFirst = 111;
  constexpr RegistrationToken kSecond = 222;
  auto pair = this->MakeSocketPair();
  ASSERT_TRUE(this->mux->Add(pair.first, event::kReadable, kFirst).has_value());

  const auto duplicate = this->mux->Add(pair.first, event::kWritable, kSecond);

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
  if constexpr (std::is_same_v<TypeParam, KqueueMultiplexer>) {
    EXPECT_TRUE(duplicate.has_value()) << "kqueue is expected to accept the second Add as an update";
    // The registration was replaced, so the first token no longer addresses it.
    EXPECT_FALSE(this->mux->Modify(pair.first, event::kReadable, kFirst).has_value());
    EXPECT_TRUE(this->mux->Modify(pair.first, event::kReadable, kSecond).has_value());
  } else
#endif
  {
    ASSERT_FALSE(duplicate.has_value()) << "the same fd was registered twice";
    EXPECT_EQ(duplicate.error().code(), mygram::utils::ErrorCode::kNetworkReactorRegisterFailed);
    // The original registration is intact, so the first token still addresses it.
    EXPECT_TRUE(this->mux->Modify(pair.first, event::kReadable, kFirst).has_value());
  }
  EXPECT_EQ(this->mux->RegistrationCountForTest(), 1U);
}

// Add() before Open(): both kernel backends refuse, because there is no poller
// fd to register against. The mock keeps its registration map independently of
// opened_, so it accepts.
TYPED_TEST(EventMultiplexerTest, AddBeforeOpenIsAnsweredDifferentlyPerBackend) {
  TypeParam fresh;
  auto pair = this->MakeSocketPair();

  const auto before_open = fresh.Add(pair.first, event::kReadable);
  if constexpr (std::is_same_v<TypeParam, MockEventMultiplexer>) {
    EXPECT_TRUE(before_open.has_value()) << "the mock does not gate registration on Open()";
    fresh.Shutdown();
  } else {
    ASSERT_FALSE(before_open.has_value()) << "a registration was accepted with no poller fd";
    EXPECT_EQ(before_open.error().code(), mygram::utils::ErrorCode::kNetworkReactorRegisterFailed);
  }
}

}  // namespace mygramdb::server::reactor
