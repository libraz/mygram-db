/**
 * @file writer_turn_mutex_test.cpp
 * @brief Tests of the shared mutex that gives a waiting writer a turn
 */

#include "utils/writer_turn_mutex.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <utility>
#include <vector>

namespace mygramdb::utils {

struct WriterTurnMutexTestAccess {
  static void OnReaderHeldOff(WriterTurnMutex& mutex, std::function<void()> hook) {
    std::lock_guard<std::mutex> state(mutex.state_mutex_);
    mutex.reader_held_off_hook_for_test_ = std::move(hook);
  }
  static void HoldReadersOff(WriterTurnMutex& mutex) {
    std::lock_guard<std::mutex> state(mutex.state_mutex_);
    ++mutex.writers_waiting_;
    mutex.readers_held_off_ = true;
  }
  // No waiting reader can run between the two: both happen under one hold of the state.
  static void EndTurnAndHoldReadersOffAgain(WriterTurnMutex& mutex) {
    std::lock_guard<std::mutex> state(mutex.state_mutex_);
    mutex.EndTurnLocked();
    mutex.readers_held_off_ = true;
  }
  static void LetReadersIn(WriterTurnMutex& mutex) {
    std::lock_guard<std::mutex> state(mutex.state_mutex_);
    --mutex.writers_waiting_;
    mutex.EndTurnLocked();
  }
  static void EndTurn(WriterTurnMutex& mutex) {
    std::lock_guard<std::mutex> state(mutex.state_mutex_);
    mutex.EndTurnLocked();
  }
  static bool ReadersHeldOff(const WriterTurnMutex& mutex) { return mutex.readers_held_off_; }
};

namespace {

using std::chrono::microseconds;
using std::chrono::milliseconds;
using std::chrono::seconds;
using Access = WriterTurnMutexTestAccess;

// Far beyond any bound under test; reached only when a thread is stuck.
constexpr seconds kStuck{20};

WriterTurnMutex::Limits ShortLimits() {
  return {milliseconds(1), 0.5, milliseconds(5), microseconds(200)};
}

bool ReadersGetHeldOff(const WriterTurnMutex& mutex) {
  const auto give_up = std::chrono::steady_clock::now() + kStuck;
  while (!Access::ReadersHeldOff(mutex) && std::chrono::steady_clock::now() < give_up) {
    std::this_thread::yield();
  }
  return Access::ReadersHeldOff(mutex);
}

TEST(WriterTurnMutexTest, AReaderReleasedByATurnIsNotHeldOffByTheNext) {
  WriterTurnMutex mutex(ShortLimits());
  std::promise<void> held_off;
  Access::OnReaderHeldOff(mutex, [&] { held_off.set_value(); });
  Access::HoldReadersOff(mutex);

  auto reader = std::async(std::launch::async, [&] { std::shared_lock<WriterTurnMutex> lock(mutex); });
  EXPECT_EQ(held_off.get_future().wait_for(kStuck), std::future_status::ready);
  Access::EndTurnAndHoldReadersOffAgain(mutex);

  EXPECT_EQ(reader.wait_for(kStuck), std::future_status::ready);
  EXPECT_TRUE(Access::ReadersHeldOff(mutex));
  Access::LetReadersIn(mutex);
}

/// Limits under which only the test ends a turn.
WriterTurnMutex::Limits EndlessTurn() {
  return {milliseconds(1), 1e6, std::chrono::minutes(10), std::chrono::minutes(10)};
}

TEST(WriterTurnMutexTest, AWaitingWriterGoesBeforeReadersThatArriveLater) {
  WriterTurnMutex mutex(EndlessTurn());
  std::promise<void> held_off;
  Access::OnReaderHeldOff(mutex, [&] { held_off.set_value(); });
  std::shared_lock<WriterTurnMutex> first_reader(mutex);
  std::atomic<bool> reader_inside{false};

  auto writer = std::async(std::launch::async, [&] {
    // Several locks in a row belong to the same turn.
    for (int i = 0; i < 100; ++i) {
      std::unique_lock<WriterTurnMutex> lock(mutex);
      EXPECT_FALSE(reader_inside);
    }
  });
  EXPECT_TRUE(ReadersGetHeldOff(mutex));
  auto reader = std::async(std::launch::async, [&] {
    std::shared_lock<WriterTurnMutex> lock(mutex);
    reader_inside = true;
  });
  EXPECT_EQ(held_off.get_future().wait_for(kStuck), std::future_status::ready);
  first_reader.unlock();

  ASSERT_EQ(writer.wait_for(kStuck), std::future_status::ready);
  EXPECT_TRUE(Access::ReadersHeldOff(mutex));
  EXPECT_FALSE(reader_inside);
  Access::EndTurn(mutex);
  EXPECT_EQ(reader.wait_for(kStuck), std::future_status::ready);
}

TEST(WriterTurnMutexTest, ATurnEndsAtItsLimitWhileTheWriterKeepsLocking) {
  auto limits = EndlessTurn();
  limits.longest_turn = milliseconds(5);
  WriterTurnMutex mutex(limits);
  std::shared_lock<WriterTurnMutex> reader(mutex);
  auto writer = std::async(std::launch::async, [&] {
    const auto give_up = std::chrono::steady_clock::now() + kStuck;
    do {
      std::unique_lock<WriterTurnMutex> lock(mutex);
    } while (Access::ReadersHeldOff(mutex) && std::chrono::steady_clock::now() < give_up);
    return !Access::ReadersHeldOff(mutex);
  });
  EXPECT_TRUE(ReadersGetHeldOff(mutex));
  reader.unlock();
  EXPECT_TRUE(writer.get());
}

TEST(WriterTurnMutexTest, AWriterGetsInWhileReadersNeverStop) {
  WriterTurnMutex mutex(ShortLimits());
  std::atomic<bool> stop{false};
  std::atomic<int> inside{0};
  std::vector<std::thread> readers;
  // Each reader leaves only when another one is inside, so the mutex is never free of readers by itself.
  for (int i = 0; i < 4; ++i) {
    readers.emplace_back([&] {
      while (!stop) {
        std::shared_lock<WriterTurnMutex> lock(mutex);
        ++inside;
        const auto give_up = std::chrono::steady_clock::now() + milliseconds(20);
        while (inside < 2 && !stop && std::chrono::steady_clock::now() < give_up) {
          std::this_thread::yield();
        }
        --inside;
      }
    });
  }
  auto writer = std::async(std::launch::async, [&] {
    for (int i = 0; i < 20; ++i) {
      std::unique_lock<WriterTurnMutex> lock(mutex);
      EXPECT_EQ(inside, 0);
    }
  });
  EXPECT_EQ(writer.wait_for(kStuck), std::future_status::ready);
  stop = true;
  for (auto& reader : readers) {
    reader.join();
  }
}

// Guards against a hang only; the limits of a turn have their own tests.
TEST(WriterTurnMutexTest, ReadersGetInWhileAWriterNeverStops) {
  WriterTurnMutex mutex(ShortLimits());
  std::atomic<bool> stop{false};
  std::thread writer([&] {
    while (!stop) {
      std::unique_lock<WriterTurnMutex> lock(mutex);
    }
  });
  std::vector<std::future<void>> readers;
  for (int i = 0; i < 4; ++i) {
    readers.push_back(std::async(std::launch::async, [&] {
      for (int k = 0; k < 50; ++k) {
        std::shared_lock<WriterTurnMutex> lock(mutex);
      }
    }));
  }
  for (auto& reader : readers) {
    EXPECT_EQ(reader.wait_for(kStuck), std::future_status::ready);
  }
  stop = true;
  writer.join();
}

TEST(WriterTurnMutexTest, AWriterKeepsReadersOutForItsTurnOnly) {
  // The turn could last a minute; it ends because the writer stays away.
  WriterTurnMutex mutex({milliseconds(1), 1e6, std::chrono::minutes(1), milliseconds(1)});
  std::shared_lock<WriterTurnMutex> first_reader(mutex);
  std::promise<void> entered;
  std::promise<void> leave;
  std::thread writer([&] {
    std::unique_lock<WriterTurnMutex> lock(mutex);
    entered.set_value();
    leave.get_future().wait();
  });
  EXPECT_TRUE(ReadersGetHeldOff(mutex));
  EXPECT_FALSE(std::async(std::launch::async, [&] {
                 return std::shared_lock<WriterTurnMutex>(mutex, std::try_to_lock).owns_lock();
               }).get());
  first_reader.unlock();
  entered.get_future().wait();
  leave.set_value();
  writer.join();
  EXPECT_TRUE(Access::ReadersHeldOff(mutex));

  auto reader = std::async(std::launch::async, [&] { std::shared_lock<WriterTurnMutex> lock(mutex); });
  EXPECT_EQ(reader.wait_for(kStuck), std::future_status::ready);
  EXPECT_FALSE(Access::ReadersHeldOff(mutex));
}

TEST(WriterTurnMutexTest, TryLockNeverWaits) {
  WriterTurnMutex mutex(ShortLimits());
  {
    std::shared_lock<WriterTurnMutex> reader(mutex);
    std::async(std::launch::async, [&] {
      EXPECT_FALSE(mutex.try_lock());
      ASSERT_TRUE(mutex.try_lock_shared());
      mutex.unlock_shared();
    }).get();
  }
  std::unique_lock<WriterTurnMutex> writer(mutex, std::try_to_lock);
  ASSERT_TRUE(writer.owns_lock());
  std::async(std::launch::async, [&] {
    EXPECT_FALSE(mutex.try_lock());
    EXPECT_FALSE(mutex.try_lock_shared());
  }).get();
}

TEST(WriterTurnMutexTest, WritersExcludeEveryoneElse) {
  WriterTurnMutex mutex(ShortLimits());
  // Not atomic on purpose: only the mutex keeps the threads apart.
  int64_t value = 0;
  constexpr int kWrites = 2000;
  std::vector<std::thread> threads;
  for (int i = 0; i < 3; ++i) {
    threads.emplace_back([&] {
      for (int k = 0; k < kWrites; ++k) {
        std::unique_lock<WriterTurnMutex> lock(mutex);
        ++value;
      }
    });
    threads.emplace_back([&] {
      for (int k = 0; k < kWrites; ++k) {
        std::shared_lock<WriterTurnMutex> lock(mutex);
        const int64_t seen = value;
        std::this_thread::yield();
        EXPECT_EQ(value, seen);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(value, 3 * kWrites);
}

#ifndef NDEBUG
TEST(WriterTurnMutexDeathTest, ASecondLockByTheSameThreadIsCaught) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_DEATH(
      {
        WriterTurnMutex mutex(ShortLimits());
        std::shared_lock<WriterTurnMutex> first(mutex);
        std::shared_lock<WriterTurnMutex> second(mutex);
      },
      "held_by_thread");
}

TEST(WriterTurnMutexDeathTest, ALockReleasedOnAnotherThreadIsCaught) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_DEATH(
      {
        WriterTurnMutex mutex(ShortLimits());
        std::shared_lock<WriterTurnMutex> lock(mutex);
        std::thread([moved = std::move(lock)]() mutable { moved.unlock(); }).join();
      },
      "held_by_thread");
}

TEST(WriterTurnMutexDeathTest, HoldingAnyIsCaught) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  WriterTurnMutex::AssertNoneHeldByThisThread();
  EXPECT_DEATH(
      {
        WriterTurnMutex mutex(ShortLimits());
        std::shared_lock<WriterTurnMutex> lock(mutex);
        WriterTurnMutex::AssertNoneHeldByThisThread();
      },
      "held_by_thread");
}
#endif

}  // namespace
}  // namespace mygramdb::utils
