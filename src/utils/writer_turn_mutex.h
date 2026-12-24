/**
 * @file writer_turn_mutex.h
 * @brief Shared mutex under which a stream of readers cannot hold a writer off
 */

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <shared_mutex>

#include "utils/namespace_compat.h"

namespace mygramdb::utils {

/**
 * @brief Shared mutex that gives a writer kept waiting a turn of its own
 *
 * A writer first competes with the readers for Limits::grace. After that no new
 * reader is let in; once the readers inside have left, the writer owns a turn in
 * which it can lock again and again. The turn lasts a share of the time waited,
 * at most Limits::longest_turn, and ends early when the writer stays away for
 * Limits::idle_gap. Readers held off sleep, and each waits for one turn at most.
 *
 * With one writer, a lock() waits at most the grace plus the longest reader, and
 * a lock_shared() at most the longest reader, one turn and one exclusive hold.
 * Every further writer adds its own holds. The time a woken thread waits for a
 * core comes on top.
 *
 * Usable with std::unique_lock and std::shared_lock. A thread must not lock it
 * again, shared or not, while it holds it: the second lock would wait for a
 * writer that waits for the first. Debug builds assert this.
 */
class WriterTurnMutex {
 public:
  using Duration = std::chrono::steady_clock::duration;

  struct Limits {
    Duration grace;         ///< How long a writer competes before readers are held off
    double turn_share;      ///< Length of a turn as a share of the time its writer waited
    Duration longest_turn;  ///< Upper limit of a turn
    Duration idle_gap;      ///< Time without the writer after which a turn ends early
  };

  explicit WriterTurnMutex(const Limits& limits) : limits_(limits) {}
  WriterTurnMutex(const WriterTurnMutex&) = delete;
  WriterTurnMutex& operator=(const WriterTurnMutex&) = delete;

  void lock();
  [[nodiscard]] bool try_lock();
  void unlock();

  void lock_shared();
  [[nodiscard]] bool try_lock_shared();
  void unlock_shared();

  /// Debug builds assert that this thread holds no WriterTurnMutex; for calls that wait for a thread that locks one.
  static void AssertNoneHeldByThisThread();

 private:
  friend struct WriterTurnMutexTestAccess;
  using Clock = std::chrono::steady_clock;

  /// Compete with the readers for the grace.
  bool TryLockWithinGrace();
  /// Record that the writer is inside, if this happens within a turn.
  void EnterTurn();
  /// End the turn and let the readers in; the caller holds state_mutex_.
  void EndTurnLocked();
  /// Wait until the turn that is on, or about to start, is over.
  void WaitForTurnEnd();

  const Limits limits_;
  std::shared_timed_mutex mutex_;

  std::atomic<bool> readers_held_off_{false};
  std::mutex state_mutex_;  ///< Guards everything below
  std::condition_variable turn_ended_;
  uint64_t turns_ended_ = 0;
  int writers_waiting_ = 0;         ///< Writers past their grace
  bool writer_inside_ = false;      ///< The exclusive lock is held within the turn
  bool reader_keeps_time_ = false;  ///< One waiting reader watches for the end of the turn
  Clock::time_point turn_deadline_{};
  Clock::time_point writer_left_at_{};
  std::function<void()> reader_held_off_hook_for_test_;  ///< Runs under state_mutex_ before a reader waits
};

}  // namespace mygramdb::utils
