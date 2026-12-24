/**
 * @file writer_turn_mutex.cpp
 * @brief Shared mutex under which a stream of readers cannot hold a writer off
 */

#include "utils/writer_turn_mutex.h"

#include <algorithm>
#include <cassert>
#include <vector>

// ThreadSanitizer does not follow the steady-clock timed lock of libstdc++ and would report races
// between correctly locked threads. A clock step can change the length of a grace in such a build.
#if defined(__SANITIZE_THREAD__)
#define MYGRAMDB_TSAN_VISIBLE_TIMED_LOCK 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define MYGRAMDB_TSAN_VISIBLE_TIMED_LOCK 1
#endif
#endif

namespace mygramdb::utils {

namespace {

#ifndef NDEBUG
// The mutexes this thread holds, to catch a second lock of the same one.
thread_local std::vector<const WriterTurnMutex*> held_by_thread;

void NoteLocking(const WriterTurnMutex* mutex) {
  assert(std::find(held_by_thread.begin(), held_by_thread.end(), mutex) == held_by_thread.end());
}
void NoteLocked(const WriterTurnMutex* mutex) {
  held_by_thread.push_back(mutex);
}
void NoteUnlocked(const WriterTurnMutex* mutex) {
  const auto held = std::find(held_by_thread.begin(), held_by_thread.end(), mutex);
  assert(held != held_by_thread.end());
  held_by_thread.erase(held);
}
#else
void NoteLocking(const WriterTurnMutex* /*mutex*/) {}
void NoteLocked(const WriterTurnMutex* /*mutex*/) {}
void NoteUnlocked(const WriterTurnMutex* /*mutex*/) {}
#endif

}  // namespace

void WriterTurnMutex::lock() {
  NoteLocking(this);
  // The clock is read only by a writer that has to wait.
  if (!mutex_.try_lock()) {
    const auto asked_at = Clock::now();
    if (!TryLockWithinGrace()) {
      {
        std::lock_guard<std::mutex> state(state_mutex_);
        ++writers_waiting_;
        readers_held_off_.store(true, std::memory_order_seq_cst);
      }
      mutex_.lock();
      const auto entered_at = Clock::now();
      const auto share = std::chrono::duration_cast<Duration>((entered_at - asked_at) * limits_.turn_share);
      std::lock_guard<std::mutex> state(state_mutex_);
      --writers_waiting_;
      writer_inside_ = true;
      turn_deadline_ = entered_at + std::min(limits_.longest_turn, share);
      NoteLocked(this);
      return;
    }
  }
  EnterTurn();
  NoteLocked(this);
}

bool WriterTurnMutex::try_lock() {
  NoteLocking(this);
  if (!mutex_.try_lock()) {
    return false;
  }
  EnterTurn();
  NoteLocked(this);
  return true;
}

void WriterTurnMutex::unlock() {
  if (readers_held_off_.load(std::memory_order_seq_cst)) {
    const auto now = Clock::now();
    std::lock_guard<std::mutex> state(state_mutex_);
    writer_inside_ = false;
    writer_left_at_ = now;
    if (writers_waiting_ == 0) {
      if (now >= turn_deadline_) {
        EndTurnLocked();
      } else if (!reader_keeps_time_) {
        turn_ended_.notify_one();
      }
    }
  }
  NoteUnlocked(this);
  mutex_.unlock();
}

void WriterTurnMutex::lock_shared() {
  NoteLocking(this);
  if (readers_held_off_.load(std::memory_order_seq_cst)) {
    WaitForTurnEnd();
  }
  mutex_.lock_shared();
  NoteLocked(this);
}

bool WriterTurnMutex::try_lock_shared() {
  NoteLocking(this);
  if (readers_held_off_.load(std::memory_order_seq_cst) || !mutex_.try_lock_shared()) {
    return false;
  }
  NoteLocked(this);
  return true;
}

void WriterTurnMutex::unlock_shared() {
  NoteUnlocked(this);
  mutex_.unlock_shared();
}

void WriterTurnMutex::AssertNoneHeldByThisThread() {
#ifndef NDEBUG
  assert(held_by_thread.empty());
#endif
}

bool WriterTurnMutex::TryLockWithinGrace() {
#ifdef MYGRAMDB_TSAN_VISIBLE_TIMED_LOCK
  return mutex_.try_lock_until(std::chrono::system_clock::now() + limits_.grace);
#else
  return mutex_.try_lock_for(limits_.grace);
#endif
}

void WriterTurnMutex::EnterTurn() {
  if (readers_held_off_.load(std::memory_order_seq_cst)) {
    std::lock_guard<std::mutex> state(state_mutex_);
    writer_inside_ = readers_held_off_.load(std::memory_order_relaxed);
  }
}

void WriterTurnMutex::EndTurnLocked() {
  ++turns_ended_;
  readers_held_off_.store(false, std::memory_order_seq_cst);
  turn_ended_.notify_all();
}

void WriterTurnMutex::WaitForTurnEnd() {
  std::unique_lock<std::mutex> state(state_mutex_);
  const uint64_t turn = turns_ended_;
  if (reader_held_off_hook_for_test_) {
    reader_held_off_hook_for_test_();
  }
  // A new turn may start before this thread runs again; it does not hold this reader off a second time.
  while (readers_held_off_.load(std::memory_order_relaxed) && turns_ended_ == turn) {
    if (writer_inside_ || writers_waiting_ != 0 || reader_keeps_time_) {
      turn_ended_.wait(state);
      continue;
    }
    const auto ends_at = std::min(turn_deadline_, writer_left_at_ + limits_.idle_gap);
    if (Clock::now() >= ends_at) {
      EndTurnLocked();
      break;
    }
    reader_keeps_time_ = true;
    turn_ended_.wait_until(state, ends_at);
    reader_keeps_time_ = false;
  }
}

}  // namespace mygramdb::utils
