/**
 * @file reactor_connection.cpp
 * @brief Per-connection framing, drain task and non-blocking write queue.
 */

#include "server/reactor_connection.h"

#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

#include <array>
#include <cassert>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <deque>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>

#include "server/io_reactor.h"
#include "server/request_dispatcher.h"
#include "server/response_formatter.h"
#include "server/server_stats.h"
#include "server/thread_pool.h"
#include "utils/fd_guard.h"
#include "utils/log_or_drop.h"
#include "utils/network_utils.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::server {

namespace {
constexpr size_t kRecvChunkBytes = 4096;
constexpr const char kFrameDelimiter[] = "\r\n";
constexpr size_t kFrameDelimiterLen = 2;
constexpr const char kResponseTerminator[] = "\r\n";
constexpr size_t kResponseTerminatorLen = 2;

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

/// Whether @p frame is a primary-key lookup, whose run time is too short to matter to a reply waiting for it.
bool IsPointLookup(std::string_view frame) {
  constexpr std::string_view kGetPrefix = "GET ";
  return mygram::utils::EqualsAsciiCaseInsensitive(frame.substr(0, kGetPrefix.size()), kGetPrefix);
}

/// One send from the front of @p queue, of which @p front_offset bytes have left already. Not empty.
ssize_t SendFromQueue(int fd, std::deque<std::string>& queue, size_t front_offset) {
  const std::string& front = queue.front();
  if (queue.size() == 1) {  // The usual case, and cheaper than a gathered send.
    return ::send(fd, front.data() + front_offset, front.size() - front_offset, kSendFlags);
  }
  std::array<iovec, ReactorConnection::kMaxHeldReplies> chunks;
  size_t chunk_count = 0;
  size_t skip = front_offset;
  for (auto entry = queue.begin(); entry != queue.end() && chunk_count < chunks.size(); ++entry) {
    chunks[chunk_count++] = {entry->data() + skip, entry->size() - skip};
    skip = 0;
  }
  msghdr message{};
  message.msg_iov = chunks.data();
  message.msg_iovlen = static_cast<decltype(message.msg_iovlen)>(chunk_count);
  return ::sendmsg(fd, &message, kSendFlags);
}

/// Log an exception that ended a drain task. Out of memory is a likely cause, so the line may be lost.
void LogDrainException(const char* event, int fd, const char* what) {
  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog log;
    log.Event(event).Field("fd", static_cast<int64_t>(fd));
    if (what != nullptr) {
      log.Field("error", what);
    }
    log.Error();
  });
}

void BestEffortSendError(int fd, std::string_view message, mygram::utils::ErrorCode code) {
  std::string response = ResponseFormatter::FormatError(message, code);
  response.append(kResponseTerminator, kResponseTerminatorLen);

  size_t sent = 0;
  while (sent < response.size()) {
    ssize_t n = ::send(fd, response.data() + sent, response.size() - sent, kSendFlags);
    if (n > 0) {
      sent += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    break;
  }
}
}  // namespace

std::shared_ptr<ReactorConnection> ReactorConnection::Create(int fd, IoReactor* reactor, RequestDispatcher* dispatcher,
                                                             ThreadPool* thread_pool, ServerStats* stats,
                                                             size_t max_write_queue_bytes,
                                                             std::shared_ptr<ReactorMemoryBudget> memory_budget,
                                                             size_t max_pending_frames,
                                                             size_t max_pending_frame_bytes) {
  if (memory_budget == nullptr && reactor != nullptr) {
    memory_budget = reactor->MemoryBudget();
  }
  return std::make_shared<ReactorConnection>(fd, reactor, dispatcher, thread_pool, stats, max_write_queue_bytes,
                                             std::move(memory_budget), max_pending_frames, max_pending_frame_bytes);
}

ReactorConnection::ReactorConnection(int fd, IoReactor* reactor, RequestDispatcher* dispatcher, ThreadPool* thread_pool,
                                     ServerStats* stats, size_t max_write_queue_bytes,
                                     std::shared_ptr<ReactorMemoryBudget> memory_budget, size_t max_pending_frames,
                                     size_t max_pending_frame_bytes)
    : fd_(fd),
      max_write_queue_bytes_(max_write_queue_bytes),
      max_pending_frames_(std::max<size_t>(max_pending_frames, 1)),
      max_pending_frame_bytes_(std::max<size_t>(max_pending_frame_bytes, 1)),
      pending_frames_high_watermark_(std::max<size_t>(max_pending_frames_ * 3 / 4, 1)),
      pending_frames_low_watermark_(max_pending_frames_ / 2),
      pending_frame_bytes_high_watermark_(std::max<size_t>(max_pending_frame_bytes_ * 3 / 4, 1)),
      pending_frame_bytes_low_watermark_(max_pending_frame_bytes_ / 2),
      memory_budget_(std::move(memory_budget)),
      reactor_(reactor),
      dispatcher_(dispatcher),
      thread_pool_(thread_pool),
      stats_(stats) {
  const auto now = std::chrono::steady_clock::now();
  created_at_.store(now, std::memory_order_relaxed);
  last_active_.store(now, std::memory_order_relaxed);
  conn_ctx_.client_fd = fd_;
  // Use the stable "unknown" key when peer lookup fails. Leaving this empty
  // would make RequestDispatcher skip rate limiting entirely (fail-open).
  conn_ctx_.client_ip = mygram::utils::GetPeerIP(fd_);
}

ReactorConnection::~ReactorConnection() {
  if (memory_budget_ != nullptr) {
    // No lock: the last reference is gone, and the reactor or the pool may drop it under their own mutexes.
    memory_budget_->Release(read_buffer_budget_bytes_ + pending_frame_bytes_ + pending_frame_overhead_bytes_ +
                            write_queue_bytes_ + write_queue_overhead_bytes_);
    read_buffer_budget_bytes_ = 0;
    pending_frame_bytes_ = 0;
    pending_frame_overhead_bytes_ = 0;
    write_queue_bytes_ = 0;
    write_queue_overhead_bytes_ = 0;
  }
  if (!closed_ && fd_ >= 0) {
    ::close(fd_);
    closed_ = true;
  }
}

int ReactorConnection::ReleaseFd() noexcept {
  const int released_fd = fd_;
  fd_ = -1;
  closed_ = true;
  return released_fd;
}

bool ReactorConnection::OnReadable() {
  if (closing_.load(std::memory_order_acquire)) {
    // Some other path (CloseWithServerBusy, a DrainTask exception handler,
    // ...) already decided to close and may have left a response queued
    // for send. Only report "safe to unregister" once that queue has
    // actually drained when that path chose a graceful terminal drain. Hard
    // I/O/cap/interest failures remain immediate closes even with residue.
    std::lock_guard<std::mutex> lock(write_mutex_);
    return close_after_write_drain_ && !write_queue_.empty();
  }

  {
    std::lock_guard<std::mutex> lock(frame_mutex_);
    // A readiness result can become stale before the event loop dispatches
    // it. Never bypass frame-queue backpressure, and never issue recv() after
    // EOF even if such an event was already present in the poll batch.
    if (read_paused_ || read_eof_.load(std::memory_order_acquire)) {
      return true;
    }
  }

  // 1. Drain the socket until a read does not fill the chunk.
  std::array<char, kRecvChunkBytes> chunk{};
  size_t enqueued = 0;
  size_t received_bytes = 0;
  while (true) {
    ssize_t n = ::recv(fd_, chunk.data(), chunk.size(), 0);
    if (n > 0) {
      // Only bytes actually received refresh the idle-timer baseline.
      last_active_.store(std::chrono::steady_clock::now(), std::memory_order_relaxed);
      received_bytes += static_cast<size_t>(n);
      const ReadAppendStatus append_status = AppendReadBytes(chunk.data(), static_cast<size_t>(n), enqueued);
      if (append_status != ReadAppendStatus::kOk) {
        return !CloseWithReadRejection(append_status);
      }
      {
        std::lock_guard<std::mutex> lock(frame_mutex_);
        // Backpressure can be published by this recv() chunk. Stop draining
        // immediately so the event loop never writes read_buf_ while the
        // worker is allowed to extract its queued suffix.
        if (read_paused_) {
          break;
        }
      }
      // epoll and kqueue are level-triggered, so yielding here cannot lose
      // unread socket data or an EOF. A short read has most likely emptied the
      // socket, and the budgets keep a single hot fd that continuously streams
      // valid frames from monopolizing the event loop.
      if (static_cast<size_t>(n) < chunk.size() || received_bytes >= kReadEventByteBudget ||
          enqueued >= kReadEventFrameBudget) {
        break;
      }
      continue;
    }
    if (n == 0) {
      // Peer performed orderly close or half-close (shutdown(SHUT_WR)). The
      // write side of the socket may still be open, so we must not tear down
      // the connection here — we have to finish dispatching any already
      // framed requests and flush the response. Set read_eof_ so subsequent
      // OnReadable calls short-circuit, then fall through to frame
      // extraction + drain task scheduling below. The drain task closes the
      // connection after the last response has been queued for send.
      //
      // Publish EOF and remove read interest while holding frame_mutex_.
      // DrainTask takes the same lock before MaybeResumeReadsLocked(), so it
      // can neither miss EOF nor re-arm a permanently-readable EOF socket
      // between these two operations.
      bool interest_update_ok = false;
      {
        std::lock_guard<std::mutex> lock(frame_mutex_);
        interest_update_ok = PublishReadEofLocked();
      }
      if (!interest_update_ok) {
        return !CloseWithReadRejection(ReadAppendStatus::kInterestUpdateFailed);
      }
      break;
    }
    // n < 0
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      break;
    }
    mygram::utils::StructuredLog()
        .Event("reactor_recv_failed")
        .Field("fd", static_cast<int64_t>(fd_))
        .Field("errno", static_cast<int64_t>(errno))
        .Field("error", std::strerror(errno))
        .Warn();
    MarkClosingImmediately();
    return false;
  }

  // 2. If we parsed at least one frame, make sure a drain task is running.
  //    The drain task will close the connection on behalf of the read path
  //    once read_eof_ is set and there is nothing left to flush.
  if (enqueued > 0) {
    if (!ScheduleDrainTask()) {
      return false;
    }
  }

  // With work still in flight the drain task, or OnWritable once the write
  // queue drains, performs the close instead.
  return !CloseIfPeerFinished();
}

bool ReactorConnection::OnWritable() {
  std::unique_lock<std::mutex> lock(write_mutex_);

  // Hard terminal failures must not send any additional bytes, even if older
  // responses remain queued. Graceful terminal paths set
  // close_after_write_drain_ and are the only closes that OnWritable drains.
  if (closing_.load(std::memory_order_acquire) && !close_after_write_drain_) {
    return false;
  }

  if (!DrainWriteQueueLocked()) {
    // Fatal send error during drain.
    MarkClosingImmediatelyLocked();
    return false;
  }

  if (!write_queue_.empty()) {
    // Partial drain: leave the queue armed, fire again on next writable event.
    return true;
  }

  // Fully drained: disarm kWritable so the event loop stops spinning on
  // this fd. If we had never actually armed (edge case — OnWritable fired
  // spuriously), skip the disarm call.
  //
  // Clear write_armed_ only when the disarm reached the multiplexer. Clearing
  // it after a failure would leave the kernel holding writable interest that
  // nothing will ever retract: OnWritable would then fire every loop
  // iteration, find an empty queue, and skip the disarm because the guard
  // above already reads false. Treat the failure as fatal for this connection,
  // matching the ArmWrite / SetReadEnabled paths.
  if (write_armed_ && reactor_ != nullptr) {
    auto disarm_result = reactor_->DisarmWrite(fd_, this);
    if (!disarm_result) {
      mygram::utils::StructuredLog()
          .Event("reactor_disarm_write_failed")
          .Field("fd", static_cast<int64_t>(fd_))
          .Field("error", disarm_result.error().to_string())
          .Warn();
      MarkClosingImmediatelyLocked();
      return false;
    }
    write_armed_ = false;
  }

  if (closing_.load(std::memory_order_acquire)) {
    return false;
  }

  // CloseIfPeerFinished takes frame_mutex_ first, so release write_mutex_ to
  // keep the file-wide lock order (frame_mutex_ -> write_mutex_).
  lock.unlock();
  return !CloseIfPeerFinished();
}

bool ReactorConnection::CloseIfPeerFinished() {
  if (!read_eof_.load(std::memory_order_acquire)) {
    return false;
  }
  // Both mutexes are held together: a frame or response published between two
  // separate checks would otherwise be dropped by the close.
  std::lock_guard<std::mutex> frame_lock(frame_mutex_);
  std::lock_guard<std::mutex> write_lock(write_mutex_);
  if (!pending_frames_.empty() || drain_scheduled_.load(std::memory_order_acquire) || !write_queue_.empty()) {
    return false;
  }
  MarkClosingImmediatelyLocked();
  return true;
}

bool ReactorConnection::ReserveBudget(size_t bytes, std::string_view kind) {
  if (memory_budget_ == nullptr || memory_budget_->TryReserve(bytes)) {
    return true;
  }
  mygram::utils::StructuredLog()
      .Event("reactor_global_buffer_budget_exhausted")
      .Field("fd", static_cast<int64_t>(fd_))
      .Field("kind", kind)
      .Field("attempted_bytes", static_cast<uint64_t>(bytes))
      .Field("used_bytes", static_cast<uint64_t>(memory_budget_->UsedBytes()))
      .Field("cap_bytes", static_cast<uint64_t>(memory_budget_->LimitBytes()))
      .Warn();
  return false;
}

void ReactorConnection::ReleaseBudget(size_t bytes) {
  if (memory_budget_ != nullptr) {
    memory_budget_->Release(bytes);
  }
}

std::string ReactorConnection::PopFrameLocked() {
  std::string frame = std::move(pending_frames_.front());
  pending_frames_.pop_front();
  pending_frame_bytes_ -= frame.size();
  pending_frame_overhead_bytes_ -= kQueueEntryOverheadBytes;
  return frame;
}

bool ReactorConnection::OnError() {
  MarkClosingImmediately();
  return false;
}

ReactorConnection::ReadAppendStatus ReactorConnection::AppendReadBytes(const char* data, size_t len, size_t& enqueued) {
  // The drain worker may call ExtractFramesLocked() while read_paused_. Keep
  // the insert, capacity check, accounting, and extraction in one critical
  // section so vector reallocation cannot race its data()/swap operations.
  std::lock_guard<std::mutex> lock(frame_mutex_);
  if (len > read_buf_.max_size() - read_buf_.size()) {
    return ReadAppendStatus::kReadBufferOverflow;
  }
  if (!ReserveBudget(len, "incomplete_request")) {
    RejectFramesLocked(ReadAppendStatus::kFrameQueueOverflow);
    return ReadAppendStatus::kFrameQueueOverflow;
  }
  auto read_reservation_guard = mygram::utils::ScopeGuard([this, len]() { ReleaseBudget(len); });
  read_buf_.insert(read_buf_.end(), data, data + len);
  read_buffer_budget_bytes_ += len;
  read_reservation_guard.Release();
  bool interest_update_ok = true;
  enqueued += ExtractFramesLocked();
  if (!read_paused_ && (frame_awaits_room_ || FrameQueueAtHighWatermarkLocked())) {
    // Serialize the state transition and mux update with DrainTask's low-
    // watermark rearm so a fast drain cannot re-enable reads before this
    // disarm reaches the kernel.
    read_paused_ = true;
    if (reactor_ != nullptr) {
      auto result = reactor_->SetReadEnabled(fd_, this, false);
      interest_update_ok = result.has_value();
    }
  }

  // A failed interest update is an engine-layer fault, not a property of the
  // bytes just received; report it ahead of the request-shaped conditions so
  // the caller never attributes a syscall failure to the peer's payload.
  if (!interest_update_ok) {
    return ReadAppendStatus::kInterestUpdateFailed;
  }
  if (frame_reject_status_ != ReadAppendStatus::kOk) {
    return frame_reject_status_;
  }
  if (frame_awaits_room_) {
    // read_buf_ starts with a complete, size-checked frame, not an unframed tail.
    return ReadAppendStatus::kOk;
  }

  // Hard cap on the unframed tail only. Completed CRLF-delimited frames are
  // moved to pending_frames_ above before this check, so a valid pipelined
  // burst larger than 1 MiB is not mistaken for one oversized request.
  // A trailing CR may be half of the delimiter, so it is not counted.
  const size_t delimiter_bytes = !read_buf_.empty() && read_buf_.back() == kFrameDelimiter[0] ? 1 : 0;
  if (read_buf_.size() - delimiter_bytes > kMaxReadBufferBytes) {
    return ReadAppendStatus::kReadBufferOverflow;
  }
  return ReadAppendStatus::kOk;
}

void ReactorConnection::MarkClosingImmediately() {
  std::lock_guard<std::mutex> lock(write_mutex_);
  MarkClosingImmediatelyLocked();
}

void ReactorConnection::MarkClosingImmediatelyLocked() {
  close_after_write_drain_ = false;
  closing_.store(true, std::memory_order_release);
}

void ReactorConnection::RejectFramesLocked(ReadAppendStatus status) {
  // The first rejection owns the reason reported to the peer.
  if (frame_reject_status_ == ReadAppendStatus::kOk) {
    frame_reject_status_ = status;
  }
}

bool ReactorConnection::DisarmReadsForDeferredCloseLocked() {
  // Level-triggered readiness on unread inbound bytes would otherwise keep
  // dispatching OnReadable for a connection that will never recv() again.
  if (reactor_ == nullptr) {
    return true;
  }
  auto result = reactor_->SetReadEnabled(fd_, this, false);
  if (result) {
    return true;
  }
  mygram::utils::StructuredLog()
      .Event("reactor_read_interest_update_failed")
      .Field("fd", static_cast<int64_t>(fd_))
      .Field("error", result.error().to_string())
      .Warn();
  MarkClosingImmediatelyLocked();
  return false;
}

bool ReactorConnection::CloseWithReadRejection(ReadAppendStatus status) {
  size_t read_buffer_size = 0;
  size_t pending_frames = 0;
  size_t pending_frame_bytes = 0;
  {
    std::lock_guard<std::mutex> lock(frame_mutex_);
    read_buffer_size = read_buf_.size();
    pending_frames = pending_frames_.size();
    pending_frame_bytes = pending_frame_bytes_;
  }
  // Each rejection keeps its own event name and wire error: an operator
  // reading the log, and a client branching on the numeric code, must
  // both be able to tell a payload problem from a multiplexer fault.
  const char* overflow_event = "reactor_read_buf_overflow";
  std::string_view wire_message = "request too large";
  mygram::utils::ErrorCode wire_code = mygram::utils::ErrorCode::kNetworkInvalidRequest;
  if (status == ReadAppendStatus::kFrameQueueOverflow) {
    overflow_event = "reactor_pending_frames_overflow";
    wire_message = "server busy";
    wire_code = mygram::utils::ErrorCode::kServerBusy;
  } else if (status == ReadAppendStatus::kInterestUpdateFailed) {
    overflow_event = "reactor_read_interest_update_failed";
    wire_message = "event multiplexer modify failed";
    wire_code = mygram::utils::ErrorCode::kNetworkReactorModifyFailed;
  }
  mygram::utils::StructuredLog()
      .Event(overflow_event)
      .Field("fd", static_cast<int64_t>(fd_))
      .Field("buf_bytes", static_cast<uint64_t>(read_buffer_size))
      .Field("cap_bytes", static_cast<uint64_t>(kMaxReadBufferBytes))
      .Field("pending_frames", static_cast<uint64_t>(pending_frames))
      .Field("pending_frame_bytes", static_cast<uint64_t>(pending_frame_bytes))
      .Warn();
  // CloseWithError publishes closing_ while holding write_mutex_, before
  // checking the queue or sending. An in-flight handler therefore cannot
  // enqueue a later response ahead of or after this error.
  return CloseWithError(wire_message, wire_code);
}

bool ReactorConnection::CloseWithError(std::string_view message, mygram::utils::ErrorCode code,
                                       const std::function<void()>& under_lock_hook) {
  std::lock_guard<std::mutex> lock(write_mutex_);

  // A previous terminal path owns the close. Never append a second error;
  // report whether its accepted write queue still needs the reactor.
  if (closing_.load(std::memory_order_acquire)) {
    return !(close_after_write_drain_ && !write_queue_.empty());
  }

  // Publish terminal state before observing the queue. EnqueueResponse uses
  // the same mutex, so no later normal response can slip in after this point.
  closing_.store(true, std::memory_order_release);
  close_after_write_drain_ = false;

  if (under_lock_hook) {
    under_lock_hook();
  }

  SendHeldRepliesLocked();

  // Frame construction can allocate. closing_ is already published, so an
  // exception cannot let a later handler response through or trigger a
  // second error from DrainTask's catch path.
  try {
    if (write_queue_.empty()) {
      // Sent without a budget charge: the refusal may be that the budget is spent.
      BestEffortSendError(fd_, message, code);
    } else {
      (void)EnqueueResponseLocked(ResponseFormatter::FormatError(message, code), /*terminal=*/true);
    }
  } catch (...) {
    // Best effort: only the error frame is lost.
  }
  return !DeferCloseToWriteDrainLocked();
}

bool ReactorConnection::CloseWithServerBusy() {
  // Publish closing before constructing the error frame: even allocation
  // failure must prevent an in-flight handler from enqueueing afterward.
  std::unique_lock<std::mutex> lock(write_mutex_);
  if (closing_.load(std::memory_order_acquire)) {
    return close_after_write_drain_ && !write_queue_.empty();
  }
  closing_.store(true, std::memory_order_release);
  close_after_write_drain_ = false;

  try {
    std::string response = ResponseFormatter::FormatError("SERVER_BUSY Server is too busy, please try again later",
                                                          mygram::utils::ErrorCode::kServerBusy);
    (void)EnqueueResponseLocked(std::move(response), /*terminal=*/true);
  } catch (...) {
    // Best effort, as in CloseWithError: only the error frame is lost.
  }
  return DeferCloseToWriteDrainLocked();
}

bool ReactorConnection::DeferCloseToWriteDrainLocked() {
  // Only an armed queue has an OnWritable to finish it. A send or arm failure
  // leaves the queue unarmed, and that close stays immediate.
  close_after_write_drain_ = write_armed_ && !write_queue_.empty();
  return close_after_write_drain_ && DisarmReadsForDeferredCloseLocked();
}

bool ReactorConnection::SubmitDrainTaskToPool(std::string_view failure_event) {
  auto self = shared_from_this();
  if (thread_pool_->Submit([self]() { self->RunDrainTask(); })) {
    return true;
  }

  drain_scheduled_.store(false, std::memory_order_release);
  if (stats_ != nullptr) {
    stats_->IncrementRequestsDeniedPoolFullTcp();
  }
  mygram::utils::StructuredLog().Event(std::string(failure_event)).Field("fd", static_cast<int64_t>(fd_)).Warn();
  const bool response_pending = CloseWithServerBusy();
  if (response_pending) {
    // The SERVER_BUSY response is now queued with write interest armed
    // (EnqueueResponse arms it whenever it cannot complete inline). Report
    // success so the caller does not unregister out from under it;
    // OnWritable drains the queue and finishes the close on its own.
    return true;
  }
  if (reactor_ != nullptr) {
    reactor_->Unregister(fd_, this);
  }
  return false;
}

bool ReactorConnection::MaybeResumeReadsLocked() {
  // EOF sockets remain level-readable forever. OnReadable publishes EOF and
  // disarms reads under frame_mutex_, so observing EOF here means the disarm
  // happened-before this drain-side low-watermark check.
  if (read_eof_.load(std::memory_order_acquire)) {
    return true;
  }
  if (!read_paused_ || pending_frames_.size() > pending_frames_low_watermark_ ||
      pending_frame_bytes_ > pending_frame_bytes_low_watermark_) {
    return true;
  }

  // A single recv() chunk can contain more complete tiny frames than the
  // high watermark. ExtractFramesLocked deliberately leaves that suffix in
  // read_buf_. While reads are disarmed, this drain worker owns the buffer;
  // refill the pending queue before deciding whether kernel reads may resume.
  (void)ExtractFramesLocked();
  if (frame_reject_status_ != ReadAppendStatus::kOk) {
    return false;
  }
  if (frame_awaits_room_ || FrameQueueAtHighWatermarkLocked()) {
    return true;
  }
  {
    // A terminal close disarms reads under write_mutex_; never re-arm after it.
    std::lock_guard<std::mutex> write_lock(write_mutex_);
    if (closing_.load(std::memory_order_acquire)) {
      return true;
    }
    if (reactor_ != nullptr) {
      auto result = reactor_->SetReadEnabled(fd_, this, true);
      if (!result) {
        RejectFramesLocked(ReadAppendStatus::kInterestUpdateFailed);
        return false;
      }
    }
  }
  read_paused_ = false;
  return true;
}

bool ReactorConnection::PublishReadEofLocked() {
  if (read_eof_.load(std::memory_order_acquire)) {
    return true;
  }
  read_eof_.store(true, std::memory_order_release);
  if (reactor_ == nullptr) {
    return true;
  }
  return reactor_->SetReadEnabled(fd_, this, false).has_value();
}

bool ReactorConnection::FrameQueueAtHighWatermarkLocked() const {
  return pending_frames_.size() >= pending_frames_high_watermark_ ||
         pending_frame_bytes_ >= pending_frame_bytes_high_watermark_;
}

size_t ReactorConnection::ExtractFramesLocked() {
  size_t enqueued = 0;
  size_t scan_start = std::min(read_scan_start_, read_buf_.size());
  size_t consumed = 0;
  frame_awaits_room_ = false;
  while (scan_start + kFrameDelimiterLen <= read_buf_.size()) {
    if (FrameQueueAtHighWatermarkLocked()) {
      break;
    }
    // Search for the next delimiter.
    const char* begin = read_buf_.data() + scan_start;
    const size_t remaining = read_buf_.size() - scan_start;
    const char* found = static_cast<const char*>(std::memchr(begin, kFrameDelimiter[0], remaining));
    if (found == nullptr) {
      scan_start = read_buf_.size();
      break;
    }
    const size_t found_off = static_cast<size_t>(found - read_buf_.data());
    if (found_off + kFrameDelimiterLen > read_buf_.size()) {
      scan_start = found_off;
      break;  // delimiter straddles the buffer end; wait for more bytes
    }
    if (read_buf_[found_off + 1] != kFrameDelimiter[1]) {
      // Lone CR without LF — skip past the CR and keep scanning.
      scan_start = found_off + 1;
      continue;
    }
    // Frame is [consumed, found_off); delimiter is [found_off, found_off+2).
    const size_t frame_len = found_off - consumed;
    if (frame_len > kMaxReadBufferBytes) {
      RejectFramesLocked(ReadAppendStatus::kReadBufferOverflow);
      break;
    }
    if (frame_len > max_pending_frame_bytes_) {
      RejectFramesLocked(ReadAppendStatus::kFrameQueueOverflow);
      break;
    }
    if (frame_len > max_pending_frame_bytes_ - pending_frame_bytes_) {
      // Only queued frames take the room, so draining them always frees it.
      frame_awaits_room_ = true;
      scan_start = found_off;
      break;
    }
    const size_t frame_budget_bytes = frame_len + kQueueEntryOverheadBytes;
    if (!ReserveBudget(frame_budget_bytes, "request_frame")) {
      RejectFramesLocked(ReadAppendStatus::kFrameQueueOverflow);
      break;
    }
    auto reservation_guard =
        mygram::utils::ScopeGuard([this, frame_budget_bytes]() { ReleaseBudget(frame_budget_bytes); });
    pending_frames_.emplace_back(read_buf_.data() + consumed, frame_len);
    reservation_guard.Release();
    pending_frame_bytes_ += frame_len;
    pending_frame_overhead_bytes_ += kQueueEntryOverheadBytes;
    ++enqueued;
    consumed = found_off + kFrameDelimiterLen;
    scan_start = consumed;
  }
  if (scan_start + kFrameDelimiterLen > read_buf_.size() &&
      (read_buf_.empty() || read_buf_.back() != kFrameDelimiter[0])) {
    scan_start = read_buf_.size();
  }
  // Preserve the point already searched on incomplete input. Retain a final
  // CR so a following LF appended by the next recv() can complete its frame.
  size_t next_scan_start = scan_start;
  if (next_scan_start == read_buf_.size() && !read_buf_.empty() && read_buf_.back() == kFrameDelimiter[0]) {
    --next_scan_start;
  }

  if (consumed > 0) {
    // Compact the unframed tail so bytes transferred to pending strings do
    // not remain hidden in vector capacity outside the global budget. Charge
    // the replacement tail before allocating it, then release the complete
    // old-buffer ownership after the swap.
    const size_t tail_size = read_buf_.size() - consumed;
    bool compacted = false;
    const bool tail_reserved = memory_budget_ != nullptr && tail_size > 0 && memory_budget_->TryReserve(tail_size);
    if (memory_budget_ == nullptr || tail_size == 0 || tail_reserved) {
      auto tail_reservation_guard = mygram::utils::ScopeGuard([this, tail_size, tail_reserved]() {
        if (tail_reserved) {
          memory_budget_->Release(tail_size);
        }
      });
      std::vector<char> tail(read_buf_.begin() + static_cast<std::ptrdiff_t>(consumed), read_buf_.end());
      read_buf_.swap(tail);
      ReleaseBudget(read_buffer_budget_bytes_);
      read_buffer_budget_bytes_ = tail_size;
      tail_reservation_guard.Release();
      compacted = true;
    }
    if (!compacted) {
      // Keeping the old capacity and its full charge is conservative. The
      // logical prefix is erased, but the budget is released only after a
      // later successful compaction or destruction.
      read_buf_.erase(read_buf_.begin(), read_buf_.begin() + static_cast<std::ptrdiff_t>(consumed));
    }
    read_scan_start_ = next_scan_start - consumed;
  } else {
    read_scan_start_ = next_scan_start;
  }
  if (enqueued > 0) {
    received_frame_.store(true, std::memory_order_release);
  }
  return enqueued;
}

bool ReactorConnection::ScheduleDrainTask() {
  bool expected = false;
  if (!drain_scheduled_.compare_exchange_strong(expected, true, std::memory_order_acq_rel, std::memory_order_acquire)) {
    // A drain task is already running or queued; it will pick up the new
    // frames when it next checks `pending_frames_`.
    return true;
  }

  if (thread_pool_ == nullptr || dispatcher_ == nullptr) {
    // Misconfiguration — no way to process the frames.
    drain_scheduled_.store(false, std::memory_order_release);
    MarkClosingImmediately();
    return false;
  }

  return SubmitDrainTaskToPool("reactor_drain_submit_failed");
}

void ReactorConnection::RunDrainTask() {
  try {
    DrainTask();
  } catch (...) {
    // The rescheduling or the close itself failed. A connection left with
    // drain_scheduled_ set would count as busy and never be reaped.
    MarkClosingImmediately();
    drain_scheduled_.store(false, std::memory_order_release);
    if (reactor_ != nullptr) {
      reactor_->Unregister(fd_, this);
    }
  }
}

void ReactorConnection::DrainTask() {
  size_t frames_in_turn = 0;
  try {
    while (!closing_.load(std::memory_order_acquire)) {
      std::string frame;
      size_t frame_budget_bytes = 0;
      // Before the pop: refilling the queue after it can throw.
      auto frame_budget_guard =
          mygram::utils::ScopeGuard([this, &frame_budget_bytes]() { ReleaseBudget(frame_budget_bytes); });
      ReadAppendStatus resume_status = ReadAppendStatus::kOk;
      bool lookup_follows = false;
      {
        std::lock_guard<std::mutex> lock(frame_mutex_);
        if (pending_frames_.empty()) {
          break;
        }
        // Rejoin the pool queue so a peer that never stops sending cannot keep
        // this worker. When the pool refuses, this task carries on.
        if (frames_in_turn == kDrainFrameBudget) {
          frames_in_turn = 0;
          if (thread_pool_->Submit([self = shared_from_this()]() { self->RunDrainTask(); })) {
            return;
          }
        }
        ++frames_in_turn;
        frame = PopFrameLocked();
        frame_budget_bytes = frame.size() + kQueueEntryOverheadBytes;
        if (!MaybeResumeReadsLocked()) {
          resume_status = frame_reject_status_;
        }
        lookup_follows =
            frames_in_turn < kDrainFrameBudget && !pending_frames_.empty() && IsPointLookup(pending_frames_.front());
      }
      if (resume_status != ReadAppendStatus::kOk) {
        (void)CloseWithReadRejection(resume_status);
        break;
      }

      // Dispatch. `Dispatch` is synchronous and returns the full response.
      // The per-request counter is incremented inside RequestDispatcher::Dispatch
      // so all dispatch paths agree on a single canonical site; do not call
      // stats_->IncrementRequests() here or the request count will double.
      std::string response = dispatcher_->Dispatch(frame, conn_ctx_);

      // Enqueue the response for non-blocking send. The fast path in
      // EnqueueResponse attempts an inline drain before returning; only on
      // EAGAIN does it hand off to the event loop via ArmWrite.
      if (!EnqueueResponse(std::move(response), lookup_follows)) {
        // EnqueueResponse either observed an already-published terminal close
        // or published an immediate hard failure itself. Do not overwrite a
        // graceful terminal-drain decision here.
        break;
      }
    }
  } catch (const std::exception& error) {
    LogDrainException("reactor_drain_exception", fd_, error.what());
    (void)CloseWithError("Internal server error", mygram::utils::ErrorCode::kInternalError);
  } catch (...) {
    LogDrainException("reactor_drain_unknown_exception", fd_, nullptr);
    (void)CloseWithError("Internal server error", mygram::utils::ErrorCode::kInternalError);
  }

  {
    // A close published by another thread can end the loop with replies held.
    std::lock_guard<std::mutex> lock(write_mutex_);
    SendHeldRepliesLocked();
  }

  // The empty check and the clear of drain_scheduled_ share frame_mutex_, so a
  // frame queued meanwhile either is seen here or schedules its own drain. The
  // flag stays set when rescheduling, which keeps at most one drain in flight.
  bool reschedule = false;
  {
    std::lock_guard<std::mutex> lock(frame_mutex_);
    if (pending_frames_.empty() || closing_.load(std::memory_order_acquire)) {
      drain_scheduled_.store(false, std::memory_order_release);
    } else {
      reschedule = true;
    }
  }
  if (reschedule) {
    // ScheduleDrainTask would return early here: this task already holds the slot.
    if (thread_pool_ == nullptr || dispatcher_ == nullptr) {
      drain_scheduled_.store(false, std::memory_order_release);
      MarkClosingImmediately();
    } else {
      (void)SubmitDrainTaskToPool("reactor_drain_resubmit_failed");
    }
    return;
  }

  // The event loop may have queued the peer's last request and scheduled its
  // drain since the slot was released above; that task then owns the close.
  (void)CloseIfPeerFinished();

  bool should_unregister = false;
  if (closing_.load(std::memory_order_acquire)) {
    std::lock_guard<std::mutex> lock(write_mutex_);
    should_unregister = !close_after_write_drain_ || write_queue_.empty();
  }
  if (should_unregister && reactor_ != nullptr) {
    // Ask the reactor to unregister us. This is safe from a worker: the
    // IoReactor::Unregister acquires the connections_ write lock, and the
    // event loop will observe the erase on its next Poll iteration. The
    // shared_ptr held by this lambda capture keeps the object alive until
    // DrainTask returns.
    reactor_->Unregister(fd_, this);
  }
}

bool ReactorConnection::EnqueueResponse(std::string response, bool lookup_follows) {
  std::unique_lock<std::mutex> lock(write_mutex_);
  return EnqueueResponseLocked(std::move(response), /*terminal=*/false, lookup_follows);
}

void ReactorConnection::SendHeldRepliesLocked() {
  if (replies_held_) {
    replies_held_ = false;
    (void)DrainWriteQueueLocked();
  }
}

bool ReactorConnection::HeldRepliesLeaveRoomLocked(size_t payload_bytes) const {
  return payload_bytes <= kMaxHeldReplyBytes && write_queue_bytes_ <= kMaxHeldReplyBytes - payload_bytes &&
         write_queue_bytes_ + payload_bytes <= max_write_queue_bytes_ &&
         (memory_budget_ == nullptr ||
          memory_budget_->UsedBytes() + payload_bytes + kQueueEntryOverheadBytes <= memory_budget_->LimitBytes());
}

bool ReactorConnection::EnqueueResponseLocked(std::string response, bool terminal, bool lookup_follows) {
  // Payload + CRLF terminator. We hold write_mutex_ across the entire
  // enqueue + optional inline drain + optional ArmWrite sequence so that
  // the event loop's OnWritable cannot race and pop frames out from under
  // us mid-drain, and so OnWritable cannot observe write_armed_ in an
  // inconsistent state relative to the multiplexer's interest mask.
  //
  // Holding `write_mutex_` across `reactor_->ArmWrite` is safe: ArmWrite
  // only acquires the reactor's `mux_lifecycle_` (shared). No IoReactor
  // method ever takes `write_mutex_`, so there is no reverse lock order.
  if (response.size() > std::numeric_limits<size_t>::max() - kResponseTerminatorLen) {
    MarkClosingImmediatelyLocked();
    return false;
  }
  const size_t payload_bytes = response.size() + kResponseTerminatorLen;

  if (terminal) {
    closing_.store(true, std::memory_order_release);
    close_after_write_drain_ = false;
  } else if (closing_.load(std::memory_order_acquire)) {
    return false;
  }

  // Held replies must not count against a limit they would have left by now.
  if (replies_held_ && !HeldRepliesLeaveRoomLocked(payload_bytes)) {
    replies_held_ = false;
    if (!SendOrArmLocked()) {
      return false;
    }
  }

  // Slow-reader backpressure: cap the per-connection unsent byte budget.
  // Exceeding it means the peer cannot keep up, so the connection is closed.
  if (write_queue_bytes_ > max_write_queue_bytes_ || payload_bytes > max_write_queue_bytes_ - write_queue_bytes_) {
    mygram::utils::StructuredLog()
        .Event("reactor_write_queue_overflow")
        .Field("fd", static_cast<int64_t>(fd_))
        .Field("current_bytes", static_cast<uint64_t>(write_queue_bytes_))
        .Field("attempted_bytes", static_cast<uint64_t>(payload_bytes))
        .Field("cap_bytes", static_cast<uint64_t>(max_write_queue_bytes_))
        .Warn();
    MarkClosingImmediatelyLocked();
    return false;
  }

  if (payload_bytes > std::numeric_limits<size_t>::max() - kQueueEntryOverheadBytes) {
    MarkClosingImmediatelyLocked();
    return false;
  }
  const size_t response_budget_bytes = payload_bytes + kQueueEntryOverheadBytes;
  if (!ReserveBudget(response_budget_bytes, "write_queue")) {
    MarkClosingImmediatelyLocked();
    return false;
  }
  auto reservation_guard =
      mygram::utils::ScopeGuard([this, response_budget_bytes]() { ReleaseBudget(response_budget_bytes); });

  response.append(kResponseTerminator, kResponseTerminatorLen);
  write_queue_.emplace_back(std::move(response));
  write_queue_bytes_ += payload_bytes;
  write_queue_overhead_bytes_ += kQueueEntryOverheadBytes;
  reservation_guard.Release();
  pending_write_bytes_.store(write_queue_bytes_, std::memory_order_relaxed);

  if (lookup_follows && !terminal && !write_armed_ && write_queue_.size() < kMaxHeldReplies &&
      write_queue_bytes_ < kMaxHeldReplyBytes) {
    replies_held_ = true;
    return true;
  }
  replies_held_ = false;

  // An unarmed queue has no event-loop drain coming, so send inline first. An
  // armed one is picked up by the event loop's OnWritable when it next fires.
  if (!write_armed_ && !SendOrArmLocked()) {
    return false;
  }
  close_after_write_drain_ = terminal && !write_queue_.empty();
  return true;
}

bool ReactorConnection::SendOrArmLocked() {
  if (!DrainWriteQueueLocked()) {
    MarkClosingImmediatelyLocked();
    return false;  // fatal send error
  }
  if (write_queue_.empty()) {
    return true;  // fully drained inline — no arming required
  }
  // Residue remains → ask the reactor to arm kWritable so the event
  // loop takes over.
  if (reactor_ == nullptr) {
    // Unit-test harness with no reactor and residue we cannot arm on.
    MarkClosingImmediatelyLocked();
    return false;
  }
  auto arm_result = reactor_->ArmWrite(fd_, this);
  if (!arm_result) {
    mygram::utils::StructuredLog()
        .Event("reactor_arm_write_failed")
        .Field("fd", static_cast<int64_t>(fd_))
        .Field("error", arm_result.error().to_string())
        .Warn();
    MarkClosingImmediatelyLocked();
    return false;
  }
  write_armed_ = true;
  return true;
}

bool ReactorConnection::DrainWriteQueueLocked() {
  while (!write_queue_.empty()) {
    ssize_t n = SendFromQueue(fd_, write_queue_, front_offset_);
    if (n > 0) {
      // Outbound progress resets the idle timer on whichever thread sends.
      last_active_.store(std::chrono::steady_clock::now(), std::memory_order_relaxed);
      front_offset_ += static_cast<size_t>(n);
      // Defensive underflow guard: a bug elsewhere that drives
      // write_queue_bytes_ below the actually-queued byte count would wrap
      // the size_t to ~SIZE_MAX, hiding the bug from the slow-reader gate
      // in EnqueueResponse. assert() catches it in debug builds; the
      // release-build clamp + structured log keeps the connection healthy
      // and surfaces the bug to operators without crashing.
      const auto sent_bytes = static_cast<size_t>(n);
      assert(write_queue_bytes_ >= sent_bytes);
      if (write_queue_bytes_ < sent_bytes) {
        mygram::utils::StructuredLog()
            .Event("reactor_write_accounting_underflow")
            .Field("fd", static_cast<int64_t>(fd_))
            .Field("write_queue_bytes", static_cast<uint64_t>(write_queue_bytes_))
            .Field("sent_bytes", static_cast<uint64_t>(sent_bytes))
            .Warn();
        write_queue_bytes_ = sent_bytes;
      }
      write_queue_bytes_ -= sent_bytes;
      ReleaseBudget(sent_bytes);
      pending_write_bytes_.store(write_queue_bytes_, std::memory_order_relaxed);
      while (!write_queue_.empty() && front_offset_ >= write_queue_.front().size()) {
        front_offset_ -= write_queue_.front().size();
        write_queue_.pop_front();
        write_queue_overhead_bytes_ -= kQueueEntryOverheadBytes;
        ReleaseBudget(kQueueEntryOverheadBytes);
      }
      continue;
    }
    if (n == 0) {
      // send() returning 0 on a non-zero-length buffer is undefined per POSIX
      // but defensively treat as a fatal peer state.
      return false;
    }
    // n < 0
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return true;  // partial — event loop will finish via OnWritable
    }
    // EPIPE / ECONNRESET / ENOTCONN / etc.
    mygram::utils::StructuredLog()
        .Event("reactor_send_failed")
        .Field("fd", static_cast<int64_t>(fd_))
        .Field("errno", static_cast<int64_t>(errno))
        .Field("error", std::strerror(errno))
        .Debug();
    return false;
  }
  return true;
}

}  // namespace mygramdb::server
