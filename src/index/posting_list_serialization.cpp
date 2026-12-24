/**
 * @file posting_list_serialization.cpp
 * @brief Encoding of one posting list inside an index payload
 */

#include <cassert>
#include <cstdint>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <utility>
#include <vector>

#include "index/posting_list.h"
#include "utils/structured_log.h"

namespace mygramdb::index {

namespace {

/**
 * @brief Write a uint32_t in little-endian byte order to a buffer
 */
inline void WriteUint32LE(std::vector<uint8_t>& buf, uint32_t val) {
  buf.push_back(static_cast<uint8_t>(val & 0xFF));
  buf.push_back(static_cast<uint8_t>((val >> 8) & 0xFF));
  buf.push_back(static_cast<uint8_t>((val >> 16) & 0xFF));
  buf.push_back(static_cast<uint8_t>((val >> 24) & 0xFF));
}

/**
 * @brief Read a uint32_t in little-endian byte order from a buffer
 */
inline uint32_t ReadUint32LE(const std::vector<uint8_t>& buf, size_t& offset) {
  assert(offset + 4 <= buf.size() && "ReadUint32LE: buffer overflow");
  uint32_t val = static_cast<uint32_t>(buf[offset]) | (static_cast<uint32_t>(buf[offset + 1]) << 8) |
                 (static_cast<uint32_t>(buf[offset + 2]) << 16) | (static_cast<uint32_t>(buf[offset + 3]) << 24);
  offset += 4;
  return val;
}

/**
 * @brief Helper to get char* pointer for Roaring Bitmap serialization
 *
 * Roaring Bitmap C API requires char* for serialization output.
 * This helper encapsulates the required type conversion and pointer arithmetic.
 *
 * Why reinterpret_cast and pointer arithmetic are necessary:
 * - roaring_bitmap_portable_serialize() requires char* as output buffer
 * - We use std::vector<uint8_t> for type-safe memory management
 * - uint8_t* and char* are binary-compatible but different types
 * - Pointer arithmetic is needed to write at specific buffer offsets
 * - This is the standard pattern for C library integration
 *
 * @param buffer Vector to write serialized data
 * @param offset Offset in the buffer where serialization should start
 * @return char* pointer to the offset position
 */
inline char* GetSerializationPointer(std::vector<uint8_t>& buffer, size_t offset) {
  // Suppressing clang-tidy warnings for Roaring Bitmap C API compatibility
  // Both casts are required and safe for binary-compatible types
  return reinterpret_cast<char*>(  // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
      buffer.data() + offset);     // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

/**
 * @brief Helper to get const char* pointer for Roaring Bitmap deserialization
 *
 * Roaring Bitmap C API requires const char* for deserialization input.
 * This helper encapsulates the required type conversion and pointer arithmetic.
 *
 * Why reinterpret_cast and pointer arithmetic are necessary:
 * - roaring_bitmap_portable_deserialize() requires const char* as input
 * - We use std::vector<uint8_t> for type-safe memory management
 * - const uint8_t* and const char* are binary-compatible but different types
 * - Pointer arithmetic is needed to read from specific buffer offsets
 * - This is the standard pattern for C library integration
 *
 * @param buffer Vector containing serialized data
 * @param offset Offset in the buffer where deserialization should start
 * @return const char* pointer to the offset position
 */
inline const char* GetDeserializationPointer(const std::vector<uint8_t>& buffer, size_t offset) {
  // Suppressing clang-tidy warnings for Roaring Bitmap C API compatibility
  // Both casts are required and safe for binary-compatible types
  return reinterpret_cast<const char*>(  // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
      buffer.data() + offset);           // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

bool IsValidDeltaEncoding(const std::vector<uint32_t>& encoded) {
  if (encoded.empty()) {
    return true;
  }

  uint64_t cumulative = encoded.front();
  for (size_t i = 1; i < encoded.size(); ++i) {
    if (encoded[i] == 0) {
      return false;
    }
    cumulative += encoded[i];
    if (cumulative > std::numeric_limits<DocId>::max()) {
      return false;
    }
  }
  return true;
}

}  // namespace

bool PostingList::Serialize(std::vector<uint8_t>& buffer) const {
  std::shared_lock lock(mutex_);  // Protect read access

  // Format:
  // [1 byte: strategy] [4 bytes: size] [data...]

  // Write strategy
  buffer.push_back(static_cast<uint8_t>(strategy_.load(std::memory_order_relaxed)));

  if (strategy_.load(std::memory_order_relaxed) == PostingStrategy::kFixedWidthDelta) {
    // Write size
    if (delta_encoded_.size() > std::numeric_limits<uint32_t>::max()) {
      mygram::utils::StructuredLog()
          .Event("posting_list_serialize_failed")
          .Field("reason", "delta_list_too_large")
          .Field("size", static_cast<uint64_t>(delta_encoded_.size()))
          .Warn();
      return false;
    }
    auto size = static_cast<uint32_t>(delta_encoded_.size());
    WriteUint32LE(buffer, size);

    // Write fixed-width delta encoded data
    for (uint32_t val : delta_encoded_) {
      WriteUint32LE(buffer, val);
    }
  } else {
    // Roaring bitmap: serialize using roaring's native format
    size_t roaring_size = roaring_bitmap_portable_size_in_bytes(roaring_bitmap_.get());

    if (roaring_size > std::numeric_limits<uint32_t>::max()) {
      mygram::utils::StructuredLog()
          .Event("posting_list_serialize_failed")
          .Field("reason", "bitmap_too_large")
          .Field("size", static_cast<uint64_t>(roaring_size))
          .Warn();
      return false;
    }
    auto roaring_size_u32 = static_cast<uint32_t>(roaring_size);

    // Write size
    WriteUint32LE(buffer, roaring_size_u32);

    // Write roaring bitmap data
    size_t old_size = buffer.size();
    buffer.resize(old_size + roaring_size);
    roaring_bitmap_portable_serialize(roaring_bitmap_.get(), GetSerializationPointer(buffer, old_size));
  }

  return true;
}

bool PostingList::Deserialize(const std::vector<uint8_t>& buffer, size_t& offset) {
  std::unique_lock lock(mutex_);  // Exclusive access for write

  size_t cursor = offset;
  if (cursor >= buffer.size()) {
    return false;
  }

  // Read and validate strategy byte
  uint8_t strategy_byte = buffer[cursor++];
  if (strategy_byte > static_cast<uint8_t>(PostingStrategy::kRoaringBitmap)) {
    return false;
  }
  const auto parsed_strategy = static_cast<PostingStrategy>(strategy_byte);

  if (buffer.size() - cursor < sizeof(uint32_t)) {
    return false;
  }

  // Read size
  uint32_t size = ReadUint32LE(buffer, cursor);

  if (parsed_strategy == PostingStrategy::kFixedWidthDelta) {
    // Read fixed-width delta encoded data
    if (static_cast<size_t>(size) > (buffer.size() - cursor) / sizeof(uint32_t)) {
      return false;
    }

    std::vector<uint32_t> decoded_delta;
    decoded_delta.reserve(size);

    for (uint32_t i = 0; i < size; ++i) {
      uint32_t val = ReadUint32LE(buffer, cursor);
      decoded_delta.push_back(val);
    }

    if (!IsValidDeltaEncoding(decoded_delta)) {
      return false;
    }

    // Commit only after the complete body has validated.
    strategy_.store(parsed_strategy, std::memory_order_relaxed);
    delta_encoded_ = std::move(decoded_delta);
    RecomputeLastDocId();

    doc_count_.store(delta_encoded_.size(), std::memory_order_relaxed);
    cached_memory_size_.store(delta_encoded_.capacity() * sizeof(uint32_t) + sizeof(std::vector<uint32_t>),
                              std::memory_order_relaxed);

    roaring_bitmap_.reset();
    MaybeConvertLargeDeltaToRoaring();
  } else {
    // Read roaring bitmap
    if (static_cast<size_t>(size) > buffer.size() - cursor) {
      return false;
    }

    utils::RoaringBitmapPtr decoded_bitmap(
        roaring_bitmap_portable_deserialize_safe(GetDeserializationPointer(buffer, cursor), size));
    if (decoded_bitmap == nullptr) {
      return false;
    }
    if (!roaring_bitmap_internal_validate(decoded_bitmap.get(), nullptr)) {
      return false;
    }
    // The declared size must be exactly the bitmap's own encoding; bytes past it are not part of any posting.
    if (roaring_bitmap_portable_size_in_bytes(decoded_bitmap.get()) != size) {
      return false;
    }

    cursor += size;
    strategy_.store(parsed_strategy, std::memory_order_relaxed);
    roaring_bitmap_ = std::move(decoded_bitmap);
    delta_encoded_.clear();
    doc_count_.store(roaring_bitmap_get_cardinality(roaring_bitmap_.get()), std::memory_order_relaxed);
    cached_memory_size_.store(roaring_bitmap_portable_size_in_bytes(roaring_bitmap_.get()), std::memory_order_relaxed);
  }

  offset = cursor;
  version_.fetch_add(1, std::memory_order_release);
  return true;
}

}  // namespace mygramdb::index
