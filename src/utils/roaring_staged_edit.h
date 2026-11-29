/**
 * @file roaring_staged_edit.h
 * @brief Single-value Roaring membership change whose commit cannot fail
 *
 * Writers that must update several bitmaps all-or-nothing prepare one edit per
 * bitmap, and commit them only once every preparation has succeeded. Prepare
 * does every allocation and structural check; Commit only rewires containers.
 * Destroying a prepared edit without committing it discards it and leaves the
 * bitmap's contents unchanged (a preparation may grow the container index's
 * capacity, which is not observable).
 */

#pragma once

#include <roaring/roaring.h>

#include <cstdint>

#include "utils/error.h"
#include "utils/expected.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::utils {

/**
 * @brief One staged "add value" or "remove value" on one Roaring bitmap
 *
 * Contract: at most one edit may be pending per bitmap, and the bitmap must not
 * be modified between Prepare and Commit. The bitmap must only ever have been
 * built from array and bitset containers (no run containers), which holds for
 * bitmaps maintained solely through these edits.
 */
class RoaringStagedEdit {
 public:
  RoaringStagedEdit() = default;
  ~RoaringStagedEdit();

  RoaringStagedEdit(const RoaringStagedEdit&) = delete;
  RoaringStagedEdit& operator=(const RoaringStagedEdit&) = delete;
  RoaringStagedEdit(RoaringStagedEdit&& other) noexcept;
  RoaringStagedEdit& operator=(RoaringStagedEdit&& other) noexcept;

  /**
   * @brief Stage adding @p value to @p bitmap
   *
   * A null @p bitmap stages a new bitmap holding only @p value; take it with
   * TakeCreatedBitmap() instead of calling Commit().
   * @return kStorageWriteError when an allocation fails, the bitmap structure is
   *         invalid, or @p value is already present
   */
  [[nodiscard]] Expected<void, Error> PrepareAdd(roaring_bitmap_t* bitmap, uint32_t value);

  /**
   * @brief Stage removing @p value from @p bitmap
   *
   * Never fails on allocation: shrinking a bitset container to an array is
   * staged when it can be allocated and skipped otherwise.
   * @return kStorageWriteError when @p bitmap is null, its structure is invalid,
   *         or @p value is absent
   */
  [[nodiscard]] Expected<void, Error> PrepareRemove(roaring_bitmap_t* bitmap, uint32_t value);

  /// The validation PrepareRemove performs, staging nothing and never allocating.
  [[nodiscard]] static Expected<void, Error> CheckRemove(const roaring_bitmap_t* bitmap, uint32_t value);

  /// Apply the staged change to the bitmap. Allocation-free; a no-op when nothing is staged.
  void Commit() noexcept;

  /// The bitmap staged by PrepareAdd(nullptr, ...); null for any other edit.
  [[nodiscard]] RoaringBitmapPtr TakeCreatedBitmap() noexcept;

 private:
  enum class Action : uint8_t {
    kNone,
    kCreateBitmap,
    kInsertContainer,
    kReplaceContainer,
    kAddInPlace,
    kEraseContainer,
    kRemoveInPlace,
  };

  void Reset() noexcept;

  roaring_bitmap_t* bitmap_ = nullptr;
  uint32_t value_ = 0;
  int32_t container_index_ = -1;
  Action action_ = Action::kNone;
  roaring::internal::container_t* staged_container_ = nullptr;
  uint8_t staged_typecode_ = 0;
  RoaringBitmapPtr created_bitmap_;
};

}  // namespace mygramdb::utils
