/**
 * @file roaring_staged_edit.cpp
 * @brief Single-value Roaring membership change whose commit cannot fail
 */

#include "utils/roaring_staged_edit.h"

#include <algorithm>
#include <utility>

namespace mygramdb::utils {

namespace {

using ::roaring_array_t;
using roaring::internal::array_container_t;
using roaring::internal::bitset_container_t;
using roaring::internal::container_t;

Expected<void, Error> EditFailure(const char* message) {
  return MakeUnexpected(MakeError(ErrorCode::kStorageWriteError, message, ""));
}

int32_t FindContainerIndex(const roaring_array_t& array, uint16_t key) {
  return roaring::internal::ra_get_index(&array, key);
}

bool ValidateBitmapStructure(const roaring_bitmap_t* bitmap) {
  if (bitmap == nullptr) {
    return false;
  }
  const roaring_array_t& array = bitmap->high_low_container;
  if (array.flags != 0 || array.size < 0 || array.size > 65536 || array.allocation_size < array.size ||
      array.allocation_size > 65536) {
    return false;
  }
  if (array.allocation_size > 0 &&
      (array.containers == nullptr || array.keys == nullptr || array.typecodes == nullptr)) {
    return false;
  }
  return true;
}

bool ValidateContainerAt(const roaring_array_t& array, int32_t index) {
  if (index < 0 || index >= array.size || array.containers[index] == nullptr) {
    return false;
  }
  switch (array.typecodes[index]) {
    case ARRAY_CONTAINER_TYPE: {
      const auto* container = static_cast<const array_container_t*>(array.containers[index]);
      return container->cardinality > 0 && container->cardinality <= roaring::internal::DEFAULT_MAX_SIZE &&
             container->capacity >= container->cardinality &&
             container->capacity <= roaring::internal::DEFAULT_MAX_SIZE &&
             (container->capacity == 0 || container->array != nullptr);
    }
    case BITSET_CONTAINER_TYPE: {
      const auto* container = static_cast<const bitset_container_t*>(array.containers[index]);
      return container->cardinality > 0 && container->cardinality <= (1 << 16) && container->words != nullptr;
    }
    default:
      return false;
  }
}

bool ContainerContains(const roaring_array_t& array, int32_t index, uint16_t low) {
  if (array.typecodes[index] == ARRAY_CONTAINER_TYPE) {
    return roaring::internal::array_container_contains(static_cast<const array_container_t*>(array.containers[index]),
                                                       low);
  }
  return roaring::internal::bitset_container_get(static_cast<const bitset_container_t*>(array.containers[index]), low);
}

int32_t ContainerCardinality(const roaring_array_t& array, int32_t index) {
  return array.typecodes[index] == ARRAY_CONTAINER_TYPE
             ? static_cast<const array_container_t*>(array.containers[index])->cardinality
             : static_cast<const bitset_container_t*>(array.containers[index])->cardinality;
}

int32_t ArrayGrowthCapacity(int32_t cardinality) {
  int32_t capacity = std::max<int32_t>(4, cardinality + cardinality / 2);
  return std::min<int32_t>(capacity, roaring::internal::DEFAULT_MAX_SIZE);
}

void CopyArrayWithAddedValue(const array_container_t& source, uint16_t value, array_container_t* destination) {
  const int32_t insertion =
      static_cast<int32_t>(std::lower_bound(source.array, source.array + source.cardinality, value) - source.array);
  std::copy(source.array, source.array + insertion, destination->array);
  destination->array[insertion] = value;
  std::copy(source.array + insertion, source.array + source.cardinality, destination->array + insertion + 1);
  destination->cardinality = source.cardinality + 1;
}

void CopyBitsetToArrayWithoutValue(const bitset_container_t& source, uint16_t value, array_container_t* destination) {
  int32_t position = 0;
  for (uint32_t low = 0; low < (1U << 16); ++low) {
    if (low != value && roaring::internal::bitset_container_get(&source, static_cast<uint16_t>(low))) {
      destination->array[position++] = static_cast<uint16_t>(low);
    }
  }
  destination->cardinality = position;
}

void CopyArrayToBitsetWithAddedValue(const array_container_t& source, uint16_t value, bitset_container_t* destination) {
  for (int32_t index = 0; index < source.cardinality; ++index) {
    roaring::internal::bitset_container_add(destination, source.array[index]);
  }
  roaring::internal::bitset_container_add(destination, value);
}

array_container_t* CreateSingletonArray(uint16_t low) {
  array_container_t* container = roaring::internal::array_container_create_given_capacity(1);
  if (container != nullptr) {
    container->array[0] = low;
    container->cardinality = 1;
  }
  return container;
}

}  // namespace

RoaringStagedEdit::~RoaringStagedEdit() {
  Reset();
}

RoaringStagedEdit::RoaringStagedEdit(RoaringStagedEdit&& other) noexcept
    : bitmap_(other.bitmap_),
      value_(other.value_),
      container_index_(other.container_index_),
      action_(std::exchange(other.action_, Action::kNone)),
      staged_container_(std::exchange(other.staged_container_, nullptr)),
      staged_typecode_(other.staged_typecode_),
      created_bitmap_(std::move(other.created_bitmap_)) {}

RoaringStagedEdit& RoaringStagedEdit::operator=(RoaringStagedEdit&& other) noexcept {
  if (this != &other) {
    Reset();
    bitmap_ = other.bitmap_;
    value_ = other.value_;
    container_index_ = other.container_index_;
    action_ = std::exchange(other.action_, Action::kNone);
    staged_container_ = std::exchange(other.staged_container_, nullptr);
    staged_typecode_ = other.staged_typecode_;
    created_bitmap_ = std::move(other.created_bitmap_);
  }
  return *this;
}

void RoaringStagedEdit::Reset() noexcept {
  if (staged_container_ != nullptr) {
    roaring::internal::container_free(staged_container_, staged_typecode_);
    staged_container_ = nullptr;
  }
  created_bitmap_.reset();
  action_ = Action::kNone;
  bitmap_ = nullptr;
  container_index_ = -1;
}

Expected<void, Error> RoaringStagedEdit::PrepareAdd(roaring_bitmap_t* bitmap, uint32_t value) {
  Reset();
  const auto high = static_cast<uint16_t>(value >> 16);
  const auto low = static_cast<uint16_t>(value);

  if (bitmap == nullptr) {
    RoaringBitmapPtr created(roaring_bitmap_create_with_capacity(1));
    if (!created) {
      return EditFailure("Failed to allocate Roaring bitmap");
    }
    array_container_t* container = CreateSingletonArray(low);
    if (container == nullptr) {
      return EditFailure("Failed to allocate Roaring bitmap container");
    }
    roaring::internal::ra_insert_new_key_value_at(&created->high_low_container, 0, high,
                                                  static_cast<container_t*>(container), ARRAY_CONTAINER_TYPE);
    created_bitmap_ = std::move(created);
    value_ = value;
    action_ = Action::kCreateBitmap;
    return {};
  }

  if (!ValidateBitmapStructure(bitmap)) {
    return EditFailure("Roaring bitmap structure is inconsistent");
  }
  roaring_array_t& array = bitmap->high_low_container;
  const int32_t index = FindContainerIndex(array, high);
  if (index < 0) {
    array_container_t* container = CreateSingletonArray(low);
    if (container == nullptr) {
      return EditFailure("Failed to allocate Roaring bitmap container");
    }
    staged_container_ = static_cast<container_t*>(container);
    staged_typecode_ = ARRAY_CONTAINER_TYPE;
    if (!roaring::internal::extend_array(&array, 1)) {
      Reset();
      return EditFailure("Failed to grow Roaring bitmap container index");
    }
    bitmap_ = bitmap;
    value_ = value;
    container_index_ = index;
    action_ = Action::kInsertContainer;
    return {};
  }
  if (!ValidateContainerAt(array, index)) {
    return EditFailure("Roaring bitmap container is inconsistent");
  }
  if (ContainerContains(array, index, low)) {
    return EditFailure("Roaring bitmap addition membership is inconsistent");
  }

  bitmap_ = bitmap;
  value_ = value;
  container_index_ = index;
  action_ = Action::kAddInPlace;
  if (array.typecodes[index] != ARRAY_CONTAINER_TYPE) {
    return {};
  }
  const auto* source = static_cast<const array_container_t*>(array.containers[index]);
  if (source->cardinality < roaring::internal::DEFAULT_MAX_SIZE) {
    if (source->cardinality < source->capacity) {
      return {};
    }
    array_container_t* grown =
        roaring::internal::array_container_create_given_capacity(ArrayGrowthCapacity(source->cardinality));
    if (grown == nullptr) {
      Reset();
      return EditFailure("Failed to grow Roaring bitmap array container");
    }
    CopyArrayWithAddedValue(*source, low, grown);
    staged_container_ = static_cast<container_t*>(grown);
    staged_typecode_ = ARRAY_CONTAINER_TYPE;
  } else {
    bitset_container_t* promoted = roaring::internal::bitset_container_create();
    if (promoted == nullptr) {
      Reset();
      return EditFailure("Failed to promote Roaring bitmap to bitset container");
    }
    CopyArrayToBitsetWithAddedValue(*source, low, promoted);
    staged_container_ = static_cast<container_t*>(promoted);
    staged_typecode_ = BITSET_CONTAINER_TYPE;
  }
  action_ = Action::kReplaceContainer;
  return {};
}

Expected<void, Error> RoaringStagedEdit::CheckRemove(const roaring_bitmap_t* bitmap, uint32_t value) {
  if (!ValidateBitmapStructure(bitmap)) {
    return EditFailure("Roaring bitmap structure is inconsistent");
  }
  const roaring_array_t& array = bitmap->high_low_container;
  const int32_t index = FindContainerIndex(array, static_cast<uint16_t>(value >> 16));
  if (index < 0) {
    return EditFailure("Roaring bitmap removal membership is inconsistent");
  }
  if (!ValidateContainerAt(array, index)) {
    return EditFailure("Roaring bitmap container is inconsistent");
  }
  if (!ContainerContains(array, index, static_cast<uint16_t>(value))) {
    return EditFailure("Roaring bitmap removal membership is inconsistent");
  }
  return {};
}

Expected<void, Error> RoaringStagedEdit::PrepareRemove(roaring_bitmap_t* bitmap, uint32_t value) {
  Reset();
  if (auto checked = CheckRemove(bitmap, value); !checked) {
    return checked;
  }
  roaring_array_t& array = bitmap->high_low_container;
  const auto low = static_cast<uint16_t>(value);
  const int32_t index = FindContainerIndex(array, static_cast<uint16_t>(value >> 16));

  bitmap_ = bitmap;
  value_ = value;
  container_index_ = index;
  const int32_t cardinality = ContainerCardinality(array, index);
  if (cardinality == 1) {
    action_ = Action::kEraseContainer;
    return {};
  }
  action_ = Action::kRemoveInPlace;
  // Shrinking back to an array is optional; without it the value is cleared in the bitset.
  if (array.typecodes[index] == BITSET_CONTAINER_TYPE && cardinality == roaring::internal::DEFAULT_MAX_SIZE + 1) {
    array_container_t* shrunk =
        roaring::internal::array_container_create_given_capacity(roaring::internal::DEFAULT_MAX_SIZE);
    if (shrunk != nullptr) {
      CopyBitsetToArrayWithoutValue(*static_cast<const bitset_container_t*>(array.containers[index]), low, shrunk);
      staged_container_ = static_cast<container_t*>(shrunk);
      staged_typecode_ = ARRAY_CONTAINER_TYPE;
      action_ = Action::kReplaceContainer;
    }
  }
  return {};
}

void RoaringStagedEdit::Commit() noexcept {
  if (action_ == Action::kNone || action_ == Action::kCreateBitmap) {
    return;
  }
  roaring_array_t& array = bitmap_->high_low_container;
  const auto high = static_cast<uint16_t>(value_ >> 16);
  const auto low = static_cast<uint16_t>(value_);
  switch (action_) {
    case Action::kInsertContainer:
      roaring::internal::ra_insert_new_key_value_at(&array, -container_index_ - 1, high, staged_container_,
                                                    staged_typecode_);
      staged_container_ = nullptr;
      break;
    case Action::kReplaceContainer: {
      container_t* old_container = array.containers[container_index_];
      const uint8_t old_typecode = array.typecodes[container_index_];
      array.containers[container_index_] = staged_container_;
      array.typecodes[container_index_] = staged_typecode_;
      staged_container_ = nullptr;
      roaring::internal::container_free(old_container, old_typecode);
      break;
    }
    case Action::kAddInPlace:
      if (array.typecodes[container_index_] == ARRAY_CONTAINER_TYPE) {
        roaring::internal::array_container_add(static_cast<array_container_t*>(array.containers[container_index_]),
                                               low);
      } else {
        roaring::internal::bitset_container_add(static_cast<bitset_container_t*>(array.containers[container_index_]),
                                                low);
      }
      break;
    case Action::kEraseContainer:
      roaring::internal::ra_remove_at_index_and_free(&array, container_index_);
      break;
    case Action::kRemoveInPlace:
      if (array.typecodes[container_index_] == ARRAY_CONTAINER_TYPE) {
        roaring::internal::array_container_remove(static_cast<array_container_t*>(array.containers[container_index_]),
                                                  low);
      } else {
        roaring::internal::bitset_container_remove(static_cast<bitset_container_t*>(array.containers[container_index_]),
                                                   low);
      }
      break;
    case Action::kNone:
    case Action::kCreateBitmap:
      break;
  }
  Reset();
}

RoaringBitmapPtr RoaringStagedEdit::TakeCreatedBitmap() noexcept {
  RoaringBitmapPtr created = std::move(created_bitmap_);
  if (action_ == Action::kCreateBitmap) {
    action_ = Action::kNone;
  }
  return created;
}

}  // namespace mygramdb::utils
