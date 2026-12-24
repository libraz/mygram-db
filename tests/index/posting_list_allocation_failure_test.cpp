// What a posting list holds after an insertion that ran out of memory.
// Replaces the global allocator, so it needs a binary of its own.

#include <gtest/gtest.h>

#include <cstdlib>
#include <new>
#include <vector>

#include "index/posting_list.h"

namespace {

thread_local bool g_fail_allocations = false;

}  // namespace

// Not inlined, nor are the deletes below: GCC would pair malloc() with operator delete, or operator new with free(),
// and warn of a mismatch.
[[gnu::noinline]] void* operator new(size_t size) {
  void* ptr = g_fail_allocations ? nullptr : std::malloc(size == 0 ? 1 : size);
  if (ptr == nullptr) {
    throw std::bad_alloc();
  }
  return ptr;
}

// Replaced too: AddressSanitizer brings its own, whose memory the delete below must not free.
[[gnu::noinline]] void* operator new(size_t size, const std::nothrow_t& /*tag*/) noexcept {
  try {
    return ::operator new(size);
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}

[[gnu::noinline]] void operator delete(void* ptr) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete(void* ptr, size_t) noexcept {
  std::free(ptr);
}

namespace mygramdb::index {

TEST(PostingListAllocationFailureTest, FailedAddLeavesTheOtherDocumentsInPlace) {
  for (const DocId added : {5U, 20U, 40U, 60U}) {
    PostingList list;
    list.AddBatch({10, 30, 50});  // sized exactly, so the next insertion allocates
    ASSERT_EQ(list.GetStrategy(), PostingStrategy::kFixedWidthDelta);

    bool threw = false;
    g_fail_allocations = true;
    try {
      list.Add(added);
    } catch (const std::bad_alloc&) {
      threw = true;
    }
    g_fail_allocations = false;

    ASSERT_TRUE(threw) << "adding " << added;
    EXPECT_EQ(list.GetAll(), (std::vector<DocId>{10, 30, 50})) << "adding " << added;

    list.Remove(added);
    list.Add(added);
    list.Add(70);
    EXPECT_EQ(list.Size(), 5U) << "adding " << added;
    EXPECT_TRUE(list.Contains(added));
    EXPECT_TRUE(list.Contains(50)) << "adding " << added;
    EXPECT_TRUE(list.Contains(70)) << "adding " << added;
  }
}

}  // namespace mygramdb::index
