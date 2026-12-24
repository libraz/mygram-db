/**
 * @file posting_list_test_fixture.h
 * @brief Fixture and list construction shared by the PostingList tests
 */

#pragma once

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "index/posting_list.h"

namespace mygramdb::index {

class PostingListTest : public ::testing::Test {
 protected:
  void SetUp() override {}
  void TearDown() override {}
};

/**
 * @brief Helper to create a PostingList in Roaring bitmap strategy
 *
 * Forces conversion to Roaring by using a very low threshold and calling
 * Optimize() with a small total_docs value to achieve high density.
 */
inline PostingList CreateRoaringPostingList(const std::vector<DocId>& doc_ids) {
  PostingList posting(0.01);  // Very low threshold to force Roaring
  posting.AddBatch(doc_ids);
  posting.Optimize(static_cast<uint64_t>(doc_ids.size()));  // density = 1.0 >> 0.01
  return posting;
}

}  // namespace mygramdb::index
