/**
 * @file table_generation_lock_test.cpp
 * @brief Tests of locking the generations of several tables
 */

#include "server/table_generation_lock.h"

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <string>

namespace mygramdb::server {
namespace {

TEST(TableGenerationLockTest, LocksEveryTableInNameOrder) {
  TableContext a;
  TableContext b;
  TableContext c;
  // A map that iterates in descending order: the order of the locks must not come from the container.
  const std::map<std::string, TableContext*, std::greater<>> tables{{"a", &a}, {"b", &b}, {"c", &c}};

  const auto locks = LockTableGenerations(tables);

  ASSERT_EQ(locks.size(), 3U);
  EXPECT_EQ(locks[0].mutex(), a.generation_mutex.get());
  EXPECT_EQ(locks[1].mutex(), b.generation_mutex.get());
  EXPECT_EQ(locks[2].mutex(), c.generation_mutex.get());
  for (const auto& lock : locks) {
    EXPECT_TRUE(lock.owns_lock());
  }
}

TEST(TableGenerationLockTest, TakesOwningMapsAndNoTables) {
  std::map<std::string, std::unique_ptr<TableContext>> tables;
  EXPECT_TRUE(LockTableGenerations(tables).empty());
  tables.emplace("a", std::make_unique<TableContext>());
  EXPECT_EQ(LockTableGenerations(tables).size(), 1U);
}

}  // namespace
}  // namespace mygramdb::server
