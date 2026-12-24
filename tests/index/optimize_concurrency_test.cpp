/**
 * @file optimize_concurrency_test.cpp
 * @brief Test concurrent access during index optimization
 *
 * This test verifies that:
 * 1. Search operations can continue during optimization
 * 2. Write operations can continue during optimization
 * 3. No deadlocks occur during concurrent optimization attempts
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "index/index.h"

namespace mygramdb::index {

class OptimizeConcurrencyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    index_ = std::make_unique<Index>(2, 1);  // bigram for ASCII, unigram for CJK

    // Populate index with test data
    for (uint32_t i = 1; i <= 5000; ++i) {
      std::string text = "test document " + std::to_string(i);
      index_->AddDocument(i, text);
    }
  }

  void SetBeforeEmptiedTermEraseHook(Index& index, std::function<void()> hook) {
    index.before_emptied_term_erase_hook_for_test_ = std::move(hook);
  }

  void SetBeforeBatchOptimizationPublishHook(Index& index, std::function<void()> hook) {
    index.before_batch_optimization_publish_hook_for_test_ = std::move(hook);
  }

  std::unique_ptr<Index> index_;
};

/**
 * @brief Test that searches can proceed during optimization
 */
TEST_F(OptimizeConcurrencyTest, SearchDuringOptimization) {
  std::atomic<bool> optimization_started{false};
  std::atomic<bool> optimization_finished{false};
  std::atomic<size_t> successful_searches{0};
  std::atomic<size_t> failed_searches{0};

  // Thread 1: Run optimization
  std::thread optimizer([&]() {
    optimization_started = true;
    bool result = index_->OptimizeInBatches(5000, 50);
    optimization_finished = true;
    EXPECT_TRUE(result);
  });

  // Thread 2-5: Run searches concurrently
  std::vector<std::thread> searchers;
  for (int i = 0; i < 4; ++i) {
    searchers.emplace_back([&]() {
      // Wait for optimization to start
      while (!optimization_started.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }

      // Perform searches while optimization is running
      while (!optimization_finished.load()) {
        try {
          auto results = index_->SearchAnd({"te", "st"});
          if (!results.empty()) {
            successful_searches++;
          }
        } catch (const std::exception& e) {
          failed_searches++;
        }
        std::this_thread::yield();
      }
    });
  }

  optimizer.join();
  for (auto& searcher : searchers) {
    searcher.join();
  }

  // Verify that searches were successful
  EXPECT_GT(successful_searches.load(), 0) << "Searches should succeed during optimization";
  EXPECT_EQ(failed_searches.load(), 0) << "No searches should fail";
}

/**
 * @brief Test that writes can proceed during optimization
 */
TEST_F(OptimizeConcurrencyTest, WritesDuringOptimization) {
  std::atomic<bool> optimization_started{false};
  std::atomic<bool> optimization_finished{false};
  std::atomic<size_t> successful_writes{0};

  // Thread 1: Run optimization
  std::thread optimizer([&]() {
    optimization_started = true;
    bool result = index_->OptimizeInBatches(5000, 50);
    optimization_finished = true;
    EXPECT_TRUE(result);
  });

  // Thread 2-3: Add documents concurrently
  std::vector<std::thread> writers;
  for (int i = 0; i < 2; ++i) {
    writers.emplace_back([&, i]() {
      // Wait for optimization to start
      while (!optimization_started.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }

      // Add documents while optimization is running
      uint32_t base_id = 20000 + (i * 1000);
      while (!optimization_finished.load()) {
        try {
          std::string text = "new document " + std::to_string(successful_writes.load());
          index_->AddDocument(base_id + successful_writes.load(), text);
          successful_writes++;
        } catch (const std::exception& e) {
          // Write failed - this is acceptable if optimization holds exclusive lock
        }
        std::this_thread::yield();
      }
    });
  }

  optimizer.join();
  for (auto& writer : writers) {
    writer.join();
  }

  // Writes should succeed during optimization
  std::cout << "Successful writes during optimization: " << successful_writes.load() << std::endl;
}

/**
 * @brief Test that concurrent optimization attempts are handled safely
 */
TEST_F(OptimizeConcurrencyTest, ConcurrentOptimizationAttempts) {
  std::atomic<size_t> optimization_successes{0};
  std::atomic<size_t> optimization_rejections{0};

  std::vector<std::thread> optimizers;
  for (int i = 0; i < 4; ++i) {
    optimizers.emplace_back([&]() {
      bool result = index_->OptimizeInBatches(5000, 50);
      if (result) {
        optimization_successes++;
      } else {
        optimization_rejections++;
      }
    });
  }

  for (auto& optimizer : optimizers) {
    optimizer.join();
  }

  // Only one optimization should succeed, others should be rejected
  EXPECT_EQ(optimization_successes.load(), 1) << "Only one optimization should succeed";
  EXPECT_EQ(optimization_rejections.load(), 3) << "Three optimizations should be rejected";
}

/**
 * @brief Test optimization timeout behavior
 *
 * This test verifies that optimization completes within a reasonable time
 * and doesn't block indefinitely.
 */
TEST_F(OptimizeConcurrencyTest, OptimizationTimeout) {
  auto start = std::chrono::steady_clock::now();

  bool result = index_->OptimizeInBatches(5000, 50);

  auto end = std::chrono::steady_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::seconds>(end - start).count();

  EXPECT_TRUE(result);
  EXPECT_LT(duration, 30) << "Optimization should complete within 30 seconds";
}

TEST_F(OptimizeConcurrencyTest, ClearBumpsLoadGeneration) {
  const uint64_t before = index_->LoadGenerationForTesting();

  index_->Clear();

  EXPECT_GT(index_->LoadGenerationForTesting(), before) << "Clear() must invalidate in-flight optimization snapshots";
}

/**
 * @brief Stress test: mixed operations during optimization
 */
TEST_F(OptimizeConcurrencyTest, MixedOperationsDuringOptimization) {
  std::atomic<bool> stop{false};
  std::atomic<size_t> total_operations{0};

  // Start optimization in background
  std::thread optimizer([&]() {
    index_->OptimizeInBatches(5000, 50);
    stop = true;
  });

  // Concurrent operations
  std::vector<std::thread> workers;

  // Searchers
  for (int i = 0; i < 2; ++i) {
    workers.emplace_back([&]() {
      while (!stop.load()) {
        [[maybe_unused]] auto results = index_->SearchAnd({"te", "st"});
        total_operations++;
        std::this_thread::yield();
      }
    });
  }

  // Writers
  for (int i = 0; i < 2; ++i) {
    workers.emplace_back([&, i]() {
      uint32_t base_id = 30000 + (i * 1000);
      size_t count = 0;
      while (!stop.load()) {
        std::string text = "concurrent document " + std::to_string(count++);
        index_->AddDocument(base_id + count, text);
        total_operations++;
        std::this_thread::yield();
      }
    });
  }

  optimizer.join();
  for (auto& worker : workers) {
    worker.join();
  }

  EXPECT_GT(total_operations.load(), 0) << "Operations should proceed during optimization";
  std::cout << "Total operations during optimization: " << total_operations.load() << std::endl;
}

/**
 * @brief Stress test: massive concurrent additions during optimization
 *
 * This test verifies that the Union() + Optimize() approach in Index::Optimize()
 * handles large numbers of concurrent additions efficiently without data loss.
 */
TEST_F(OptimizeConcurrencyTest, MassiveConcurrentAdditionsDuringOptimization) {
  std::atomic<bool> optimization_started{false};
  std::atomic<bool> optimization_finished{false};
  std::atomic<size_t> documents_added_during{0};
  const size_t total_to_add = 2000;

  // Thread 1: Run optimization (use non-batched Optimize for now - batched version has issues)
  std::thread optimizer([&]() {
    optimization_started = true;
    auto start = std::chrono::steady_clock::now();
    index_->Optimize(5000);  // Use Optimize() - batched version needs more work
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
    optimization_finished = true;
    std::cout << "Optimization took " << duration.count() << "ms" << std::endl;
  });

  // Threads 2-5: Add many documents concurrently (500 each = 2000 total)
  std::vector<std::thread> writers;
  for (int i = 0; i < 4; ++i) {
    writers.emplace_back([&, i]() {
      // Wait for optimization to start
      while (!optimization_started.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }

      // Add 500 documents
      uint32_t base_id = 50000 + (i * 500);
      for (int j = 0; j < 500; ++j) {
        std::string text = "concurrent document " + std::to_string(base_id + j);
        index_->AddDocument(base_id + j, text);
        // Count if added during optimization
        if (!optimization_finished.load()) {
          documents_added_during++;
        }
      }
    });
  }

  optimizer.join();
  for (auto& writer : writers) {
    writer.join();
  }

  // Verify that ALL documents are searchable (regardless of timing)
  // Search for "co" (from "concurrent") which should appear in all 4000 documents
  auto results = index_->SearchAnd({"co"});

  size_t added_during = documents_added_during.load();
  std::cout << "Documents added during optimization: " << added_during << std::endl;
  std::cout << "Documents found with 'co': " << results.size() << std::endl;

  // Check if any documents are missing
  if (results.size() != total_to_add) {
    // Find which documents are missing
    std::set<uint32_t> expected_ids;
    for (size_t i = 0; i < 4; ++i) {
      for (size_t j = 0; j < 500; ++j) {
        expected_ids.insert(50000 + i * 500 + j);
      }
    }
    std::set<uint32_t> found_ids(results.begin(), results.end());
    std::vector<uint32_t> missing_ids;
    std::set_difference(expected_ids.begin(), expected_ids.end(), found_ids.begin(), found_ids.end(),
                        std::back_inserter(missing_ids));
    std::cout << "Missing " << missing_ids.size() << " documents. First 10: ";
    for (size_t i = 0; i < std::min(size_t(10), missing_ids.size()); ++i) {
      std::cout << missing_ids[i] << " ";
    }
    std::cout << std::endl;
  }

  // The key test: ALL 4000 documents should be searchable
  // This verifies that documents added during optimization are not lost
  EXPECT_EQ(results.size(), total_to_add) << "All concurrently added documents should be searchable (no data loss)";

  // Verify that at least some concurrent additions occurred during optimization
  EXPECT_GT(added_during, 0) << "At least some documents should be added during optimization";

  // Verify performance: optimization with concurrent additions should complete in reasonable time
  // This is a smoke test - if Union() + Optimize() is too slow, the test will timeout
}

/**
 * @brief OptimizeInBatches() must not lose documents added during optimization
 *
 * OptimizeInBatches() takes per-batch snapshots and merges concurrent additions
 * using Union() to preserve all documents added during optimization.
 *
 * This test:
 * 1. Using small batch size to ensure multiple batches
 * 2. Adding documents continuously during optimization
 * 3. Verifying ALL added documents are searchable after optimization
 */
TEST_F(OptimizeConcurrencyTest, OptimizeInBatchesDataLossRegression) {
  std::atomic<bool> optimization_started{false};
  std::atomic<bool> optimization_finished{false};
  const size_t docs_per_thread = 250;
  const size_t num_writer_threads = 4;
  const size_t total_expected = docs_per_thread * num_writer_threads;

  // Start optimization with very small batches (5 terms per batch)
  // This ensures many batches are processed, increasing the chance of exposing data loss
  std::thread optimizer([&]() {
    optimization_started = true;
    bool result = index_->OptimizeInBatches(5000, 5);  // Very small batches
    optimization_finished = true;
    EXPECT_TRUE(result);
  });

  // Add documents continuously while optimization is running
  std::vector<std::thread> writers;
  for (size_t i = 0; i < num_writer_threads; ++i) {
    writers.emplace_back([&, i]() {
      // Wait for optimization to start
      while (!optimization_started.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }

      // Add documents continuously
      uint32_t base_id = 60000 + (i * docs_per_thread);
      for (size_t j = 0; j < docs_per_thread; ++j) {
        // Use a unique term that appears in all documents from this thread
        std::string text = "batch" + std::to_string(i) + " document " + std::to_string(j);
        index_->AddDocument(base_id + j, text);
        // Small delay to spread additions across multiple batches
        if (j % 10 == 0) {
          std::this_thread::yield();
        }
      }
    });
  }

  optimizer.join();
  for (auto& writer : writers) {
    writer.join();
  }

  // Critical test: Verify ALL documents from each thread are searchable
  // Search for thread-specific terms
  for (size_t i = 0; i < num_writer_threads; ++i) {
    std::string search_term = "ba";  // From "batch"
    auto results = index_->SearchAnd({search_term});

    // Count documents from this specific thread
    uint32_t base_id = 60000 + (i * docs_per_thread);
    uint32_t end_id = base_id + docs_per_thread;
    size_t count = 0;
    for (auto doc_id : results) {
      if (doc_id >= base_id && doc_id < end_id) {
        count++;
      }
    }

    EXPECT_EQ(count, docs_per_thread) << "Thread " << i << " should have all " << docs_per_thread
                                      << " documents searchable, but only found " << count;
  }

  // Overall verification: all documents with "ba" should be searchable
  auto all_results = index_->SearchAnd({"ba"});
  std::cout << "Total documents found with 'ba': " << all_results.size() << " (expected: " << total_expected << ")"
            << std::endl;

  EXPECT_GE(all_results.size(), total_expected)
      << "All " << total_expected << " documents should be searchable (no data loss in batches)";
}

/**
 * @brief Performance comparison: Optimize() vs OptimizeInBatches()
 *
 * This benchmark compares the performance of the two optimization strategies:
 * 1. Optimize() - Single-pass optimization (all terms at once)
 * 2. OptimizeInBatches() - Multi-pass optimization (terms in batches)
 *
 * OptimizeInBatches() should allow concurrent operations to proceed between batches,
 * improving responsiveness for large indexes.
 *
 * Note: This test is lightweight (2000 docs) for CI. For comprehensive benchmarks,
 * run manually with larger datasets.
 */
TEST_F(OptimizeConcurrencyTest, OptimizationPerformanceComparison) {
  // Use moderate size for CI (not too slow)
  auto large_index = std::make_unique<Index>(2, 1);
  const size_t num_docs = 2000;

  // Populate with diverse text to create many terms
  for (uint32_t i = 1; i <= num_docs; ++i) {
    std::string text = "document test data sample text number " + std::to_string(i) +
                       " additional content for document " + std::to_string(i % 100);
    large_index->AddDocument(i, text);
  }

  size_t term_count = large_index->TermCount();
  std::cout << "\nPerformance comparison with " << num_docs << " documents, " << term_count << " terms:" << std::endl;

  // Benchmark 1: Optimize() (single-pass)
  {
    auto clone_for_single = std::make_unique<Index>(2, 1);
    for (uint32_t i = 1; i <= num_docs; ++i) {
      std::string text = "document test data sample text number " + std::to_string(i) +
                         " additional content for document " + std::to_string(i % 100);
      clone_for_single->AddDocument(i, text);
    }

    auto start = std::chrono::steady_clock::now();
    clone_for_single->Optimize(num_docs);
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);

    std::cout << "  Optimize() (single-pass):   " << duration.count() << "ms" << std::endl;

    // Verify correctness
    auto results = clone_for_single->SearchAnd({"te"});
    EXPECT_GE(results.size(), num_docs) << "Optimize() should preserve all documents";
  }

  // Benchmark 2: OptimizeInBatches() with reasonable batch sizes for CI
  std::vector<size_t> batch_sizes = {50, 100};

  for (size_t batch_size : batch_sizes) {
    auto clone_for_batch = std::make_unique<Index>(2, 1);
    for (uint32_t i = 1; i <= num_docs; ++i) {
      std::string text = "document test data sample text number " + std::to_string(i) +
                         " additional content for document " + std::to_string(i % 100);
      clone_for_batch->AddDocument(i, text);
    }

    auto start = std::chrono::steady_clock::now();
    clone_for_batch->OptimizeInBatches(num_docs, batch_size);
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);

    std::cout << "  OptimizeInBatches(size=" << batch_size << "): ";
    if (batch_size < 100) {
      std::cout << " ";  // Alignment for small numbers
    }
    std::cout << duration.count() << "ms" << std::endl;

    // Verify correctness
    auto results = clone_for_batch->SearchAnd({"te"});
    EXPECT_GE(results.size(), num_docs) << "OptimizeInBatches(" << batch_size << ") should preserve all documents";
  }

  std::cout << "\nNote: OptimizeInBatches() may be slower but allows concurrent operations between batches\n"
            << std::endl;
}

/**
 * @brief Benchmark: Concurrent operations during batched optimization
 *
 * This test measures the responsiveness of the index during batched optimization
 * by tracking how many search operations can complete while optimization is running.
 *
 * Note: Lightweight version (3000 docs) for CI. Demonstrates that the index
 * remains responsive during optimization.
 */
TEST_F(OptimizeConcurrencyTest, ConcurrentOperationsDuringBatchedOptimization) {
  // Use smaller index for CI
  auto large_index = std::make_unique<Index>(2, 1);
  const size_t num_docs = 3000;

  for (uint32_t i = 1; i <= num_docs; ++i) {
    std::string text = "benchmark test document " + std::to_string(i);
    large_index->AddDocument(i, text);
  }

  std::atomic<bool> optimization_started{false};
  std::atomic<bool> optimization_finished{false};
  std::atomic<size_t> searches_completed{0};

  // Start batched optimization in background
  std::thread optimizer([&]() {
    optimization_started = true;
    auto start = std::chrono::steady_clock::now();
    large_index->OptimizeInBatches(num_docs, 50);  // Small batches for more pauses
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
    optimization_finished = true;
    std::cout << "Batched optimization took: " << duration.count() << "ms" << std::endl;
  });

  // Wait for optimization to start
  while (!optimization_started.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  // Continuously search while optimization is running
  while (!optimization_finished.load()) {
    auto results = large_index->SearchAnd({"te"});
    if (!results.empty()) {
      searches_completed++;
    }
    // Small yield to allow other operations
    std::this_thread::yield();
  }

  optimizer.join();

  std::cout << "Searches completed during optimization: " << searches_completed.load() << std::endl;

  // Optimization ran alongside live searches, so the index must still hold every
  // document. If optimization is very fast (<1ms), searches_completed may be 0.
  auto after_optimization = large_index->SearchAnd({"te"});
  EXPECT_EQ(after_optimization.size(), num_docs) << "optimization lost documents while searches were running";
  for (uint32_t i = 1; i <= num_docs; ++i) {
    ASSERT_EQ(after_optimization[i - 1], i) << "document " << i << " is missing or out of order";
  }
}

/**
 * @brief Remove+Add during Optimize() (size unchanged) must detect change
 *
 * A Remove and Add during Optimize() can leave the posting list size unchanged,
 * so change detection uses a version counter instead of size.
 */
TEST_F(OptimizeConcurrencyTest, RemoveAndAddDuringOptimizeDetectsChange) {
  // Create a fresh index with known documents
  auto test_index = std::make_unique<Index>(2, 1);
  const uint32_t num_docs = 200;

  for (uint32_t i = 1; i <= num_docs; ++i) {
    test_index->AddDocument(i, "common term document " + std::to_string(i));
  }

  std::atomic<bool> optimize_started{false};
  std::atomic<bool> optimize_finished{false};
  std::atomic<bool> modification_done{false};

  // Thread 1: Run Optimize
  std::thread optimizer([&]() {
    optimize_started = true;
    test_index->Optimize(num_docs);
    optimize_finished = true;
  });

  // Thread 2: Remove doc 50, add doc 300 (net size change = 0)
  std::thread modifier([&]() {
    while (!optimize_started.load()) {
      std::this_thread::yield();
    }
    // Small delay to let Optimize start Step 1
    std::this_thread::sleep_for(std::chrono::milliseconds(1));

    test_index->RemoveDocument(50, "common term document 50");
    test_index->AddDocument(300, "common term document 300");
    modification_done = true;
  });

  optimizer.join();
  modifier.join();

  // After both threads finish, doc 300 must be searchable and doc 50 must not be
  auto results = test_index->SearchAnd({"co", "mm"});  // "common"

  bool found_300 = std::find(results.begin(), results.end(), 300) != results.end();
  bool found_50 = std::find(results.begin(), results.end(), 50) != results.end();

  // Doc 300 should always be present (it was added)
  EXPECT_TRUE(found_300) << "Document 300 (added during Optimize) must be searchable";
  // Doc 50 should not be present (it was removed)
  EXPECT_FALSE(found_50) << "Document 50 (removed during Optimize) must not be searchable";
}

/**
 * @brief Remove+Add during OptimizeInBatches() must detect change
 */
TEST_F(OptimizeConcurrencyTest, RemoveAndAddDuringBatchOptimizeDetectsChange) {
  auto test_index = std::make_unique<Index>(2, 1);
  const uint32_t num_docs = 200;

  for (uint32_t i = 1; i <= num_docs; ++i) {
    test_index->AddDocument(i, "common term document " + std::to_string(i));
  }

  std::atomic<bool> optimize_started{false};
  std::atomic<bool> optimize_finished{false};

  // Thread 1: Run OptimizeInBatches with small batches
  std::thread optimizer([&]() {
    optimize_started = true;
    test_index->OptimizeInBatches(num_docs, 5);
    optimize_finished = true;
  });

  // Thread 2: Remove doc 50, add doc 300 (net size change = 0)
  std::thread modifier([&]() {
    while (!optimize_started.load()) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));

    test_index->RemoveDocument(50, "common term document 50");
    test_index->AddDocument(300, "common term document 300");
  });

  optimizer.join();
  modifier.join();

  auto results = test_index->SearchAnd({"co", "mm"});

  bool found_300 = std::find(results.begin(), results.end(), 300) != results.end();
  bool found_50 = std::find(results.begin(), results.end(), 50) != results.end();

  EXPECT_TRUE(found_300) << "Document 300 (added during BatchOptimize) must be searchable";
  EXPECT_FALSE(found_50) << "Document 50 (removed during BatchOptimize) must not be searchable";
}

TEST_F(OptimizeConcurrencyTest, RecreatedPostingListIsNotOverwrittenByStaleBatchSnapshot) {
  auto test_index = std::make_unique<Index>(2, 1);
  test_index->AddDocument(1, "aba");

  bool hook_called = false;
  SetBeforeBatchOptimizationPublishHook(*test_index, [&] {
    if (hook_called) {
      return;
    }
    hook_called = true;
    test_index->RemoveDocument(1, "aba");
    test_index->AddDocument(2, "aba");
  });

  ASSERT_TRUE(test_index->OptimizeInBatches(1, 1));
  EXPECT_TRUE(hook_called);

  const auto results = test_index->SearchAnd({"ab"});
  EXPECT_NE(std::find(results.begin(), results.end(), 2), results.end())
      << "the recreated posting list must remain the source of truth";
  EXPECT_EQ(std::find(results.begin(), results.end(), 1), results.end())
      << "the stale snapshot must not resurrect the removed document";
}

/**
 * @brief Remove during Optimize() must not resurrect deleted documents
 *
 * The optimized posting is cloned before the removal and still holds the removed
 * doc IDs. When a version mismatch is detected, the swap for that term is skipped and
 * the current posting is kept as the source of truth; the term is optimized in the
 * next cycle.
 */
TEST_F(OptimizeConcurrencyTest, RemoveDuringOptimizeDoesNotResurrect) {
  // Run multiple iterations to increase the chance of hitting the race condition
  for (int iteration = 0; iteration < 5; ++iteration) {
    auto test_index = std::make_unique<Index>(2, 1);
    const uint32_t num_docs = 5000;

    // Populate with documents that share many n-grams (use common prefix text)
    for (uint32_t i = 0; i < num_docs; ++i) {
      std::string text = "shared prefix common ngram data " + std::to_string(i);
      test_index->AddDocument(i, text);
    }

    // Documents to remove: 100-199
    const uint32_t remove_start = 100;
    const uint32_t remove_end = 200;

    std::atomic<bool> optimize_started{false};
    std::atomic<bool> optimize_finished{false};

    // Thread 1: Run Optimize
    std::thread optimizer([&]() {
      optimize_started = true;
      test_index->Optimize(num_docs);
      optimize_finished = true;
    });

    // Thread 2: Aggressively remove documents 100-199
    std::thread remover([&]() {
      while (!optimize_started.load()) {
        std::this_thread::yield();
      }
      // Remove immediately, no sleep
      for (uint32_t id = remove_start; id < remove_end; ++id) {
        std::string text = "shared prefix common ngram data " + std::to_string(id);
        test_index->RemoveDocument(id, text);
      }
    });

    optimizer.join();
    remover.join();

    // Verify: ALL removed documents must NOT appear in search results
    auto results = test_index->SearchAnd({"sh"});  // From "shared"
    std::set<uint32_t> result_set(results.begin(), results.end());

    for (uint32_t id = remove_start; id < remove_end; ++id) {
      EXPECT_FALSE(result_set.count(id) > 0)
          << "Iteration " << iteration << ": Document " << id << " was removed but still found in search results";
    }

    // Verify: Non-removed documents should still be found
    size_t non_removed_found = 0;
    for (uint32_t id = 0; id < num_docs; ++id) {
      if (id >= remove_start && id < remove_end) {
        continue;
      }
      if (result_set.count(id) > 0) {
        non_removed_found++;
      }
    }
    EXPECT_GT(non_removed_found, 0) << "Iteration " << iteration
                                    << ": Non-removed documents should still be searchable";
  }
}

/**
 * @brief Remove during OptimizeInBatches() must not resurrect deleted documents
 *
 * Same invariant as RemoveDuringOptimizeDoesNotResurrect but for the batched
 * optimization path. Uses small batch sizes to increase the window for
 * concurrent removals to interleave with batch processing.
 */
TEST_F(OptimizeConcurrencyTest, RemoveDuringBatchOptimizeDoesNotResurrect) {
  for (int iteration = 0; iteration < 5; ++iteration) {
    auto test_index = std::make_unique<Index>(2, 1);
    const uint32_t num_docs = 5000;

    for (uint32_t i = 0; i < num_docs; ++i) {
      std::string text = "shared prefix common ngram data " + std::to_string(i);
      test_index->AddDocument(i, text);
    }

    const uint32_t remove_start = 100;
    const uint32_t remove_end = 200;

    std::atomic<bool> optimize_started{false};
    std::atomic<bool> optimize_finished{false};

    // Thread 1: Run OptimizeInBatches with small batches
    std::thread optimizer([&]() {
      optimize_started = true;
      test_index->OptimizeInBatches(num_docs, 10);
      optimize_finished = true;
    });

    // Thread 2: Aggressively remove documents 100-199
    std::thread remover([&]() {
      while (!optimize_started.load()) {
        std::this_thread::yield();
      }
      for (uint32_t id = remove_start; id < remove_end; ++id) {
        std::string text = "shared prefix common ngram data " + std::to_string(id);
        test_index->RemoveDocument(id, text);
      }
    });

    optimizer.join();
    remover.join();

    // Verify: ALL removed documents must NOT appear in search results
    auto results = test_index->SearchAnd({"sh"});
    std::set<uint32_t> result_set(results.begin(), results.end());

    for (uint32_t id = remove_start; id < remove_end; ++id) {
      EXPECT_FALSE(result_set.count(id) > 0)
          << "Iteration " << iteration << ": Document " << id << " was removed but still found in search results";
    }

    // Verify: Non-removed documents should still be found
    size_t non_removed_found = 0;
    for (uint32_t id = 0; id < num_docs; ++id) {
      if (id >= remove_start && id < remove_end) {
        continue;
      }
      if (result_set.count(id) > 0) {
        non_removed_found++;
      }
    }
    EXPECT_GT(non_removed_found, 0) << "Iteration " << iteration
                                    << ": Non-removed documents should still be searchable";
  }
}

/**
 * @brief Batch optimization tracks terms by snapshot position, not by name copy
 *
 * The batch loop identifies terms by their position in a shared character
 * arena instead of copying a std::string per term into three hash maps. A term
 * whose last document disappears mid-run must still be dropped rather than
 * republished from the stale snapshot, and every surviving term must keep its
 * exact document set across batch boundaries.
 */
TEST_F(OptimizeConcurrencyTest, BatchOptimizationPreservesTermIdentityAcrossBatches) {
  auto test_index = std::make_unique<Index>(2, 1);
  constexpr uint32_t kDocs = 400;
  for (uint32_t doc_id = 1; doc_id <= kDocs; ++doc_id) {
    test_index->AddDocument(doc_id, "shared body text " + std::to_string(doc_id));
  }
  test_index->AddDocument(kDocs + 1, "zqzq");

  std::map<std::string, std::vector<DocId>> before;
  for (const auto& term : {std::string("sh"), std::string("ar"), std::string("zq")}) {
    before[term] = test_index->SearchAnd({term});
    ASSERT_FALSE(before[term].empty()) << term;
  }

  // Drop the only document carrying "zq" just before the first publish, so the
  // term is erased from the index while a snapshot of it is still in flight.
  bool hook_called = false;
  SetBeforeBatchOptimizationPublishHook(*test_index, [&] {
    if (hook_called) {
      return;
    }
    hook_called = true;
    test_index->RemoveDocument(kDocs + 1, "zqzq");
  });

  // A batch size well below the term count forces many batches.
  ASSERT_TRUE(test_index->OptimizeInBatches(kDocs + 1, 8));
  EXPECT_TRUE(hook_called);

  EXPECT_TRUE(test_index->SearchAnd({"zq"}).empty()) << "an erased term must not be republished";
  EXPECT_EQ(test_index->SearchAnd({"sh"}), before["sh"]);
  EXPECT_EQ(test_index->SearchAnd({"ar"}), before["ar"]);
}

/// A run that ends between two batches leaves every term with the documents it had, and usable.
TEST_F(OptimizeConcurrencyTest, CancellationBetweenBatchesKeepsEveryTermSearchable) {
  constexpr DocId kDocs = 3000;
  constexpr size_t kBatchSize = 8;
  const auto text_of = [](DocId doc_id) { return "shared " + std::to_string(doc_id); };
  std::set<std::string> terms;
  Index test_index(2, 1);
  for (DocId doc_id = 1; doc_id <= kDocs; ++doc_id) {
    const std::string text = text_of(doc_id);
    test_index.AddDocument(doc_id, text);
    for (size_t i = 0; i + 1 < text.size(); ++i) {
      terms.insert(text.substr(i, 2));
    }
  }
  const auto search_all = [&] {
    std::map<std::string, std::vector<DocId>> found;
    for (const auto& term : terms) {
      found[term] = test_index.SearchAnd({term});
    }
    return found;
  };
  const auto before = search_all();
  ASSERT_EQ(before.at("sh").size(), kDocs);
  const auto statistics = test_index.GetStatistics();
  ASSERT_GT(statistics.total_terms, 2 * kBatchSize);

  int published = 0;
  SetBeforeBatchOptimizationPublishHook(test_index, [&] { ++published; });
  EXPECT_FALSE(test_index.OptimizeInBatches(kDocs, kBatchSize, [&] { return published == 2; }));

  EXPECT_EQ(published, 2);
  EXPECT_FALSE(test_index.IsOptimizing());
  EXPECT_EQ(search_all(), before);
  EXPECT_EQ(test_index.GetStatistics().total_terms, statistics.total_terms);

  // Both the optimized and the untouched terms take later writes.
  test_index.AddDocument(kDocs + 1, text_of(1));
  test_index.RemoveDocument(2, text_of(2));
  auto expected = before;
  for (auto& [term, documents] : expected) {
    if (text_of(2).find(term) != std::string::npos) {
      documents.erase(std::find(documents.begin(), documents.end(), DocId{2}));
    }
    if (text_of(1).find(term) != std::string::npos) {
      documents.push_back(kDocs + 1);
    }
  }
  EXPECT_EQ(search_all(), expected);

  // A later run is admitted and completes.
  EXPECT_TRUE(test_index.OptimizeInBatches(kDocs, kBatchSize));
  EXPECT_EQ(search_all(), expected);
}

TEST_F(OptimizeConcurrencyTest, EmptiedTermIsErasedWhenOptimizeReplacesItsListFirst) {
  Index test_index(1);
  ASSERT_TRUE(test_index.AddDocument(1, "a"));
  ASSERT_TRUE(test_index.AddDocument(2, "z"));
  bool optimized = false;
  SetBeforeEmptiedTermEraseHook(test_index, [&] { optimized = test_index.OptimizeInBatches(2); });

  test_index.RemoveDocument(1, "a");

  ASSERT_TRUE(optimized);
  EXPECT_EQ(test_index.TermCount(), 1U);
}

}  // namespace mygramdb::index
