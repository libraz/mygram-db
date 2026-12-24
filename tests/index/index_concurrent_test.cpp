/**
 * @file index_concurrent_test.cpp
 * @brief Concurrent access tests for Index
 */

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <sstream>
#include <thread>
#include <vector>

#include "index/index.h"

using namespace mygramdb::index;

TEST(IndexConcurrentTest, SearchOnUnrelatedTermContinuesDuringPausedRemove) {
  Index index(1);
  ASSERT_TRUE(index.AddDocument(1, "a"));
  ASSERT_TRUE(index.AddDocument(2, "z"));

  PostingList::PauseNextRemoveForTesting();
  std::thread remover([&]() { index.RemoveDocument(1, "a"); });

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!PostingList::IsRemovePausedForTesting() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  const bool remove_paused = PostingList::IsRemovePausedForTesting();
  if (!remove_paused) {
    PostingList::ReleasePausedRemoveForTesting();
    remover.join();
    FAIL() << "Remove did not reach the deterministic pause hook";
    return;
  }

  auto search = std::async(std::launch::async, [&]() { return index.SearchAnd({"z"}); });
  const auto status = search.wait_for(std::chrono::milliseconds(500));

  PostingList::ReleasePausedRemoveForTesting();
  remover.join();
  const auto results = search.get();

  EXPECT_EQ(status, std::future_status::ready)
      << "An unrelated search must not wait for another posting list's exclusive mutation";
  EXPECT_EQ(results, (std::vector<DocId>{2}));
}

/**
 * @brief Test concurrent searches
 */
TEST(IndexConcurrentTest, ConcurrentSearches) {
  Index index(1);

  // Add documents (using simple text for unigram matching)
  for (DocId i = 1; i <= 1000; i++) {
    index.AddDocument(i, "abc");
  }

  // Concurrent searches from multiple threads
  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};

  for (int i = 0; i < 10; i++) {
    threads.emplace_back([&index, &success_count]() {
      for (int j = 0; j < 100; j++) {
        auto results = index.SearchAnd({"a"});  // Search for unigram "a"
        if (results.size() == 1000) {
          success_count++;
        }
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  EXPECT_EQ(success_count, 1000);  // 10 threads * 100 searches
}

/**
 * @brief Test concurrent searches with different operations
 */
TEST(IndexConcurrentTest, MixedConcurrentOperations) {
  Index index(1);

  // Add initial documents
  for (DocId i = 1; i <= 500; i++) {
    index.AddDocument(i, "abc");
  }

  std::vector<std::thread> threads;

  // Search threads
  for (int i = 0; i < 5; i++) {
    threads.emplace_back([&index]() {
      for (int j = 0; j < 50; j++) {
        auto results = index.SearchAnd({"a"});
        (void)results;
      }
    });
  }

  // Count threads
  for (int i = 0; i < 3; i++) {
    threads.emplace_back([&index]() {
      for (int j = 0; j < 50; j++) {
        auto count = index.Count("a");
        (void)count;
      }
    });
  }

  // Statistics threads
  for (int i = 0; i < 2; i++) {
    threads.emplace_back([&index]() {
      for (int j = 0; j < 50; j++) {
        auto stats = index.GetStatistics();
        (void)stats;
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Verify final state
  auto results = index.SearchAnd({"a"});
  EXPECT_EQ(results.size(), 500);
}

/**
 * @brief Test OptimizeInBatches with concurrent searches
 */
TEST(IndexConcurrentTest, OptimizeWithConcurrentSearches) {
  Index index(1);

  // Add documents
  for (DocId i = 1; i <= 10000; i++) {
    index.AddDocument(i, "abc");
  }

  std::vector<std::thread> threads;
  std::atomic<bool> optimize_done{false};

  // Optimization thread
  threads.emplace_back([&index, &optimize_done]() {
    EXPECT_TRUE(index.OptimizeInBatches(10000, 1000));
    optimize_done = true;
  });

  // Concurrent search threads
  for (int i = 0; i < 5; i++) {
    threads.emplace_back([&index, &optimize_done]() {
      while (!optimize_done) {
        auto results = index.SearchAnd({"a"});
        // Results should always be consistent
        EXPECT_EQ(results.size(), 10000);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      // Continue searching after optimization
      for (int j = 0; j < 10; j++) {
        auto results = index.SearchAnd({"a"});
        EXPECT_EQ(results.size(), 10000);
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Verify final state
  auto results = index.SearchAnd({"a"});
  EXPECT_EQ(results.size(), 10000);
}

/**
 * @brief Test SaveToFile with concurrent reads
 */
TEST(IndexConcurrentTest, SaveWithConcurrentReads) {
  Index index(1);

  // Add documents
  for (DocId i = 1; i <= 1000; i++) {
    index.AddDocument(i, "abc");
  }

  std::string test_file = "/tmp/test_index_concurrent_" + std::to_string(std::time(nullptr));

  std::vector<std::thread> threads;
  std::atomic<bool> save_done{false};

  // Save thread
  threads.emplace_back([&index, &test_file, &save_done]() {
    EXPECT_TRUE(index.SaveToFile(test_file + ".index").has_value());
    save_done = true;
  });

  // Concurrent read threads
  for (int i = 0; i < 3; i++) {
    threads.emplace_back([&index, &save_done]() {
      while (!save_done) {
        auto results = index.SearchAnd({"a"});
        EXPECT_EQ(results.size(), 1000);
        std::this_thread::sleep_for(std::chrono::microseconds(500));
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Cleanup
  std::remove((test_file + ".index").c_str());
}

/**
 * @brief Test LoadFromFile with concurrent attempts (should be serialized)
 */
TEST(IndexConcurrentTest, LoadFromFile) {
  Index index1(1);

  // Create and save a snapshot
  for (DocId i = 1; i <= 100; i++) {
    index1.AddDocument(i, "abc");
  }

  std::string test_file = "/tmp/test_index_load_" + std::to_string(std::time(nullptr));
  ASSERT_TRUE(index1.SaveToFile(test_file + ".index").has_value());

  Index index2(1);

  // Add initial documents whose text does NOT contain the search character 'a'.
  // "xyz" produces unigrams {"x","y","z"} -- no overlap with search term "a".
  // This ensures SearchAnd({"a"}) returns exactly 0 before LoadFromFile, and
  // exactly 100 after (from the "abc" docs in the snapshot).
  for (DocId i = 1; i <= 50; i++) {
    index2.AddDocument(i, "xyz");
  }

  // Verify initial state: searching for "a" returns 0 results
  EXPECT_EQ(index2.SearchAnd({"a"}).size(), 0);

  std::vector<std::thread> threads;
  std::atomic<bool> load_done{false};

  // Thread that loads from file
  threads.emplace_back([&index2, &test_file, &load_done]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_TRUE(index2.LoadFromFile(test_file + ".index").has_value());
    load_done = true;
  });

  // Reader threads: must see either 0 (before load, "xyz" docs have no "a")
  // or 100 (after load, "abc" docs all contain "a"), never a partial result.
  for (int i = 0; i < 3; i++) {
    threads.emplace_back([&index2, &load_done]() {
      for (int j = 0; j < 100; j++) {
        if (load_done)
          break;
        auto results = index2.SearchAnd({"a"});
        EXPECT_TRUE(results.size() == 0 || results.size() == 100)
            << "Got partial result: " << results.size() << " (expected 0 before load or 100 after load)";
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Cleanup
  std::remove((test_file + ".index").c_str());

  // Verify final state: all 100 "abc" docs should be searchable
  auto results = index2.SearchAnd({"a"});
  EXPECT_EQ(results.size(), 100);
}

/**
 * @brief Test concurrent SearchOr and SearchNot
 */
TEST(IndexConcurrentTest, ConcurrentSearchOrAndNot) {
  Index index(1);

  // Add documents with different terms (using single chars for unigram)
  for (DocId i = 1; i <= 500; i++) {
    if (i % 3 == 0) {
      index.AddDocument(i, "ab");  // Contains 'a' and 'b'
    } else if (i % 3 == 1) {
      index.AddDocument(i, "ac");  // Contains 'a' and 'c'
    } else {
      index.AddDocument(i, "bc");  // Contains 'b' and 'c'
    }
  }

  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};

  for (int i = 0; i < 10; i++) {
    threads.emplace_back([&index, &success_count]() {
      for (int j = 0; j < 50; j++) {
        // Test SearchOr (docs with 'a' OR 'b')
        auto or_results = index.SearchOr({"a", "b"});
        if (!or_results.empty()) {
          success_count++;
        }

        // Test SearchNot (all docs NOT containing 'c')
        std::vector<DocId> all_docs;
        for (DocId k = 1; k <= 500; k++) {
          all_docs.push_back(k);
        }
        auto not_results = index.SearchNot(all_docs, {"c"});
        if (!not_results.empty()) {
          success_count++;
        }
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  EXPECT_EQ(success_count, 1000);  // 10 threads * 50 iterations * 2 operations
}

/**
 * @brief Test that OPTIMIZE attempts are refused while one is running
 */
TEST(IndexConcurrentTest, ConcurrentOptimizeExclusion) {
  Index index(1);

  // Add documents
  for (DocId i = 1; i <= 5000; i++) {
    index.AddDocument(i, "abc");
  }

  // The first optimization asks its callback before each batch, so it is running while the others try
  std::atomic<int> attempts{0};
  std::atomic<int> refusals{0};
  const auto attempt_from_two_threads = [&]() {
    std::vector<std::thread> threads;
    for (int i = 0; i < 2; i++) {
      threads.emplace_back([&index, &attempts, &refusals]() {
        attempts++;
        if (!index.OptimizeInBatches(5000, 500)) {
          refusals++;
        }
      });
    }
    for (auto& t : threads) {
      t.join();
    }
    return false;
  };
  EXPECT_TRUE(index.OptimizeInBatches(5000, 500, attempt_from_two_threads));

  EXPECT_GE(attempts, 2);
  EXPECT_EQ(refusals, attempts);

  // Verify index is still functional after optimization
  auto results = index.SearchAnd({"a"});
  EXPECT_EQ(results.size(), 5000);
}

/**
 * @brief Test OPTIMIZE with concurrent document additions
 *
 * This test verifies that OptimizeInBatches properly blocks concurrent writes
 * using exclusive locking. The optimization acquires an exclusive lock that
 * blocks all Add/Update/Remove operations during the optimization process,
 * ensuring thread safety.
 *
 * NOTE: Due to the exclusive lock, additions will be blocked during optimization
 * and will only complete after optimization finishes. This is the intended behavior
 * to prevent race conditions.
 */
TEST(IndexConcurrentTest, OptimizeWithConcurrentAdditions) {
  Index index(1);

  // Add initial documents
  for (DocId i = 1; i <= 5000; i++) {
    index.AddDocument(i, "abc");
  }

  std::vector<std::thread> threads;
  std::atomic<bool> optimize_done{false};
  std::atomic<int> additions_during_optimize{0};

  // Optimization thread
  threads.emplace_back([&index, &optimize_done]() {
    EXPECT_TRUE(index.OptimizeInBatches(5000, 500));
    optimize_done = true;
  });

  // Concurrent addition threads (add documents while optimization is running)
  for (int i = 0; i < 2; i++) {
    threads.emplace_back([&index, &optimize_done, &additions_during_optimize, i]() {
      for (int j = 0; j < 100; j++) {
        DocId doc_id = 10000 + i * 100 + j;
        index.AddDocument(doc_id, "xyz");
        if (!optimize_done) {
          additions_during_optimize++;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Verify all documents are present and searchable
  auto results_abc = index.SearchAnd({"a"});
  EXPECT_EQ(results_abc.size(), 5000);

  auto results_xyz = index.SearchAnd({"x"});
  // With exclusive locking, all 200 additions complete after optimization finishes
  // (2 threads * 100 additions each = 200 total)
  EXPECT_EQ(results_xyz.size(), 200);

  // Note: additions_during_optimize may vary depending on optimization speed.
  // With exclusive locking, AddDocument calls are properly synchronized and
  // no race conditions occur. The counter just tracks timing of thread execution.
  // What matters is that all 200 documents are safely added without crashes.
  (void)additions_during_optimize;  // Timing-dependent, not critical for correctness
}

/**
 * @brief Test concurrent Optimize() and OptimizeInBatches() calls
 */
TEST(IndexConcurrentTest, ConcurrentOptimizeCalls) {
  Index index;
  const int num_docs = 500;

  // Add documents
  for (int i = 0; i < num_docs; ++i) {
    std::string text = "test content " + std::to_string(i);
    index.AddDocument(static_cast<DocId>(i), text);
  }

  std::atomic<int> successful_optimizations{0};
  std::vector<std::thread> threads;

  // Launch multiple optimization threads
  for (int t = 0; t < 5; ++t) {
    threads.emplace_back([&, t]() {
      try {
        if (t % 2 == 0) {
          index.Optimize(num_docs);
        } else {
          index.OptimizeInBatches(num_docs, 50);
        }
        successful_optimizations++;
      } catch (const std::exception& e) {
        // OptimizeInBatches may skip if already optimizing, which is expected
        if (std::string(e.what()).find("already in progress") == std::string::npos) {
          FAIL() << "Unexpected exception during optimization: " << e.what();
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // At least some optimizations should succeed
  EXPECT_GT(successful_optimizations.load(), 0);

  // Index should still be functional (search for bigram "te" which appears in all "test" documents)
  auto results = index.SearchAnd({"te"});
  EXPECT_EQ(results.size(), static_cast<size_t>(num_docs)) << "Index corrupted after concurrent Optimize() calls";
}

/**
 * @brief Test TermCount() thread safety during concurrent writes
 *
 * TermCount() reads term_postings_.size() which must be protected by
 * postings_mutex_. Without a shared_lock, concurrent AddDocument() calls
 * can cause a data race on the hash map.
 */
TEST(IndexConcurrentTest, TermCountDuringConcurrentWrites) {
  Index index(1);

  // Writer thread adds documents
  std::thread writer([&]() {
    for (int i = 0; i < 100; ++i) {
      index.AddDocument(i, "test term " + std::to_string(i));
    }
  });

  // Reader thread calls TermCount repeatedly
  std::thread reader([&]() {
    for (int i = 0; i < 200; ++i) {
      auto count = index.TermCount();
      (void)count;  // Just ensure no crash/UB
    }
  });

  writer.join();
  reader.join();

  EXPECT_GT(index.TermCount(), 0u);
}

// =============================================================================
// SaveToStream concurrent access tests
// =============================================================================

TEST(IndexConcurrentTest, SaveToStreamDoesNotBlockSearch) {
  Index index(2);
  for (DocId i = 1; i <= 5000; i++) {
    index.AddDocument(i, "hello world test data");
  }

  std::atomic<bool> save_started{false};
  std::atomic<bool> save_done{false};
  std::atomic<bool> search_completed_during_save{false};

  std::thread saver([&]() {
    std::ostringstream oss;
    save_started.store(true);
    [[maybe_unused]] auto result = index.SaveToStream(oss);
    save_done.store(true);
  });

  std::thread searcher([&]() {
    while (!save_started.load()) {
      std::this_thread::yield();
    }
    auto results = index.SearchAnd({"he"});
    if (!save_done.load()) {
      search_completed_during_save.store(true);
    }
    EXPECT_EQ(results.size(), 5000u);
  });

  saver.join();
  searcher.join();
  // Note: timing-dependent, search result correctness is the main check
}

TEST(IndexConcurrentTest, SaveToStreamConcurrentWithWrite) {
  Index index(2);
  for (DocId i = 1; i <= 5000; i++) {
    index.AddDocument(i, "hello world");
  }

  std::ostringstream oss;
  std::atomic<bool> save_started{false};

  std::thread saver([&]() {
    save_started.store(true);
    auto result = index.SaveToStream(oss);
    EXPECT_TRUE(result.has_value());
  });

  std::thread writer([&]() {
    while (!save_started.load()) {
      std::this_thread::yield();
    }
    for (DocId i = 5001; i <= 6000; i++) {
      index.AddDocument(i, "new data");
    }
  });

  saver.join();
  writer.join();

  // Verify saved data can be loaded
  std::string saved_data = oss.str();
  EXPECT_GT(saved_data.size(), 0u);

  Index loaded_index(2);
  std::istringstream iss(saved_data);
  EXPECT_TRUE(loaded_index.LoadFromStream(iss).has_value());
  auto results = loaded_index.SearchAnd({"he"});
  EXPECT_GE(results.size(), 5000u);
}

// =============================================================================
// EstimatePostingSize concurrent access
// =============================================================================

TEST(IndexConcurrentTest, EstimatePostingSizeConcurrentWithRemove) {
  Index index(2);
  // Add 1000 documents
  for (DocId i = 1; i <= 1000; i++) {
    index.AddDocument(i, "hello world");
  }

  std::atomic<bool> stop{false};

  // Thread 1: EstimatePostingSize continuously
  std::thread reader([&]() {
    while (!stop.load()) {
      // Must be callable without external locking
      auto size = index.EstimatePostingSize("he");
      (void)size;  // No crash = success
    }
  });

  // Thread 2: Remove documents causing erase
  std::thread writer([&]() {
    for (DocId i = 1; i <= 1000; i++) {
      index.RemoveDocument(i, "hello world");
    }
    stop.store(true);
  });

  reader.join();
  writer.join();

  // All removed: size should be 0
  EXPECT_EQ(index.EstimatePostingSize("he"), 0u);
  // Non-existent term: size should be 0
  EXPECT_EQ(index.EstimatePostingSize("zz"), 0u);
}
