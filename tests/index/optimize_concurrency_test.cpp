/**
 * @file optimize_concurrency_test.cpp
 * @brief Test concurrent access during index optimization
 *
 * This test verifies that:
 * 1. Search operations can continue during optimization
 * 2. Write operations can continue during optimization
 * 3. No deadlocks occur during concurrent optimization attempts
 *
 * The other operations run in the hook that Optimize() and OptimizeInBatches() call between
 * a snapshot and its publish, so they always fall into a running optimization.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "index/index.h"
#include "support/log_capture.h"

namespace mygramdb::index {

class OptimizeConcurrencyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    index_ = std::make_unique<Index>(2, 1);  // bigram for ASCII, unigram for CJK

    // Populate index with test data
    for (uint32_t i = 1; i <= kInitialDocs; ++i) {
      std::string text = "test document " + std::to_string(i);
      index_->AddDocument(i, text);
    }
  }

  void SetBeforeEmptiedTermEraseHook(Index& index, std::function<void()> hook) {
    index.before_emptied_term_erase_hook_for_test_ = std::move(hook);
  }

  /// The hook runs on the optimizing thread, without a lock, between each snapshot and its publish.
  void SetBeforeBatchOptimizationPublishHook(Index& index, std::function<void()> hook) {
    index.before_batch_optimization_publish_hook_for_test_ = std::move(hook);
  }

  /// Runs @p action between the first snapshot and its publish; ExpectActionRan() tells whether it did.
  void RunInsideOptimization(Index& index, std::function<void()> action) {
    action_ran_ = false;
    SetBeforeBatchOptimizationPublishHook(index, [this, &index, action = std::move(action)] {
      if (action_ran_) {
        return;
      }
      action_ran_ = true;
      EXPECT_TRUE(index.IsOptimizing());
      action();
    });
  }

  void ExpectActionRan() const { EXPECT_TRUE(action_ran_) << "the optimization never reached its publish step"; }

  /// Runs @p body(0) to @p body(count - 1), each on its own thread, and waits for all of them.
  static void RunThreads(int count, const std::function<void(int)>& body) {
    std::vector<std::thread> threads;
    threads.reserve(count);
    for (int i = 0; i < count; ++i) {
      threads.emplace_back(body, i);
    }
    for (auto& thread : threads) {
      thread.join();
    }
  }

  static std::vector<DocId> DocIdRange(DocId first, DocId last) {
    std::vector<DocId> ids;
    for (DocId id = first; id <= last; ++id) {
      ids.push_back(id);
    }
    return ids;
  }

  /// Searches and writes on several threads around @p optimize lose nothing.
  void ExpectSearchesAndWritesSurvive(const std::function<void()>& optimize) {
    constexpr int kSearchers = 2;
    constexpr int kWriters = 2;
    constexpr DocId kFirstAdded = 30000;
    constexpr DocId kIdsPerWriter = 1000000000;
    std::atomic<bool> stop{false};
    std::atomic<int> incomplete_searches{0};
    std::array<std::atomic<DocId>, kSearchers + kWriters> done{};

    std::vector<std::thread> workers;
    for (int i = 0; i < kSearchers; ++i) {
      workers.emplace_back([&, i] {
        while (!stop.load()) {
          if (index_->SearchAnd({"te", "st"}).size() != kInitialDocs) {
            incomplete_searches++;
          }
          done[i]++;
        }
      });
    }
    for (int i = 0; i < kWriters; ++i) {
      workers.emplace_back([&, i] {
        const DocId base_id = kFirstAdded + i * kIdsPerWriter;
        for (DocId count = 0; !stop.load(); ++count) {
          EXPECT_TRUE(index_->AddDocument(base_id + count, "concurrent document"));
          done[kSearchers + i]++;
        }
      });
    }

    // Two more operations of a worker mean that one of them began and ended here. No worker ends before stop.
    RunInsideOptimization(*index_, [&] {
      for (auto& count : done) {
        const DocId before = count.load();
        while (count.load() < before + 2) {
          std::this_thread::yield();
        }
      }
    });
    optimize();
    stop = true;
    for (auto& worker : workers) {
      worker.join();
    }

    ExpectActionRan();
    EXPECT_EQ(incomplete_searches.load(), 0) << "a search missed documents that nothing removed";
    std::vector<DocId> added;
    for (int i = 0; i < kWriters; ++i) {
      const DocId base_id = kFirstAdded + i * kIdsPerWriter;
      const std::vector<DocId> ids = DocIdRange(base_id, base_id + done[kSearchers + i].load() - 1);
      added.insert(added.end(), ids.begin(), ids.end());
    }
    EXPECT_EQ(index_->SearchAnd({"co"}), added);
    std::vector<DocId> all = DocIdRange(1, kInitialDocs);
    all.insert(all.end(), added.begin(), added.end());
    EXPECT_EQ(index_->SearchAnd({"do"}), all) << "a stale snapshot replaced a list that had grown";
  }

  /// One document leaves and another one comes while @p optimize runs: the list sizes stay, the content does not.
  void ExpectBalancedChangeIsKept(const std::function<void(Index&, DocId)>& optimize) {
    constexpr DocId kDocs = 200;
    const std::string text = "common term document";
    Index index(2, 1);
    for (DocId id = 1; id <= kDocs; ++id) {
      ASSERT_TRUE(index.AddDocument(id, text));
    }
    RunInsideOptimization(index, [&] {
      index.RemoveDocument(50, text);
      EXPECT_TRUE(index.AddDocument(300, text));
    });

    optimize(index, kDocs);

    ExpectActionRan();
    std::vector<DocId> expected = DocIdRange(1, 49);
    const std::vector<DocId> rest = DocIdRange(51, kDocs);
    expected.insert(expected.end(), rest.begin(), rest.end());
    expected.push_back(300);
    EXPECT_EQ(index.SearchAnd({"co"}), expected);
    EXPECT_EQ(index.SearchAnd({"do"}), expected);
  }

  static constexpr DocId kInitialDocs = 5000;
  /// A batch of every term, so an action inside the optimization reaches the snapshot of each.
  static constexpr size_t kAllTerms = 100000;

  std::unique_ptr<Index> index_;
  bool action_ran_ = false;
};

/**
 * @brief Test that searches can proceed during optimization
 */
TEST_F(OptimizeConcurrencyTest, SearchDuringOptimization) {
  std::atomic<int> complete_searches{0};
  RunInsideOptimization(*index_, [&] {
    RunThreads(4, [&](int) {
      for (int i = 0; i < 50; ++i) {
        if (index_->SearchAnd({"te", "st"}).size() == kInitialDocs) {
          complete_searches++;
        }
      }
    });
  });

  EXPECT_TRUE(index_->OptimizeInBatches(kInitialDocs, 50));

  ExpectActionRan();
  EXPECT_EQ(complete_searches.load(), 200) << "a search during optimization missed documents";
}

/**
 * @brief Test that writes can proceed during optimization
 */
TEST_F(OptimizeConcurrencyTest, WritesDuringOptimization) {
  RunInsideOptimization(*index_, [&] {
    RunThreads(2, [&](int writer) {
      for (DocId i = 0; i < 100; ++i) {
        EXPECT_TRUE(index_->AddDocument(20000 + writer * 100 + i, "new document " + std::to_string(i)));
      }
    });
  });

  EXPECT_TRUE(index_->OptimizeInBatches(kInitialDocs, kAllTerms));

  ExpectActionRan();
  EXPECT_EQ(index_->SearchAnd({"ne"}), DocIdRange(20000, 20199));
  EXPECT_EQ(index_->SearchAnd({"do"}).size(), kInitialDocs + 200U);
}

/**
 * @brief An optimization refuses every other one until it has ended
 */
TEST_F(OptimizeConcurrencyTest, ConcurrentOptimizationAttempts) {
  std::atomic<int> rejections{0};
  RunInsideOptimization(*index_, [&] {
    RunThreads(3, [&](int) {
      if (!index_->OptimizeInBatches(kInitialDocs, 50)) {
        rejections++;
      }
    });
    EXPECT_TRUE(index_->IsOptimizing()) << "a refused attempt must not end the running optimization";
  });

  EXPECT_TRUE(index_->OptimizeInBatches(kInitialDocs, 50));

  ExpectActionRan();
  EXPECT_EQ(rejections.load(), 3) << "an optimization was admitted while another one was running";
  EXPECT_FALSE(index_->IsOptimizing());
  EXPECT_TRUE(index_->OptimizeInBatches(kInitialDocs, 50)) << "an ended optimization must admit the next one";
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
 *
 * The workers run before, during and after the optimization, and each completes at least one
 * operation between a snapshot and its publish.
 */
TEST_F(OptimizeConcurrencyTest, MixedOperationsDuringOptimization) {
  ExpectSearchesAndWritesSurvive([&] { EXPECT_TRUE(index_->OptimizeInBatches(kInitialDocs, kAllTerms)); });
}

/// The same for the optimization that publishes all terms at once.
TEST_F(OptimizeConcurrencyTest, OptimizeThreadSafety) {
  ExpectSearchesAndWritesSurvive([&] { index_->Optimize(kInitialDocs); });
}

/**
 * @brief Optimize() must not lose documents that several writers add while it runs
 */
TEST_F(OptimizeConcurrencyTest, MassiveConcurrentAdditionsDuringOptimization) {
  constexpr DocId kFirstAdded = 50000;
  constexpr DocId kDocsPerWriter = 500;
  constexpr int kWriters = 4;
  RunInsideOptimization(*index_, [&] {
    RunThreads(kWriters, [&](int writer) {
      const DocId base_id = kFirstAdded + writer * kDocsPerWriter;
      for (DocId id = base_id; id < base_id + kDocsPerWriter; ++id) {
        EXPECT_TRUE(index_->AddDocument(id, "concurrent document " + std::to_string(id)));
      }
    });
  });

  index_->Optimize(kInitialDocs);

  ExpectActionRan();
  const std::vector<DocId> added = DocIdRange(kFirstAdded, kFirstAdded + kWriters * kDocsPerWriter - 1);
  EXPECT_EQ(index_->SearchAnd({"co"}), added);
  // The snapshot holds "do" without the added documents.
  std::vector<DocId> all = DocIdRange(1, kInitialDocs);
  all.insert(all.end(), added.begin(), added.end());
  EXPECT_EQ(index_->SearchAnd({"do"}), all) << "a stale snapshot replaced a list that had grown";
}

/**
 * @brief OptimizeInBatches() must not lose documents added during optimization
 *
 * Every batch sees one write of each writer between its snapshot and its publish.
 */
TEST_F(OptimizeConcurrencyTest, OptimizeInBatchesDataLossRegression) {
  constexpr DocId kFirstAdded = 60000;
  constexpr int kWriters = 4;
  constexpr size_t kBatchSize = 5;
  DocId batches = 0;
  SetBeforeBatchOptimizationPublishHook(*index_, [&] {
    RunThreads(kWriters, [&](int writer) {
      EXPECT_TRUE(index_->AddDocument(kFirstAdded + batches * kWriters + writer, "batch test document"));
    });
    ++batches;
  });

  EXPECT_TRUE(index_->OptimizeInBatches(kInitialDocs, kBatchSize));

  ASSERT_GT(batches, 1U);
  const std::vector<DocId> added = DocIdRange(kFirstAdded, kFirstAdded + batches * kWriters - 1);
  EXPECT_EQ(index_->SearchAnd({"ba"}), added);
  std::vector<DocId> all = DocIdRange(1, kInitialDocs);
  all.insert(all.end(), added.begin(), added.end());
  for (const char* term : {"te", "es", "st", "do", "oc", "cu", "um", "me", "en", "nt"}) {
    EXPECT_EQ(index_->SearchAnd({term}), all) << term;
  }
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
  ExpectBalancedChangeIsKept([](Index& index, DocId docs) { index.Optimize(docs); });
}

/**
 * @brief Remove+Add during OptimizeInBatches() must detect change
 */
TEST_F(OptimizeConcurrencyTest, RemoveAndAddDuringBatchOptimizeDetectsChange) {
  ExpectBalancedChangeIsKept([](Index& index, DocId docs) { EXPECT_TRUE(index.OptimizeInBatches(docs, kAllTerms)); });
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
  RunInsideOptimization(*index_, [&] {
    RunThreads(4, [&](int remover) {
      for (DocId id = 100 + remover; id < 200; id += 4) {
        index_->RemoveDocument(id, "test document " + std::to_string(id));
      }
    });
  });

  index_->Optimize(kInitialDocs);

  ExpectActionRan();
  std::vector<DocId> survivors = DocIdRange(1, 99);
  const std::vector<DocId> rest = DocIdRange(200, kInitialDocs);
  survivors.insert(survivors.end(), rest.begin(), rest.end());
  EXPECT_EQ(index_->SearchAnd({"te"}), survivors);
  EXPECT_EQ(index_->SearchAnd({"do"}), survivors);
}

/**
 * @brief Remove during OptimizeInBatches() must not resurrect deleted documents
 *
 * Every batch sees one removal between its snapshot and its publish.
 */
TEST_F(OptimizeConcurrencyTest, RemoveDuringBatchOptimizeDoesNotResurrect) {
  DocId removed = 0;
  SetBeforeBatchOptimizationPublishHook(*index_, [&] {
    ++removed;
    index_->RemoveDocument(removed, "test document " + std::to_string(removed));
  });

  EXPECT_TRUE(index_->OptimizeInBatches(kInitialDocs, 10));

  ASSERT_GT(removed, 1U);
  const std::vector<DocId> survivors = DocIdRange(removed + 1, kInitialDocs);
  for (const char* term : {"te", "es", "st", "do", "oc", "cu", "um", "me", "en", "nt"}) {
    EXPECT_EQ(index_->SearchAnd({term}), survivors) << term;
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

/**
 * @brief Test Optimize() snapshot lifetime with document removal
 *
 * Removing a term during optimization must not leave the snapshot with a dangling pointer, and
 * a term that comes back holds its new list, not the snapshot's.
 */
TEST_F(OptimizeConcurrencyTest, OptimizeDanglingPointerRegression) {
  // Every document is the only one of its term, so its removal erases the posting list.
  constexpr DocId kTerms = 200;
  const auto text_of = [](DocId id) {
    return std::string{static_cast<char>('a' + id / 26), static_cast<char>('a' + id % 26)};
  };
  Index index(2, 1);
  for (DocId id = 0; id < kTerms; ++id) {
    ASSERT_TRUE(index.AddDocument(id + 1, text_of(id)));
  }
  RunInsideOptimization(index, [&] {
    RunThreads(4, [&](int modifier) {
      for (DocId id = modifier; id < kTerms; id += 4) {
        index.RemoveDocument(id + 1, text_of(id));
        EXPECT_TRUE(index.SearchAnd({text_of(id)}).empty());
        // Half of the terms return with another document in a new list of the same version.
        if (id % 8 < 4) {
          EXPECT_TRUE(index.AddDocument(kTerms + id + 1, text_of(id)));
        }
      }
    });
  });

  index.Optimize(kTerms);

  ExpectActionRan();
  EXPECT_EQ(index.TermCount(), kTerms / 2);
  for (DocId id = 0; id < kTerms; ++id) {
    const std::vector<DocId> expected = id % 8 < 4 ? std::vector<DocId>{kTerms + id + 1} : std::vector<DocId>{};
    EXPECT_EQ(index.SearchAnd({text_of(id)}), expected) << text_of(id);
  }
}

/**
 * @brief Test that LoadFromStream during Optimize discards stale optimization results
 *
 * Optimize works on shared_ptr copies of posting lists outside the lock. LoadFromStream
 * increments the load_generation_ counter; Optimize checks it before applying results
 * and discards them if the generation changed. The checks per list would keep the loaded
 * data as well, so only the log event shows that the whole result was discarded.
 */
TEST_F(OptimizeConcurrencyTest, LoadFromStreamDuringOptimizeDiscardsStaleResults) {
  Index source(1);
  for (DocId id = 1; id <= 3000; ++id) {
    ASSERT_TRUE(source.AddDocument(id, "bxyz"));
  }
  std::ostringstream saved;
  ASSERT_TRUE(source.SaveToStream(saved).has_value());

  // Both states hold "b", with different documents.
  Index index(1);
  for (DocId id = 1; id <= kInitialDocs; ++id) {
    ASSERT_TRUE(index.AddDocument(id, "abc"));
  }
  RunInsideOptimization(index, [&] {
    std::istringstream stream(saved.str());
    EXPECT_TRUE(index.LoadFromStream(stream).has_value());
  });

  const mygramdb::testing::LogCapture log;
  index.Optimize(kInitialDocs);

  ExpectActionRan();
  EXPECT_NE(log.Text().find("index_optimization_discarded"), std::string::npos);
  const std::vector<DocId> loaded = DocIdRange(1, 3000);
  EXPECT_EQ(index.SearchAnd({"x"}), loaded);
  EXPECT_EQ(index.SearchAnd({"b"}), loaded) << "a stale snapshot replaced a loaded list";
  EXPECT_TRUE(index.SearchAnd({"a"}).empty()) << "a term of the replaced state came back";
}

}  // namespace mygramdb::index
