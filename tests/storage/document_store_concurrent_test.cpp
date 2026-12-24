/**
 * @file document_store_concurrent_test.cpp
 * @brief Concurrent access tests for DocumentStore
 */

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "storage/document_store.h"

using namespace mygramdb::storage;

/**
 * @brief Test concurrent reads
 */
TEST(DocumentStoreConcurrentTest, ConcurrentReads) {
  DocumentStore store;

  // Add some documents
  for (int i = 0; i < 100; i++) {
    (void)store.AddDocument(std::to_string(i), {});
  }

  // Concurrent reads from multiple threads
  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};

  for (int i = 0; i < 10; i++) {
    threads.emplace_back([&store, &success_count]() {
      for (int j = 0; j < 100; j++) {
        auto doc = store.GetDocument(j + 1);
        if (doc.has_value()) {
          success_count++;
        }
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  EXPECT_EQ(success_count, 1000);  // 10 threads * 100 reads
}

/**
 * @brief Test concurrent read and write
 * This test may expose data races if DocumentStore is not thread-safe
 */
TEST(DocumentStoreConcurrentTest, ConcurrentReadWrite) {
  DocumentStore store;

  // Add initial documents
  for (int i = 0; i < 50; i++) {
    (void)store.AddDocument(std::to_string(i), {});
  }

  std::vector<std::thread> threads;
  std::atomic<bool> writer_done{false};

  // Writer thread - adds more documents
  threads.emplace_back([&store, &writer_done]() {
    for (int i = 50; i < 100; i++) {
      (void)store.AddDocument(std::to_string(i), {});
      std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
    writer_done = true;
  });

  // Reader threads - read documents
  for (int i = 0; i < 5; i++) {
    threads.emplace_back([&store, &writer_done]() {
      while (!writer_done) {
        for (int j = 0; j < 50; j++) {
          auto doc = store.GetDocument(j + 1);
          // Just access, don't validate (document may or may not exist)
          (void)doc;
        }
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Verify final state
  EXPECT_EQ(store.Size(), 100);
}

/**
 * @brief Test concurrent LoadFromFile and reads
 * This test exposes the LoadFromFile race condition
 */
TEST(DocumentStoreConcurrentTest, ConcurrentLoadAndRead) {
  DocumentStore store1;

  // Create and save a snapshot
  FilterMap filters;
  filters["status"] = static_cast<int32_t>(1);

  for (int i = 0; i < 100; i++) {
    EXPECT_TRUE(store1.AddDocument(std::to_string(i), filters));
  }

  std::string test_file = "/tmp/test_concurrent_load";
  ASSERT_TRUE(store1.SaveToFile(test_file + ".docs"));

  DocumentStore store2;

  // Add some initial documents
  for (int i = 0; i < 50; i++) {
    EXPECT_TRUE(store2.AddDocument(std::to_string(i), {}));
  }

  std::vector<std::thread> threads;
  std::atomic<bool> load_done{false};

  // Thread that loads from file
  threads.emplace_back([&store2, &test_file, &load_done]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    [[maybe_unused]] auto result = store2.LoadFromFile(test_file + ".docs");
    load_done = true;
  });

  // Reader threads
  for (int i = 0; i < 3; i++) {
    threads.emplace_back([&store2, &load_done]() {
      for (int j = 0; j < 100; j++) {
        if (load_done)
          break;
        auto doc = store2.GetDocument(j + 1);
        (void)doc;
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Cleanup
  std::remove((test_file + ".docs").c_str());

  EXPECT_EQ(store2.Size(), 100);
}

/**
 * @brief Test concurrent Size() calls with Add/Remove operations
 *
 * This test is designed to detect data races in DocumentStore::Size().
 * Size() acquires a lock, so concurrent calls with AddDocument/RemoveDocument are race-free.
 */
TEST(DocumentStoreConcurrentTest, ConcurrentSizeCalls) {
  DocumentStore store;

  // Add initial documents
  constexpr int kInitialDocs = 100;
  for (int i = 0; i < kInitialDocs; i++) {
    (void)store.AddDocument(std::to_string(i), {});
  }

  std::atomic<bool> stop{false};
  std::atomic<int> size_calls{0};
  std::atomic<int> add_calls{0};
  std::atomic<int> remove_calls{0};

  std::vector<std::thread> threads;

  // Size reader threads - continuously call Size()
  for (int i = 0; i < 4; i++) {
    threads.emplace_back([&store, &stop, &size_calls]() {
      while (!stop) {
        size_t size = store.Size();
        size_calls++;
        // Size should be reasonable
        EXPECT_LT(size, 10000);  // Sanity check
        std::this_thread::yield();
      }
    });
  }

  // Writer threads - add documents
  for (int i = 0; i < 2; i++) {
    threads.emplace_back([&store, &stop, &add_calls, i]() {
      int doc_id = 1000 + i * 1000;
      while (!stop) {
        FilterMap filters;
        filters["thread_id"] = static_cast<int32_t>(i);
        (void)store.AddDocument("add_" + std::to_string(doc_id++), filters);
        add_calls++;
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
    });
  }

  // Remover threads - remove documents
  for (int i = 0; i < 2; i++) {
    threads.emplace_back([&store, &stop, &remove_calls, i]() {
      int idx = i;
      while (!stop) {
        // Try to remove documents (may fail if already removed)
        DocId doc_id = static_cast<DocId>((idx % kInitialDocs) + 1);
        store.RemoveDocument(doc_id);
        remove_calls++;
        idx += 2;  // Each thread works on different documents
        std::this_thread::sleep_for(std::chrono::microseconds(150));
      }
    });
  }

  // Run for a short duration
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  stop = true;

  // Wait for all threads
  for (auto& t : threads) {
    t.join();
  }

  // Verify operations completed without crashes
  EXPECT_GT(size_calls.load(), 0);
  EXPECT_GT(add_calls.load(), 0);
  EXPECT_GT(remove_calls.load(), 0);

  // Final size should be consistent and reasonable
  size_t final_size = store.Size();
  EXPECT_LT(final_size, 10000);
}

/**
 * @brief Test SetStoreTexts() thread safety during concurrent writes
 *
 * SetStoreTexts() writes to store_texts_ which is read by AddDocument()
 * under lock. Without atomicity, concurrent calls cause a data race on
 * the plain bool member.
 */
TEST(DocumentStoreConcurrentTest, SetStoreTextsDuringConcurrentWrites) {
  DocumentStore store;

  std::thread writer([&]() {
    for (int i = 0; i < 100; ++i) {
      (void)store.AddDocument("pk" + std::to_string(i), {}, "text " + std::to_string(i));
    }
  });

  std::thread toggler([&]() {
    for (int i = 0; i < 200; ++i) {
      store.SetStoreTexts(i % 2 == 0);
    }
  });

  writer.join();
  toggler.join();

  // Toggling text storage must not disturb the identity mapping: every document
  // is stored exactly once and resolves both ways.
  EXPECT_EQ(store.Size(), 100U);
  for (int i = 0; i < 100; ++i) {
    const std::string primary_key = "pk" + std::to_string(i);
    auto doc_id = store.GetDocId(primary_key);
    ASSERT_TRUE(doc_id.has_value()) << primary_key << " was lost";
    EXPECT_EQ(store.GetPrimaryKey(*doc_id), primary_key);
  }
}

/**
 * @brief Test for next_doc_id_ single assignment on load
 *
 * Verifies that LoadFromFile() and LoadFromStream() only set next_doc_id_ once
 * under lock, preventing race conditions in multi-threaded environments.
 */
TEST(DocumentStoreConcurrentTest, LoadFromFileNoDoubleSettingRace) {
  DocumentStore store;

  // Add some documents
  const int num_docs = 100;
  for (int i = 0; i < num_docs; ++i) {
    DocId doc_id = *store.AddDocument("key_" + std::to_string(i));
    ASSERT_GT(doc_id, 0);
  }

  // Save to file
  std::string filepath = "/tmp/docstore_concurrent_test.bin";
  ASSERT_TRUE(store.SaveToFile(filepath));

  // Concurrent loads from different threads
  std::vector<std::thread> threads;
  std::atomic<int> successful_loads{0};
  std::atomic<int> load_attempts{0};

  for (int t = 0; t < 5; ++t) {
    threads.emplace_back([&]() {
      DocumentStore local_store;
      load_attempts++;

      try {
        std::string gtid;
        if (local_store.LoadFromFile(filepath, &gtid)) {
          successful_loads++;

          // Verify next_doc_id is set correctly (should be num_docs + 1)
          // Try adding a new document to check ID continuity
          DocId new_id = *local_store.AddDocument("new_key");
          EXPECT_GT(new_id, 0);
          EXPECT_GE(new_id, static_cast<DocId>(num_docs));
        }
      } catch (const std::exception& e) {
        // Load might fail if file is being written concurrently, that's ok
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // At least some loads should succeed
  EXPECT_GT(successful_loads.load(), 0);
  EXPECT_EQ(load_attempts.load(), 5);

  // Clean up
  std::remove(filepath.c_str());
}

/**
 * @brief Test concurrent LoadFromStream() doesn't cause next_doc_id_ corruption
 */
TEST(DocumentStoreConcurrentTest, LoadFromStreamNoIDCorruption) {
  DocumentStore store;

  // Add documents
  for (int i = 0; i < 50; ++i) {
    (void)store.AddDocument("doc_" + std::to_string(i));
  }

  // Save to stream
  std::ostringstream oss;
  ASSERT_TRUE(store.SaveToStream(oss, ""));

  std::string serialized_data = oss.str();

  // Multiple threads load from stream simultaneously
  std::vector<std::thread> threads;
  std::atomic<int> successful_loads{0};

  for (int t = 0; t < 3; ++t) {
    threads.emplace_back([&]() {
      DocumentStore local_store;
      std::istringstream iss(serialized_data);

      std::string gtid;
      if (local_store.LoadFromStream(iss, &gtid)) {
        successful_loads++;

        // Verify document count
        EXPECT_EQ(50, local_store.Size());

        // Add new document to verify ID is correctly set
        DocId new_id = *local_store.AddDocument("new");
        EXPECT_GT(new_id, 0);
        EXPECT_GE(new_id, 50);
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All loads should succeed
  EXPECT_EQ(3, successful_loads.load());
}

/**
 * @brief Test concurrent read access (simulating 10000 parallel clients)
 *
 * Note: DocumentStore is designed for read-heavy workloads.
 * Writes are typically from a single binlog thread.
 */
TEST(DocumentStoreTest, ConcurrentReads) {
  DocumentStore store;

  // Add documents
  for (int i = 0; i < 1000; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["status"] = static_cast<int64_t>(i % 10);
    EXPECT_TRUE(store.AddDocument(pk, filters));
  }

  // Simulate concurrent reads
  const int num_threads = 100;       // Simulate 100 concurrent threads
  const int reads_per_thread = 100;  // Each thread does 100 reads

  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &success_count]() {
      for (int i = 0; i < reads_per_thread; ++i) {
        // Random lookups
        DocId doc_id = (i % 1000) + 1;
        auto doc = store.GetDocument(doc_id);
        if (doc.has_value()) {
          success_count++;
        }

        // Filter lookups
        auto results = store.FilterByValue("status", static_cast<int64_t>(i % 10));
        if (!results.empty()) {
          success_count++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All reads should succeed
  EXPECT_EQ(success_count, num_threads * reads_per_thread * 2);
}

/**
 * @brief Test concurrent writes from multiple threads
 *
 * DocumentStore should handle concurrent writes safely.
 * This test simulates multiple binlog threads or concurrent updates.
 */
TEST(DocumentStoreTest, ConcurrentWrites) {
  DocumentStore store;

  const int num_threads = 10;
  const int writes_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &success_count, t]() {
      for (int i = 0; i < writes_per_thread; ++i) {
        std::string pk = "pk_thread" + std::to_string(t) + "_doc" + std::to_string(i);
        FilterMap filters;
        filters["thread_id"] = static_cast<int64_t>(t);
        filters["doc_num"] = static_cast<int64_t>(i);

        DocId doc_id = *store.AddDocument(pk, filters);
        if (doc_id > 0) {
          success_count++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All writes should succeed
  EXPECT_EQ(success_count.load(), num_threads * writes_per_thread);
  EXPECT_EQ(store.Size(), static_cast<size_t>(num_threads * writes_per_thread));

  // Verify data integrity - spot check some documents
  auto doc_id = store.GetDocId("pk_thread0_doc0");
  ASSERT_TRUE(doc_id.has_value());

  auto thread_id = store.GetFilterValue(doc_id.value(), "thread_id");
  ASSERT_TRUE(thread_id.has_value());
  EXPECT_EQ(std::get<int64_t>(thread_id.value()), 0);
}

/**
 * @brief Test concurrent mixed read and write operations
 *
 * Simulates realistic workload with both reads and writes happening concurrently.
 */
TEST(DocumentStoreTest, ConcurrentReadWrite) {
  DocumentStore store;

  // Pre-populate store with some documents
  for (int i = 0; i < 100; ++i) {
    std::string pk = "initial_pk" + std::to_string(i);
    FilterMap filters;
    filters["status"] = static_cast<int64_t>(i % 10);
    EXPECT_TRUE(store.AddDocument(pk, filters));
  }

  const int num_reader_threads = 20;
  const int num_writer_threads = 5;
  const int operations_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> read_success{0};
  std::atomic<int> write_success{0};

  // Launch reader threads
  for (int t = 0; t < num_reader_threads; ++t) {
    threads.emplace_back([&store, &read_success]() {
      for (int i = 0; i < operations_per_thread; ++i) {
        // Read operations
        DocId doc_id = (i % 100) + 1;
        auto doc = store.GetDocument(doc_id);
        if (doc.has_value()) {
          read_success++;
        }

        // Filter operations
        auto results = store.FilterByValue("status", static_cast<int64_t>(i % 10));
        if (!results.empty()) {
          read_success++;
        }
      }
    });
  }

  // Launch writer threads
  for (int t = 0; t < num_writer_threads; ++t) {
    threads.emplace_back([&store, &write_success, t]() {
      for (int i = 0; i < operations_per_thread; ++i) {
        std::string pk = "new_pk_thread" + std::to_string(t) + "_doc" + std::to_string(i);
        FilterMap filters;
        filters["status"] = static_cast<int64_t>(i % 10);
        filters["thread_id"] = static_cast<int64_t>(t);

        DocId doc_id = *store.AddDocument(pk, filters);
        if (doc_id > 0) {
          write_success++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All operations should succeed
  EXPECT_EQ(write_success.load(), num_writer_threads * operations_per_thread);
  // Reads should mostly succeed (some may fail due to concurrent modifications)
  EXPECT_GT(read_success.load(), 0);

  // Verify final size
  EXPECT_EQ(store.Size(), 100 + static_cast<size_t>(num_writer_threads * operations_per_thread));
}

/**
 * @brief Test concurrent updates to the same documents
 *
 * Multiple threads updating different fields of the same documents.
 */
TEST(DocumentStoreTest, ConcurrentUpdates) {
  DocumentStore store;

  // Add documents
  std::vector<DocId> doc_ids;
  for (int i = 0; i < 100; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["value"] = static_cast<int64_t>(0);
    doc_ids.push_back(*store.AddDocument(pk, filters));
  }

  const int num_threads = 10;
  const int updates_per_thread = 50;

  std::vector<std::thread> threads;
  std::atomic<int> update_success{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &doc_ids, &update_success, t]() {
      for (int i = 0; i < updates_per_thread; ++i) {
        DocId doc_id = doc_ids[i % doc_ids.size()];
        FilterMap filters;
        filters["thread_" + std::to_string(t)] = static_cast<int64_t>(i);

        auto updated = store.UpdateDocument(doc_id, filters);
        if (updated.has_value() && *updated) {
          update_success++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All updates should succeed
  EXPECT_EQ(update_success.load(), num_threads * updates_per_thread);

  // Verify some documents have been updated
  for (auto doc_id : doc_ids) {
    auto doc = store.GetDocument(doc_id);
    ASSERT_TRUE(doc.has_value());
    // Document should have multiple filters from different threads
    EXPECT_GE(doc->filters.size(), 1);
  }
}

/**
 * @brief Test concurrent deletes
 *
 * Multiple threads deleting different documents concurrently.
 */
TEST(DocumentStoreTest, ConcurrentDeletes) {
  DocumentStore store;

  // Add documents
  std::vector<DocId> doc_ids;
  for (int i = 0; i < 1000; ++i) {
    std::string pk = "pk" + std::to_string(i);
    doc_ids.push_back(*store.AddDocument(pk));
  }

  const int num_threads = 10;
  const int deletes_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> delete_success{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &doc_ids, &delete_success, t]() {
      for (int i = 0; i < deletes_per_thread; ++i) {
        int doc_index = t * deletes_per_thread + i;
        DocId doc_id = doc_ids[doc_index];

        bool removed = store.RemoveDocument(doc_id);
        if (removed) {
          delete_success++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All deletes should succeed
  EXPECT_EQ(delete_success.load(), num_threads * deletes_per_thread);
  EXPECT_EQ(store.Size(), 1000 - static_cast<size_t>(num_threads * deletes_per_thread));

  // Verify deleted documents are gone
  for (int i = 0; i < num_threads * deletes_per_thread; ++i) {
    auto doc = store.GetDocument(doc_ids[i]);
    EXPECT_FALSE(doc.has_value());
  }
}

/**
 * @brief Test concurrent batch operations
 *
 * Multiple threads performing batch additions concurrently.
 */
TEST(DocumentStoreTest, ConcurrentBatchOperations) {
  DocumentStore store;

  const int num_threads = 10;
  const int batch_size = 100;

  std::vector<std::thread> threads;
  std::atomic<int> total_added{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &total_added, t]() {
      std::vector<DocumentStore::DocumentItem> batch;
      for (int i = 0; i < 100; ++i) {
        std::string pk = "batch_thread" + std::to_string(t) + "_doc" + std::to_string(i);
        FilterMap filters;
        filters["batch_id"] = static_cast<int64_t>(t);
        batch.push_back({pk, filters, "", ""});
      }

      std::vector<DocId> doc_ids = *store.AddDocumentBatch(batch);
      total_added += doc_ids.size();
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All documents should be added
  EXPECT_EQ(total_added.load(), num_threads * batch_size);
  EXPECT_EQ(store.Size(), static_cast<size_t>(num_threads * batch_size));
}

/**
 * @brief Test concurrent read-write with filter queries
 *
 * Realistic scenario: reads and writes with filter-based queries.
 */
TEST(DocumentStoreTest, ConcurrentFilterOperations) {
  DocumentStore store;

  // Pre-populate
  for (int i = 0; i < 500; ++i) {
    std::string pk = "pk" + std::to_string(i);
    FilterMap filters;
    filters["category"] = static_cast<int64_t>(i % 20);
    EXPECT_TRUE(store.AddDocument(pk, filters));
  }

  const int num_threads = 20;
  const int operations_per_thread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> filter_queries{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&store, &filter_queries]() {
      for (int i = 0; i < operations_per_thread; ++i) {
        // Perform filter query
        auto results = store.FilterByValue("category", static_cast<int64_t>(i % 20));
        if (!results.empty()) {
          filter_queries++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // Most filter queries should succeed
  EXPECT_GT(filter_queries.load(), num_threads * operations_per_thread * 0.9);
}
