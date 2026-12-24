/**
 * @file document_store_persistence_test.cpp
 * @brief Saving a DocumentStore and loading it back, including older versions
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdio>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include "storage/document_store.h"

using namespace mygramdb::storage;

/**
 * @test Stream error checking during LoadFromFile
 *
 * This test verifies that stream read operations during snapshot loading
 * have proper error checking to detect corrupted or truncated files.
 * ifs.good() is checked after each ifs.read().
 *
 * Note: Direct testing of stream errors requires creating corrupted files,
 * which is complex in unit tests. This test verifies basic load functionality.
 */
TEST(DocumentStoreTest, Bug36_LoadFromFileBasicValidation) {
  DocumentStore store;

  // Add documents with various filter types to exercise all read paths
  FilterMap filters1;
  filters1["status"] = static_cast<int32_t>(1);
  filters1["name"] = std::string("test document with long name");
  filters1["score"] = 95.5;
  EXPECT_TRUE(store.AddDocument("pk1", filters1).has_value());

  FilterMap filters2;
  filters2["status"] = static_cast<int64_t>(2);
  filters2["is_active"] = true;
  EXPECT_TRUE(store.AddDocument("pk2", filters2).has_value());

  // Save to file
  std::string filepath = "/tmp/bug36_test_snapshot.bin";
  auto save_result = store.SaveToFile(filepath);
  ASSERT_TRUE(save_result.has_value()) << "Save should succeed";

  // Load into a new store
  DocumentStore store2;
  auto load_result = store2.LoadFromFile(filepath);
  ASSERT_TRUE(load_result.has_value()) << "Load should succeed for valid file";

  // Verify loaded data
  EXPECT_EQ(store2.Size(), 2);
  EXPECT_TRUE(store2.GetDocId("pk1").has_value());
  EXPECT_TRUE(store2.GetDocId("pk2").has_value());

  // Verify filters are loaded correctly
  auto doc1 = store2.GetDocId("pk1");
  auto status = store2.GetFilterValue(*doc1, "status");
  ASSERT_TRUE(status.has_value());
  EXPECT_EQ(std::get<int32_t>(*status), 1);

  auto name = store2.GetFilterValue(*doc1, "name");
  ASSERT_TRUE(name.has_value());
  EXPECT_EQ(std::get<std::string>(*name), "test document with long name");

  // Clean up
  std::remove(filepath.c_str());
}

// =============================================================================
// doc_texts_ snapshot serialization tests (v2 format)
// =============================================================================

/**
 * @brief SaveToStream/LoadFromStream round-trip preserves doc_texts_
 */
TEST(DocumentStoreTest, StreamRoundTrip_PreservesDocTexts) {
  DocumentStore store;

  auto doc_id1 = *store.AddDocument("pk1", {{"status", static_cast<int32_t>(1)}});
  auto doc_id2 = *store.AddDocument("pk2", {{"status", static_cast<int32_t>(2)}});
  auto doc_id3 = *store.AddDocument("pk3");

  store.SetNormalizedText(doc_id1, "hello world");
  store.SetNormalizedText(doc_id2, "goodbye universe");
  // doc_id3: no normalized text set

  // Save to stream
  std::stringstream ss;
  auto save_result = store.SaveToStream(ss);
  ASSERT_TRUE(save_result.has_value()) << "SaveToStream should succeed";

  // Load into a new store
  DocumentStore store2;
  auto load_result = store2.LoadFromStream(ss);
  ASSERT_TRUE(load_result.has_value()) << "LoadFromStream should succeed";

  // Verify doc_texts_ are preserved
  auto text1 = store2.GetNormalizedText(doc_id1);
  ASSERT_TRUE(text1.has_value());
  EXPECT_EQ(*text1, "hello world");

  auto text2 = store2.GetNormalizedText(doc_id2);
  ASSERT_TRUE(text2.has_value());
  EXPECT_EQ(*text2, "goodbye universe");

  // doc_id3 should still have no text
  auto text3 = store2.GetNormalizedText(doc_id3);
  EXPECT_FALSE(text3.has_value());
}

/**
 * @brief SaveToFile/LoadFromFile preserves doc_texts_ (v2 format)
 *
 * SaveToFile writes v2 format which includes doc_texts_.
 * This test verifies that both documents and normalized texts are preserved.
 */
TEST(DocumentStoreTest, FileRoundTrip_PreservesDocTexts) {
  DocumentStore store;

  auto doc_id1 = *store.AddDocument("pk1");
  auto doc_id2 = *store.AddDocument("pk2");

  store.SetNormalizedText(doc_id1, "normalized text for doc1");
  store.SetNormalizedText(doc_id2, "日本語テキスト");

  std::string filepath = "/tmp/doc_texts_roundtrip_test.bin";
  auto save_result = store.SaveToFile(filepath);
  ASSERT_TRUE(save_result.has_value()) << "SaveToFile should succeed";

  DocumentStore store2;
  auto load_result = store2.LoadFromFile(filepath);
  ASSERT_TRUE(load_result.has_value()) << "LoadFromFile should succeed";

  // Documents themselves are preserved
  EXPECT_EQ(store2.Size(), 2);
  EXPECT_TRUE(store2.GetDocId("pk1").has_value());
  EXPECT_TRUE(store2.GetDocId("pk2").has_value());

  // doc_texts_ are preserved (SaveToFile uses the current format)
  auto text1 = store2.GetNormalizedText(doc_id1);
  ASSERT_TRUE(text1.has_value()) << "current file format should serialize doc_texts_";
  EXPECT_EQ(*text1, "normalized text for doc1");

  auto text2 = store2.GetNormalizedText(doc_id2);
  ASSERT_TRUE(text2.has_value()) << "current file format should serialize doc_texts_";
  EXPECT_EQ(*text2, "日本語テキスト");

  std::remove(filepath.c_str());
}

/**
 * @brief v1 snapshot backward compatibility: doc_texts_ is empty after load
 *
 * Simulates loading a v1 snapshot by creating a stream with version=1 format
 * (without doc_texts_), verifying the new code handles it gracefully.
 */
TEST(DocumentStoreTest, LoadFromStream_V1BackwardCompatibility) {
  // Create a v1 snapshot: save with a store that has doc_texts_, then
  // manually create a v1-format stream without doc_texts_
  DocumentStore store;
  auto doc_id1 = *store.AddDocument("pk1");
  store.SetNormalizedText(doc_id1, "some text");

  // Save and load the current format.
  std::stringstream current_stream;
  auto save_result = store.SaveToStream(current_stream);
  ASSERT_TRUE(save_result.has_value());

  DocumentStore current_store;
  auto load_current = current_store.LoadFromStream(current_stream);
  ASSERT_TRUE(load_current.has_value());
  EXPECT_EQ(current_store.GetNormalizedText(doc_id1), std::optional<std::string>("some text"));

  // Create a v2 stream manually: normalized text is present, original text is not.
  std::stringstream v2_stream;
  v2_stream.write("MGDS", 4);
  uint32_t v2_version = 2;
  v2_stream.write(reinterpret_cast<const char*>(&v2_version), sizeof(v2_version));
  uint32_t v2_next_id = 2;
  v2_stream.write(reinterpret_cast<const char*>(&v2_next_id), sizeof(v2_next_id));
  uint32_t v2_gtid_len = 0;
  v2_stream.write(reinterpret_cast<const char*>(&v2_gtid_len), sizeof(v2_gtid_len));
  uint64_t v2_doc_count = 1;
  v2_stream.write(reinterpret_cast<const char*>(&v2_doc_count), sizeof(v2_doc_count));
  uint32_t v2_doc_id = 1;
  v2_stream.write(reinterpret_cast<const char*>(&v2_doc_id), sizeof(v2_doc_id));
  uint32_t v2_pk_len = 3;
  v2_stream.write(reinterpret_cast<const char*>(&v2_pk_len), sizeof(v2_pk_len));
  v2_stream.write("pk1", 3);
  uint32_t v2_filter_count = 0;
  v2_stream.write(reinterpret_cast<const char*>(&v2_filter_count), sizeof(v2_filter_count));
  const std::string v2_text = "some text";
  auto v2_text_len = static_cast<uint32_t>(v2_text.size());
  v2_stream.write(reinterpret_cast<const char*>(&v2_text_len), sizeof(v2_text_len));
  v2_stream.write(v2_text.data(), static_cast<std::streamsize>(v2_text.size()));

  DocumentStore store_v2;
  auto load_v2 = store_v2.LoadFromStream(v2_stream);
  ASSERT_TRUE(load_v2.has_value());
  EXPECT_EQ(store_v2.GetNormalizedText(doc_id1), std::optional<std::string>("some text"));
  EXPECT_FALSE(store_v2.GetOriginalText(doc_id1).has_value());

  // Now create a v1-format stream manually
  // v1 format: [magic "MGDS"][version=1][next_doc_id][gtid_len=0][doc_count=1]
  //   per doc: [doc_id][pk_len][pk][filter_count=0]
  // (no doc_texts_ field)
  std::stringstream v1_stream;
  v1_stream.write("MGDS", 4);
  uint32_t v1_version = 1;
  v1_stream.write(reinterpret_cast<const char*>(&v1_version), sizeof(v1_version));
  uint32_t next_id = 2;  // next_doc_id after adding 1 doc
  v1_stream.write(reinterpret_cast<const char*>(&next_id), sizeof(next_id));
  uint32_t gtid_len = 0;
  v1_stream.write(reinterpret_cast<const char*>(&gtid_len), sizeof(gtid_len));
  uint64_t doc_count = 1;
  v1_stream.write(reinterpret_cast<const char*>(&doc_count), sizeof(doc_count));
  // Document: doc_id=1, pk="pk1", filter_count=0
  uint32_t did = 1;
  v1_stream.write(reinterpret_cast<const char*>(&did), sizeof(did));
  uint32_t pk_len = 3;
  v1_stream.write(reinterpret_cast<const char*>(&pk_len), sizeof(pk_len));
  v1_stream.write("pk1", 3);
  uint32_t filter_count = 0;
  v1_stream.write(reinterpret_cast<const char*>(&filter_count), sizeof(filter_count));

  // Load v1 stream
  DocumentStore store_v1;
  auto load_v1 = store_v1.LoadFromStream(v1_stream);
  ASSERT_TRUE(load_v1.has_value()) << "v1 snapshot should load successfully";

  // Document should exist but doc_texts_ should be empty
  EXPECT_EQ(store_v1.Size(), 1);
  EXPECT_TRUE(store_v1.GetDocId("pk1").has_value());
  auto text_v1 = store_v1.GetNormalizedText(static_cast<DocId>(1));
  EXPECT_FALSE(text_v1.has_value()) << "v1 snapshot should have no doc_texts_";
}

/**
 * @brief Interned column ids survive a save/load round trip
 *
 * The ids are private to one store, so a snapshot has to keep writing the names
 * and the loading store has to rebuild its own name table.
 */
TEST(DocumentStoreTest, InternedFilterColumnsRoundTripThroughSnapshot) {
  DocumentStore source;
  ASSERT_TRUE(
      source.AddDocument("pk1", {{"alpha", FilterValue{int64_t{1}}}, {"beta", FilterValue{std::string("x")}}}, "first")
          .has_value());
  ASSERT_TRUE(source.AddDocument("pk2", {{"beta", FilterValue{std::string("y")}}}, "second").has_value());

  std::stringstream buffer;
  ASSERT_TRUE(source.SaveToStream(buffer, "gtid-1").has_value());

  // Load into a store that already interned a different column, so the loaded
  // ids cannot accidentally reuse the pre-existing table.
  DocumentStore target;
  ASSERT_TRUE(target.AddDocument("other", {{"unrelated", FilterValue{int64_t{7}}}}, "other").has_value());
  ASSERT_TRUE(target.LoadFromStream(buffer).has_value());

  const auto doc1 = target.GetDocId("pk1");
  const auto doc2 = target.GetDocId("pk2");
  ASSERT_TRUE(doc1.has_value());
  ASSERT_TRUE(doc2.has_value());
  EXPECT_EQ(target.GetFilterValue(*doc1, "alpha"), std::optional<FilterValue>(FilterValue{int64_t{1}}));
  EXPECT_EQ(target.GetFilterValue(*doc1, "beta"), std::optional<FilterValue>(FilterValue{std::string("x")}));
  EXPECT_EQ(target.GetFilterValue(*doc2, "beta"), std::optional<FilterValue>(FilterValue{std::string("y")}));
  EXPECT_FALSE(target.GetFilterValue(*doc2, "alpha").has_value());
  EXPECT_FALSE(target.GetDocId("other").has_value()) << "loading replaces the previous contents";
}
