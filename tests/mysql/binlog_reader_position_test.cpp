/**
 * @file binlog_reader_position_test.cpp
 * @brief Unit tests for the GTID position the binlog reader keeps
 */

#include <string>

#include "binlog_test_fixtures.h"

#ifdef USE_MYSQL

using namespace binlog_test;

TEST(ReplicationPositionStateTest, ReceivedAppliedAndCommittedPositionsRemainDistinct) {
  ReplicationPositionState state;
  state.ObserveReceivedGTID("ffffffff-0000-0000-0000-000000000001:41", true, false);

  EXPECT_EQ(state.received_gtid(), "ffffffff-0000-0000-0000-000000000001:41");
  EXPECT_TRUE(state.reader_transaction_open());
  EXPECT_TRUE(state.ResolveCommitGTID("").empty())
      << "A received GTID must never become committed before a mutation or explicit commit";

  state.RecordAppliedMutation("ffffffff-0000-0000-0000-000000000001:41");
  EXPECT_EQ(state.ResolveCommitGTID(""), "ffffffff-0000-0000-0000-000000000001:41");
  state.ClearPendingAppliedGTID();
  EXPECT_TRUE(state.ResolveCommitGTID("").empty());

  state.ObserveReceivedGTID("1-2-9", false, true);
  EXPECT_TRUE(state.mariadb_standalone_group_open());
  state.CloseMariaDBStandaloneGroup();
  EXPECT_FALSE(state.mariadb_standalone_group_open());
  EXPECT_EQ(state.ResolveCommitGTID("1-2-9"), "1-2-9");
}

TEST_F(BinlogReaderFixture, StreamStartClearsReceivedGtidWithoutReplacingMultiUuidPosition) {
  const std::string applied_position =
      "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50";
  reader_->SetCurrentGTID(applied_position);

  ReaderAccess::PositionState(*reader_).ObserveReceivedGTID("cccccccc-cccc-cccc-cccc-cccccccccccc:7", true, false);
  ReaderAccess::PositionState(*reader_).ResetReceived();

  EXPECT_TRUE(ReaderAccess::PositionState(*reader_).received_gtid().empty());
  EXPECT_FALSE(ReaderAccess::PositionState(*reader_).reader_transaction_open());
  EXPECT_EQ(reader_->GetCurrentGTID(), applied_position)
      << "a saved multi-source position must not become a received transaction GTID";
}

/**
 * @brief A position a source or a dump reported is used as written, so a hole below a transaction stays open.
 *
 * Taking "uuid:7" for "uuid:1-7" would skip 1 to 6 when they arrive later.
 */
TEST_F(BinlogReaderFixture, APositionWithAHoleIsUsedAsWritten) {
  const std::string source_a = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
  const std::string source_b = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
  const std::string snapshot = source_a + ":1-100," + source_b + ":7";

  reader_->SetCurrentGTID(snapshot);
  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), snapshot);
  reader_config_.start_gtid = snapshot;
  ResetReader();
  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), snapshot);

  for (int sequence = 1; sequence <= 6; ++sequence) {
    SCOPED_TRACE(sequence);
    BinlogEvent event = MakeEvent(BinlogEventType::INSERT, std::to_string(sequence), 1, "text");
    event.gtid = source_b + ":" + std::to_string(sequence);
    const auto covered = GtidPositionCovers(event.gtid, ReaderAccess::TakeResumePosition(*reader_));
    ASSERT_TRUE(covered);
    EXPECT_FALSE(*covered) << "the source would not send it";
    ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, event));
    BinlogEvent commit;
    commit.type = BinlogEventType::COMMIT;
    commit.gtid = event.gtid;
    ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit));
    EXPECT_TRUE(doc_store_.GetDocId(std::to_string(sequence)).has_value());
  }
  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), source_a + ":1-100," + source_b + ":1-7");
}

TEST_F(BinlogReaderFixture, MySqlCurrentGtidTracksAllUuids) {
  reader_->SetCurrentGTID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:51"));
  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-51");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "cccccccc-cccc-cccc-cccc-cccccccccccc:7"));
  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-51,"
            "cccccccc-cccc-cccc-cccc-cccccccccccc:7");
}

TEST_F(BinlogReaderFixture, MySqlCurrentGtidPromotesSingleGtidToSet) {
  reader_->SetCurrentGTID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:7"));

  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:7");
}

TEST_F(BinlogReaderFixture, MySqlCurrentGtidMergesTaggedGtidWithoutDroppingUuids) {
  reader_->SetCurrentGTID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "cccccccc-cccc-cccc-cccc-cccccccccccc:release_2026:7"));

  EXPECT_EQ(reader_->GetCurrentGTID(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50,"
            "cccccccc-cccc-cccc-cccc-cccccccccccc:release_2026:7");
}

TEST_F(BinlogReaderFixture, MariaDbCurrentGtidTracksAllDomains) {
  reader_->SetCurrentGTID("0-1-10,1-2-20");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "1-2-21"));
  EXPECT_EQ(reader_->GetCurrentGTID(), "0-1-10,1-2-21");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "2-3-5"));
  EXPECT_EQ(reader_->GetCurrentGTID(), "0-1-10,1-2-21,2-3-5");
}

TEST_F(BinlogReaderFixture, MariaDbCurrentGtidDoesNotRegressDomainSequence) {
  reader_->SetCurrentGTID("0-1-10,1-2-20");

  EXPECT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, "0-1-9"));

  EXPECT_EQ(reader_->GetCurrentGTID(), "0-1-10,1-2-20");
}

TEST_F(BinlogReaderFixture, InvalidGtidMergeReturnsErrorWithoutAdvancingAppliedPosition) {
  const std::string initial = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-50";
  reader_->SetCurrentGTID(initial);

  auto result = ReaderAccess::UpdateCurrentGTID(*reader_, "not-a-gtid");

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidGTID);
  EXPECT_EQ(reader_->GetCurrentGTID(), initial);
}

TEST_F(BinlogReaderFixture, DmlGtidAdvancesOnlyAtCommitBoundary) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  uint64_t initial_processed = reader_->GetProcessedEvents();

  BinlogEvent event = MakeEvent(BinlogEventType::INSERT, "51", 1, "text");
  event.gtid = "ffffffff-0000-0000-0000-000000000001:51";

  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, event));
  EXPECT_EQ(reader_->GetProcessedEvents(), initial_processed + 1);
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");

  BinlogEvent commit_event;
  commit_event.type = BinlogEventType::COMMIT;
  commit_event.gtid = "ffffffff-0000-0000-0000-000000000001:51";
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit_event));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
}

TEST_F(BinlogReaderFixture, MismatchedCommitDoesNotDiscardPendingAppliedPosition) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  BinlogEvent event = MakeEvent(BinlogEventType::INSERT, "51", 1, "text");
  event.gtid = "ffffffff-0000-0000-0000-000000000001:51";
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, event));

  BinlogEvent mismatched_commit;
  mismatched_commit.type = BinlogEventType::COMMIT;
  mismatched_commit.gtid = "ffffffff-0000-0000-0000-000000000001:52";
  EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, mismatched_commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");

  BinlogEvent matching_commit;
  matching_commit.type = BinlogEventType::COMMIT;
  matching_commit.gtid = "ffffffff-0000-0000-0000-000000000001:51";
  EXPECT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, matching_commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
}

TEST_F(BinlogReaderFixture, PendingCommitPositionIsSerializedWithExplicitPositionReset) {
  BinlogEvent event = MakeEvent(BinlogEventType::DELETE, "missing", 1, "text");
  std::atomic<bool> processing_succeeded{true};

  std::thread worker([&] {
    for (int sequence = 1; sequence <= 20; ++sequence) {
      event.gtid = "ffffffff-0000-0000-0000-000000000001:" + std::to_string(sequence);
      if (!ReaderAccess::ProcessQueuedEvent(*reader_, event)) {
        processing_succeeded.store(false, std::memory_order_release);
        return;
      }
    }
  });
  std::thread position_resetter([&] {
    for (int sequence = 1000; sequence < 1020; ++sequence) {
      reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-" + std::to_string(sequence));
    }
  });
  worker.join();
  position_resetter.join();
  ASSERT_TRUE(processing_succeeded.load(std::memory_order_acquire));

  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-2000");
  BinlogEvent commit;
  commit.type = BinlogEventType::COMMIT;
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-2000")
      << "SetCurrentGTID must atomically clear any worker-owned pending transaction";
}

TEST_F(BinlogReaderFixture, DdlGtidAdvancesImmediatelyAfterSuccess) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");

  BinlogEvent ddl_event = BinlogEvent::CreateDDL(table_config_, "TRUNCATE TABLE articles");
  ddl_event.gtid = "ffffffff-0000-0000-0000-000000000001:51";

  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, ddl_event));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
}

// ===========================================================================
// ConvertSingleGtidToRange tests
// ===========================================================================

/**
 * @brief Test ConvertSingleGtidToRange with single GTID
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeBasic) {
  // Single GTID "ffffffff-0000-0000-0000-000000000001:101" should be converted to
  // "ffffffff-0000-0000-0000-000000000001:1-101"
  std::string result = BinlogReader::ConvertSingleGtidToRange("61d5b289-bccc-11f0-b921-cabbb4ee51f6:101");
  EXPECT_EQ(result, "61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-101");
}

/**
 * @brief Test ConvertSingleGtidToRange with range GTID (no conversion)
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWithRange) {
  // Range GTID should pass through unchanged
  std::string result = BinlogReader::ConvertSingleGtidToRange("61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-100");
  EXPECT_EQ(result, "61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-100");
}

/**
 * @brief Test ConvertSingleGtidToRange with multi-UUID GTID of ranges
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWithMultiUuid) {
  // Every entry is already a range, so each passes through unchanged
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:1-100,uuid2:1-50");
  EXPECT_EQ(result, "uuid1:1-100,uuid2:1-50");
}

/**
 * @brief Test ConvertSingleGtidToRange converts each entry of a multi-UUID set
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeConvertsEveryMultiUuidEntry) {
  // Single transaction numbers become ranges entry by entry; already-range
  // entries in the same set keep their value
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:101,uuid2:1-50,uuid3:7");
  EXPECT_EQ(result, "uuid1:1-101,uuid2:1-50,uuid3:1-7");
}

/**
 * @brief Test ConvertSingleGtidToRange with empty string
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeEmpty) {
  std::string result = BinlogReader::ConvertSingleGtidToRange("");
  EXPECT_EQ(result, "");
}

/**
 * @brief Test ConvertSingleGtidToRange with transaction 1
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeTransaction1) {
  // Edge case: transaction 1 -> "ffffffff-0000-0000-0000-000000000001:1-1"
  std::string result = BinlogReader::ConvertSingleGtidToRange("00000000-0000-0000-0000-000000000001:1");
  EXPECT_EQ(result, "00000000-0000-0000-0000-000000000001:1-1");
}

/**
 * @brief Test ConvertSingleGtidToRange with multi-UUID where entries need conversion
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeMultiUuidWithSingleGno) {
  // Multi-UUID GTID where individual entries are single GNOs should be converted
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:101,uuid2:50");
  EXPECT_EQ(result, "uuid1:1-101,uuid2:1-50");
}

/**
 * @brief Test ConvertSingleGtidToRange with multi-UUID mixed entries
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeMultiUuidMixed) {
  // Mix of range and single GNO entries
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:1-100,uuid2:50");
  EXPECT_EQ(result, "uuid1:1-100,uuid2:1-50");
}

/**
 * @brief A bare tagged GTID (UUID:TAG:GNO) means "up to GNO", like an untagged one
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWidensTaggedEntries) {
  std::string result = BinlogReader::ConvertSingleGtidToRange("uuid1:101,uuid2:tag1:50");
  EXPECT_EQ(result, "uuid1:1-101,uuid2:tag1:1-50");
}

/**
 * @brief Test ConvertSingleGtidToRange with multiple intervals (no conversion)
 */
TEST(BinlogReaderTest, ConvertSingleGtidToRangeWithMultipleIntervals) {
  // Multiple intervals use colon separator - should pass through
  std::string result = BinlogReader::ConvertSingleGtidToRange("61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-3:5-7");
  EXPECT_EQ(result, "61d5b289-bccc-11f0-b921-cabbb4ee51f6:1-3:5-7");
}

#endif  // USE_MYSQL
