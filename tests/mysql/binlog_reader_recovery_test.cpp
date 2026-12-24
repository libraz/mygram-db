/**
 * @file binlog_reader_recovery_test.cpp
 * @brief Reader thread recovery driven by a scripted stream over a loopback source
 */

#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "binlog_event_builder.h"
#include "binlog_test_fixtures.h"
#include "fake_mysql_server.h"

#ifdef USE_MYSQL

#include "mysql/binlog_reader_internal.h"
#include "mysql/binlog_stream.h"
#include "mysql/mariadb_binlog_stream.h"
#include "mysql/mysql_binlog_stream.h"

using namespace binlog_test;
using mygram::utils::ErrorCode;
using mygramdb::mysql::test::BinlogEventBuilder;
using mygramdb::mysql::testing::FakeMysqlServer;

namespace {

using Session = FakeMysqlServer::Session;
using Frame = std::vector<uint8_t>;

constexpr const char* kSourceUuid = "ffffffff-0000-0000-0000-000000000001";
constexpr std::array<uint8_t, 16> kSourceUuidBytes = {0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};

std::string Gtid(const std::string& range) {
  return std::string(kSourceUuid) + ":" + range;
}

/// Delivers its frames once, then reports @p exhausted on every fetch.
class ScriptedStream final : public IBinlogStream {
 public:
  explicit ScriptedStream(BinlogFetchResult::Status exhausted, std::vector<Frame> frames = {})
      : exhausted_(exhausted), frames_(std::move(frames)) {}

  mygram::utils::Expected<void, mygram::utils::Error> SetupSession(Connection& /*conn*/) override { return {}; }

  mygram::utils::Expected<void, StreamOpenError> Open(Connection& /*conn*/, const std::string& /*gtid*/,
                                                      uint32_t /*server_id*/) override {
    opens_.fetch_add(1);
    if (open_error_.has_value()) {
      return mygram::utils::MakeUnexpected(*open_error_);
    }
    return {};
  }

  BinlogFetchResult Fetch(Connection& /*conn*/) override {
    BinlogFetchResult result;
    if (next_ < frames_.size()) {
      const Frame& frame = frames_[next_++];
      result.status = BinlogFetchResult::Status::kOK;
      result.event_data = frame.data();
      result.event_length = frame.size();
      return result;
    }
    drained_.store(true);
    result.status = exhausted_;
    result.error_message = "scripted";
    return result;
  }

  void Close(Connection& /*conn*/) override {}

  void FailToOpen(StreamOpenError error) { open_error_ = std::move(error); }

  int opens() const { return opens_.load(); }
  bool drained() const { return drained_.load(); }

 private:
  const BinlogFetchResult::Status exhausted_;
  const std::vector<Frame> frames_;
  std::optional<StreamOpenError> open_error_;
  size_t next_ = 0;
  std::atomic<int> opens_{0};
  std::atomic<bool> drained_{false};
};

Connection::Config LoopbackConfig(uint16_t port) {
  Connection::Config config;
  config.host = "127.0.0.1";
  config.port = port;
  config.user = "test";
  config.connect_timeout = 5;
  config.read_timeout = 5;
  config.write_timeout = 5;
  return config;
}

bool WaitUntil(const std::function<bool()>& condition) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!condition()) {
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  return true;
}

class BinlogReaderRecoveryTest : public BinlogReaderFixture {
 protected:
  void TearDown() override {
    StopReaderThread();
    BinlogReaderFixture::TearDown();
  }

  /// Runs the reader thread alone; nothing consumes its queue.
  ScriptedStream* StartReaderThread(std::unique_ptr<ScriptedStream> stream, uint16_t binlog_port,
                                    uint16_t metadata_port) {
    ScriptedStream* scripted = stream.get();
    ReaderAccess::BinlogStream(*reader_) = std::move(stream);
    ReaderAccess::BinlogConnection(*reader_) = std::make_unique<Connection>(LoopbackConfig(binlog_port));
    ReaderAccess::MetadataConnection(*reader_) = std::make_unique<Connection>(LoopbackConfig(metadata_port));
    ReaderAccess::ShouldStop(*reader_).store(false);
    {
      std::lock_guard<std::mutex> lock(ReaderAccess::StreamStartupMutex(*reader_));
      ReaderAccess::StartupState(*reader_) = ReaderAccess::StreamStartupState::kPending;
    }
    thread_ = std::thread([this]() { ReaderAccess::ReaderThreadFunc(*reader_); });
    return scripted;
  }

  void StopReaderThread() {
    if (thread_.joinable()) {
      ReaderAccess::ShouldStop(*reader_).store(true);
      ReaderAccess::WakeQueueWaiters(*reader_);
      thread_.join();
    }
  }

  ReaderAccess::StreamStartupState StartupState() {
    std::lock_guard<std::mutex> lock(ReaderAccess::StreamStartupMutex(*reader_));
    return ReaderAccess::StartupState(*reader_);
  }

 private:
  std::thread thread_;
};

}  // namespace

TEST_F(BinlogReaderRecoveryTest, SessionSetupOnAFailedConnectionReportsItAsDisconnected) {
  Connection connection(LoopbackConfig(1));
  connection.Close();
  ASSERT_EQ(connection.GetHandle(), nullptr);

  MySQLBinlogStream mysql_stream;
  auto mysql_setup = mysql_stream.SetupSession(connection);
  ASSERT_FALSE(mysql_setup);
  EXPECT_EQ(mysql_setup.error().code(), ErrorCode::kMySQLDisconnected);

  MariaDBBinlogStream mariadb_stream;
  auto mariadb_setup = mariadb_stream.SetupSession(connection);
  ASSERT_FALSE(mariadb_setup);
  EXPECT_EQ(mariadb_setup.error().code(), ErrorCode::kMySQLDisconnected);
}

TEST_F(BinlogReaderRecoveryTest, StreamIsNotReopenedOnASourceThatWasNotValidated) {
  FakeMysqlServer source({Session{}});
  constexpr uint16_t kClosedPort = 1;
  ScriptedStream* stream = StartReaderThread(
      std::make_unique<ScriptedStream>(BinlogFetchResult::Status::kServerGoneAway), source.port(), kClosedPort);

  // Each accepted connection is one recovery attempt that then fails on the metadata connection.
  ASSERT_TRUE(WaitUntil([&source]() { return source.accepted() >= 3; }));
  StopReaderThread();

  EXPECT_EQ(stream->opens(), 1);
}

TEST_F(BinlogReaderRecoveryTest, PreviousRunErrorIsClearedBeforeTheStreamIsReportedOpen) {
  ReaderAccess::SetLastError(*reader_, mygram::utils::MakeError(ErrorCode::kMySQLDisconnected, "previous run"));
  StartReaderThread(std::make_unique<ScriptedStream>(BinlogFetchResult::Status::kNoData), 1, 1);

  ASSERT_TRUE(WaitUntil([this]() { return StartupState() == ReaderAccess::StreamStartupState::kOpened; }));
  EXPECT_TRUE(reader_->GetLastError().empty()) << reader_->GetLastError();
}

TEST_F(BinlogReaderRecoveryTest, DdlInsideATransactionAdvancesThePositionOnlyAtItsCommit) {
  reader_config_.queue_size = 16;
  ResetReader();
  reader_->SetCurrentGTID(Gtid("1-50"));
  ReaderAccess::LegacyTableContext(*reader_).replay_watermark->snapshot_gtid = Gtid("1-60");

  auto xid = BinlogEventBuilder::BuildHeader(mybinlog::EventType::kXidEvent);
  BinlogEventBuilder::AppendLittleEndian64(xid, 7);
  BinlogEventBuilder::AppendLittleEndian32(xid, 0);
  BinlogEventBuilder::FixEventSizeWithChecksum(xid);
  std::vector<Frame> frames = {
      BinlogEventBuilder::BuildGtidEvent(kSourceUuidBytes, 51), BinlogEventBuilder::BuildQueryEvent("", "BEGIN"),
      BinlogEventBuilder::BuildQueryEvent("", "CREATE TABLE articles (id INT PRIMARY KEY) START TRANSACTION"), xid};
  for (Frame& frame : frames) {
    BinlogEventBuilder::FixChecksum(frame);
  }

  ScriptedStream* stream =
      StartReaderThread(std::make_unique<ScriptedStream>(BinlogFetchResult::Status::kNoData, std::move(frames)), 1, 1);
  ASSERT_TRUE(WaitUntil([stream]() { return stream->drained(); }));
  StopReaderThread();
  ReaderAccess::ShouldStop(*reader_).store(false);
  ASSERT_EQ(reader_->GetQueueSize(), 2U) << reader_->GetLastError();

  const auto ddl = std::move(ReaderAccess::EventQueue(*reader_).front());
  ReaderAccess::EventQueue(*reader_).pop();
  ASSERT_EQ(ddl->type, BinlogEventType::DDL);
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, *ddl)) << reader_->GetLastError();
  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-50")) << "the rows of the same transaction are still to come";

  const auto commit = std::move(ReaderAccess::EventQueue(*reader_).front());
  ReaderAccess::EventQueue(*reader_).pop();
  ASSERT_EQ(commit->type, BinlogEventType::COMMIT);
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, *commit)) << reader_->GetLastError();
  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-51"));
}

/// One RENAME swaps both configured tables; a SYNC snapshot covers the one processed first.
class BinlogReaderMultiTableDdlTest : public BinlogReaderRecoveryTest {
 protected:
  void SetUp() override {
    BinlogReaderRecoveryTest::SetUp();
    for (const char* name : {"articles", "comments"}) {
      auto context = std::make_unique<server::TableContext>();
      context->name = name;
      context->config = table_config_;
      context->config.name = name;
      context->index = std::make_unique<index::Index>();
      context->doc_store = std::make_unique<storage::DocumentStore>();
      contexts_[name] = context.get();
      owned_[name] = std::move(context);
    }
    reader_config_.queue_size = 16;
    reader_ = std::make_unique<BinlogReader>(connection_, contexts_, config::MysqlConfig{}, reader_config_);
    reader_->SetCurrentGTID(Gtid("1-50"));

    std::vector<Frame> frames = {
        BinlogEventBuilder::BuildGtidEvent(kSourceUuidBytes, 51),
        BinlogEventBuilder::BuildQueryEvent("", "RENAME TABLE articles TO tmp, comments TO articles, tmp TO comments")};
    for (Frame& frame : frames) {
      BinlogEventBuilder::FixChecksum(frame);
    }
    ScriptedStream* stream = StartReaderThread(
        std::make_unique<ScriptedStream>(BinlogFetchResult::Status::kNoData, std::move(frames)), 1, 1);
    ASSERT_TRUE(WaitUntil([stream]() { return stream->drained(); }));
    StopReaderThread();
    ReaderAccess::ShouldStop(*reader_).store(false);
    ASSERT_EQ(reader_->GetQueueSize(), 2U) << reader_->GetLastError();
    first_ = std::move(ReaderAccess::EventQueue(*reader_).front());
    ReaderAccess::EventQueue(*reader_).pop();
    second_ = std::move(ReaderAccess::EventQueue(*reader_).front());
    ReaderAccess::EventQueue(*reader_).pop();
  }

  void TearDown() override {
    BinlogReaderRecoveryTest::TearDown();
    contexts_.clear();
    owned_.clear();
  }

  std::unordered_map<std::string, server::TableContext*> contexts_;
  std::unordered_map<std::string, std::unique_ptr<server::TableContext>> owned_;
  std::unique_ptr<BinlogEvent> first_;
  std::unique_ptr<BinlogEvent> second_;
};

TEST_F(BinlogReaderMultiTableDdlTest, PositionStaysBeforeAStatementThatStopsOnItsSecondTable) {
  contexts_.at(first_->table_name)->replay_watermark->snapshot_gtid = Gtid("1-60");

  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, *first_)) << reader_->GetLastError();
  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-50")) << "the second table has not been handled yet";
  EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, *second_));
  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-50"));
  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLInvalidSchema);
}

TEST_F(BinlogReaderMultiTableDdlTest, PositionAdvancesAfterTheLastTableOfAStatement) {
  for (auto& [name, context] : contexts_) {
    context->replay_watermark->snapshot_gtid = Gtid("1-60");
  }

  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, *first_)) << reader_->GetLastError();
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, *second_)) << reader_->GetLastError();
  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-51"));
}

TEST_F(BinlogReaderMultiTableDdlTest, ADroppedOrRenamedTableBlocksEveryTableOfItsStatement) {
  EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, *first_));

  EXPECT_NE(reader_->GetLastError().find("(table " + first_->table_name + ")"), std::string::npos)
      << reader_->GetLastError();
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kDdl);
  EXPECT_EQ(reader_->ReplayObstacleForSync("comments"), ReplayObstacle::kDdl);
  EXPECT_FALSE(reader_->ReplayObstacleForSync("unrelated").has_value());
}

TEST_F(BinlogReaderMultiTableDdlTest, ATableCoveredByItsSyncStillCountsAsPartOfTheStatement) {
  contexts_.at(first_->table_name)->replay_watermark->snapshot_gtid = Gtid("1-60");
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, *first_)) << reader_->GetLastError();
  EXPECT_FALSE(ReaderAccess::ProcessQueuedEvent(*reader_, *second_));

  EXPECT_EQ(reader_->ReplayObstacleForSync(first_->table_name), ReplayObstacle::kDdl);
  EXPECT_EQ(reader_->ReplayObstacleForSync(second_->table_name), ReplayObstacle::kDdl);
}

namespace {

Frame WithChecksum(Frame frame) {
  BinlogEventBuilder::FixChecksum(frame);
  return frame;
}

Frame Query(const std::string& statement) {
  return WithChecksum(BinlogEventBuilder::BuildQueryEvent("", statement));
}

Frame GtidFrame(uint64_t gno) {
  return WithChecksum(BinlogEventBuilder::BuildGtidEvent(kSourceUuidBytes, gno));
}

/// An event of @p type with no body.
Frame EmptyEvent(mybinlog::EventType type) {
  Frame frame = BinlogEventBuilder::BuildHeader(type);
  BinlogEventBuilder::AppendLittleEndian32(frame, 0);
  BinlogEventBuilder::FixEventSizeWithChecksum(frame);
  return WithChecksum(std::move(frame));
}

}  // namespace

/// Stops the reader thread on scripted input; the position before the script is 1-50.
class BinlogReaderObstacleTest : public BinlogReaderRecoveryTest {
 protected:
  void SetUp() override {
    BinlogReaderRecoveryTest::SetUp();
    reader_config_.queue_size = 16;
    ResetAtStart();
  }

  void ResetAtStart() {
    ResetReader();
    reader_->SetCurrentGTID(Gtid("1-50"));
  }

  void RunUntilStopped(std::vector<Frame> frames,
                       BinlogFetchResult::Status exhausted = BinlogFetchResult::Status::kNoData) {
    RunUntilStopped(std::make_unique<ScriptedStream>(exhausted, std::move(frames)));
  }

  void RunUntilStopped(std::unique_ptr<ScriptedStream> stream) {
    ReaderAccess::ReplayObstacles(*reader_).BeginRun(reader_->GetCurrentGTID());
    StartReaderThread(std::move(stream), 1, 1);
    EXPECT_TRUE(WaitUntil([this]() { return ReaderAccess::ShouldStop(*reader_).load(); }))
        << "the reader did not stop by itself";
    StopReaderThread();
  }

  /// Applies what the reader queued, as the worker does before it exits.
  void DrainQueue() {
    while (reader_->GetQueueSize() != 0) {
      const auto event = std::move(ReaderAccess::EventQueue(*reader_).front());
      ReaderAccess::EventQueue(*reader_).pop();
      ReaderAccess::ProcessQueuedEvent(*reader_, *event);
    }
  }
};

TEST_F(BinlogReaderObstacleTest, UndecodableEventsBlockEveryTable) {
  const std::vector<std::pair<const char*, Frame>> stops = {
      {"XA", Query("XA START 'x'")},
      {"statement-based DML", Query("UPDATE articles SET content = 'x'")},
      {"rows replaced by DDL", Query("CREATE OR REPLACE TABLE articles (id INT PRIMARY KEY)")},
      {"unsupported event type", EmptyEvent(mybinlog::EventType::kIncidentEvent)},
  };
  for (const auto& [name, frame] : stops) {
    SCOPED_TRACE(name);
    ResetAtStart();
    RunUntilStopped({GtidFrame(51), frame});

    EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLUndecodableBinlogEvent) << reader_->GetLastError();
    EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kUndecodableEvent);
  }
}

/// TABLE_MAP of `table` (id INT NOT NULL, content TEXT) with full row metadata.
Frame ContentTableMap(uint64_t table_id, const std::string& table) {
  Frame frame = BinlogEventBuilder::BuildHeader(mybinlog::EventType::kTableMapEvent);
  BinlogEventBuilder::AppendTableId(frame, table_id);
  BinlogEventBuilder::AppendLittleEndian16(frame, 1);
  const auto append_name = [&frame](const std::string& name) {
    frame.push_back(static_cast<uint8_t>(name.size()));
    frame.insert(frame.end(), name.begin(), name.end());
  };
  append_name("testdb");
  frame.push_back(0);
  append_name(table);
  frame.push_back(0);
  const Frame columns = {2,    3, 252,  // LONG, BLOB
                         1,    2,       // metadata: the BLOB has a 2-byte length
                         0x02,          // content is nullable
                         1,    1, 0,    // SIGNEDNESS: id is signed
                         2,    1, 45,   // DEFAULT_CHARSET: utf8mb4_general_ci
                         4,    11};     // COLUMN_NAME
  frame.insert(frame.end(), columns.begin(), columns.end());
  append_name("id");
  append_name("content");
  BinlogEventBuilder::AppendLittleEndian32(frame, 0);
  BinlogEventBuilder::FixEventSizeWithChecksum(frame);
  return WithChecksum(std::move(frame));
}

Frame InsertedRow(uint64_t table_id) {
  return WithChecksum(BinlogEventBuilder::BuildWriteRowsV2(table_id, 1, 2, {}, 2, {0x03}, {0, 7, 0, 0, 0, 1, 0, 'x'}));
}

TEST_F(BinlogReaderObstacleTest, ARollbackAfterRowsOfAConfiguredTableStops) {
  for (const char* rollback : {"ROLLBACK", "ROLLBACK TO `sp`", "rollback work to savepoint sp"}) {
    SCOPED_TRACE(rollback);
    ResetAtStart();
    RunUntilStopped({GtidFrame(51), Query("BEGIN"), ContentTableMap(9, "articles"), InsertedRow(9), Query(rollback)});

    EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLUndecodableBinlogEvent) << reader_->GetLastError();
    EXPECT_NE(reader_->GetLastError().find("ROLLBACK"), std::string::npos) << reader_->GetLastError();
    EXPECT_EQ(reader_->GetQueueSize(), 1U) << "the row must have been read, or the test proves nothing";
    DrainQueue();
    EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-50"));
    EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kUndecodableEvent);
  }
}

TEST_F(BinlogReaderObstacleTest, ARollbackThatDiscardsNoConfiguredRowIsPassed) {
  auto xid = BinlogEventBuilder::BuildHeader(mybinlog::EventType::kXidEvent);
  BinlogEventBuilder::AppendLittleEndian64(xid, 7);
  BinlogEventBuilder::AppendLittleEndian32(xid, 0);
  BinlogEventBuilder::FixEventSizeWithChecksum(xid);
  const Frame commit = WithChecksum(std::move(xid));
  std::vector<Frame> frames = {// Rows of another table, rolled back in part and then as a whole.
                               GtidFrame(51), Query("BEGIN"), ContentTableMap(8, "unrelated"), InsertedRow(8),
                               Query("ROLLBACK TO `sp`"), Query("ROLLBACK"),
                               // A committed configured row must not count against the next transaction.
                               GtidFrame(52), Query("BEGIN"), ContentTableMap(9, "articles"), InsertedRow(9), commit,
                               GtidFrame(53), Query("BEGIN"), Query("ROLLBACK")};
  ScriptedStream* stream =
      StartReaderThread(std::make_unique<ScriptedStream>(BinlogFetchResult::Status::kNoData, std::move(frames)), 1, 1);
  EXPECT_TRUE(WaitUntil([stream]() { return stream->drained(); })) << reader_->GetLastError();
  StopReaderThread();

  EXPECT_TRUE(reader_->GetLastError().empty()) << reader_->GetLastError();
  DrainQueue();
  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-53"));
}

TEST_F(BinlogReaderObstacleTest, AlterThatReplacesAConfiguredColumnStopsBeforeThePositionMoves) {
  reader_->SetCurrentGTID(Gtid("1-50"));
  ScriptedStream* stream = StartReaderThread(
      std::make_unique<ScriptedStream>(
          BinlogFetchResult::Status::kNoData,
          std::vector<Frame>{GtidFrame(51),
                             Query("ALTER TABLE articles DROP COLUMN content, ADD COLUMN content TEXT")}),
      1, 1);
  ASSERT_TRUE(WaitUntil([stream]() { return stream->drained(); }));
  StopReaderThread();
  ASSERT_EQ(reader_->GetQueueSize(), 1U) << reader_->GetLastError();
  DrainQueue();

  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLInvalidSchema) << reader_->GetLastError();
  EXPECT_NE(reader_->GetLastError().find("(table articles)"), std::string::npos) << reader_->GetLastError();
  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-50"));
}

TEST_F(BinlogReaderObstacleTest, TheObstacleSurvivesARollBackThatClearsTheError) {
  RunUntilStopped({GtidFrame(51), Query("XA START 'x'")});

  reader_->SetCurrentGTID(Gtid("1-60"));  // A SYNC moved past it ...
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value());
  reader_->SetCurrentGTID(Gtid("1-50"));  // ... and was rolled back.

  EXPECT_TRUE(reader_->GetLastError().empty());
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kUndecodableEvent);
}

TEST_F(BinlogReaderObstacleTest, EventsQueuedBeforeTheStopMoveTheObstacle) {
  RunUntilStopped({GtidFrame(51), Query("CREATE TABLE unrelated (id INT)"), GtidFrame(52), Query("XA START 'x'")});
  DrainQueue();

  ASSERT_EQ(reader_->GetCurrentGTID(), Gtid("1-51"));
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kUndecodableEvent);
}

TEST_F(BinlogReaderObstacleTest, AQueuedDropAndALaterUndecodableEventAreBothRemembered) {
  RunUntilStopped({GtidFrame(51), Query("DROP TABLE articles"), GtidFrame(52), Query("XA START 'x'")});
  DrainQueue();

  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLInvalidSchema);
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kUndecodableEvent);
}

TEST_F(BinlogReaderObstacleTest, PurgedPositionsAreReportedAtOpenAndAtFetch) {
  RunUntilStopped({}, BinlogFetchResult::Status::kBinlogPurged);
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kPurged);

  ResetAtStart();
  auto stream = std::make_unique<ScriptedStream>(BinlogFetchResult::Status::kNoData);
  stream->FailToOpen({mygram::utils::MakeError(ErrorCode::kMySQLBinlogError, "gone"), true});
  RunUntilStopped(std::move(stream));
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kPurged);
}

TEST_F(BinlogReaderObstacleTest, StopsThatTheSourceCanRepairLeaveThePositionReplayable) {
  RunUntilStopped({}, BinlogFetchResult::Status::kError);
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value());

  ResetAtStart();
  auto stream = std::make_unique<ScriptedStream>(BinlogFetchResult::Status::kNoData);
  stream->FailToOpen({mygram::utils::MakeError(ErrorCode::kMySQLBinlogError, "the word purged proves nothing"), false});
  RunUntilStopped(std::move(stream));
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value());
}

TEST_F(BinlogReaderObstacleTest, AnUnreadableQueryBlocksOnlyAfterASecondRunStopsOnIt) {
  const std::vector<Frame> frames = {GtidFrame(51), EmptyEvent(mybinlog::EventType::kQueryEvent)};

  RunUntilStopped(frames);
  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLBinlogError);
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value());

  RunUntilStopped(frames);
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kRepeatLimit);
}

/// The table id would be read from beyond the frame, which only a sanitizer build reports.
TEST_F(BinlogReaderObstacleTest, ARowsEventWithoutABodyIsAParseFailure) {
  StartReaderThread(std::make_unique<ScriptedStream>(
                        BinlogFetchResult::Status::kNoData,
                        std::vector<Frame>{GtidFrame(51), EmptyEvent(mybinlog::EventType::kWriteRowsEvent)}),
                    1, 1);
  EXPECT_TRUE(WaitUntil([this]() { return !reader_->GetLastError().empty(); }));
  StopReaderThread();

  EXPECT_EQ(reader_->GetCurrentGTID(), Gtid("1-50"));
}

TEST_F(BinlogReaderObstacleTest, ARowsEventTooShortToNameItsTableAffectsEveryTable) {
  const Frame event = EmptyEvent(mybinlog::EventType::kWriteRowsEvent);
  const auto table =
      ReaderAccess::MonitoredRowsEventTable(*reader_, event.data(), mygram::constants::kBinlogEventHeaderLen);
  ReaderAccess::PublishRepeatLimit(*reader_, Gtid("1-50"), std::nullopt, table.value_or(""));

  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLBinlogError);
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value()) << "a second run may deliver it intact";
  ReaderAccess::ReplayObstacles(*reader_).BeginRun(Gtid("1-50"));
  ReaderAccess::PublishRepeatLimit(*reader_, Gtid("1-50"), std::nullopt, table.value_or(""));
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kRepeatLimit);
}

TEST_F(BinlogReaderObstacleTest, RepeatLimitKeepsAnUndecodableCause) {
  ReaderAccess::SetLastError(*reader_,
                             mygram::utils::MakeError(ErrorCode::kMySQLUndecodableBinlogEvent, "malformed GTID"));
  ReaderAccess::PublishRepeatLimit(*reader_, Gtid("1-50"), std::nullopt, "");

  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLUndecodableBinlogEvent);
  EXPECT_NE(reader_->GetLastError().find("malformed GTID"), std::string::npos);
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kUndecodableEvent);
}

TEST_F(BinlogReaderObstacleTest, RepeatLimitBlocksOnlyTheTableItsCauseNames) {
  ReaderAccess::SetLastError(
      *reader_, mygram::utils::MakeError(ErrorCode::kMySQLUndecodableBinlogEvent, "a later reader failure"));
  ReaderAccess::PublishRepeatLimit(*reader_, Gtid("1-50"), "articles", "");

  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLBinlogError) << "the worker's earlier event is the cause";
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value()) << "its own events are suppressed after a SYNC";
  EXPECT_FALSE(reader_->ReplayObstacleForSync("unrelated").has_value());

  ReaderAccess::PublishRepeatLimit(*reader_, Gtid("1-50"), std::nullopt, "comments");
  EXPECT_EQ(reader_->GetLastErrorCode(), ErrorCode::kMySQLBinlogError);
  EXPECT_EQ(reader_->ReplayObstacleForSync("articles"), ReplayObstacle::kRepeatLimit) << "two tables are affected now";
}

TEST_F(BinlogReaderObstacleTest, ApplyingPastTheObstacleOrFinishingASyncForgetsIt) {
  RunUntilStopped({GtidFrame(51), Query("XA START 'x'")});
  ReaderAccess::ReplayObstacles(*reader_).BeginRun(Gtid("1-50"));
  ASSERT_TRUE(ReaderAccess::UpdateCurrentGTID(*reader_, Gtid("51")));
  reader_->SetCurrentGTID(Gtid("1-50"));
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value());

  RunUntilStopped({GtidFrame(51), Query("XA START 'x'")});
  ASSERT_TRUE(reader_->ReplayObstacleForSync("articles").has_value());
  ReaderAccess::ReplayObstacles(*reader_).BeginRun(Gtid("1-60"));
  reader_->ForgetReplayObstacles();
  EXPECT_FALSE(reader_->ReplayObstacleForSync("articles").has_value());
}

/// The bindings name every field, so adding one to the struct fails to compile here.
TEST_F(BinlogReaderRecoveryTest, ReaderConnectionsKeepEveryConfiguredSetting) {
  Connection::Config source{"db.example", 3307, "user", "secret", "app", 1,    2, 3,
                            120,          true, "ca",   "cert",   "key", false};

  const Connection::Config copy = internal::MakeSubConfig(source);
  const auto& [host, port, user, password, database, connect_timeout, read_timeout, write_timeout, session_timeout,
               ssl_enable, ssl_ca, ssl_cert, ssl_key, ssl_verify] = copy;
  EXPECT_EQ(host, "db.example");
  EXPECT_EQ(port, 3307);
  EXPECT_EQ(user, "user");
  EXPECT_EQ(password, "secret");
  EXPECT_EQ(database, "app");
  EXPECT_EQ(connect_timeout, 1U);
  EXPECT_EQ(read_timeout, 2U);
  EXPECT_EQ(write_timeout, 3U);
  EXPECT_EQ(session_timeout, 120U);
  EXPECT_TRUE(ssl_enable);
  EXPECT_EQ(ssl_ca, "ca");
  EXPECT_EQ(ssl_cert, "cert");
  EXPECT_EQ(ssl_key, "key");
  EXPECT_FALSE(ssl_verify);

  EXPECT_EQ(internal::MakeSubConfig(source, 9).read_timeout, 9U);
}

#endif  // USE_MYSQL
