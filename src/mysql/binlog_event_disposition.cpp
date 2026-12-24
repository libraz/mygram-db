/**
 * @file binlog_event_disposition.cpp
 * @brief What the reader does with each binlog event type, and the advice for the ones it cannot replay
 */

#include "mysql/binlog_event_parser.h"

#ifdef USE_MYSQL

#include <string>
#include <string_view>

#include "mybinlog/disposition.h"

namespace mygramdb::mysql {

ReaderEventDisposition ClassifyReaderEvent(uint8_t type_code, uint16_t flags) {
  // MariaDB numbers its own types from 160; every other type is classified as MySQL writes it.
  constexpr auto kFirstMariaDbType = static_cast<uint8_t>(mybinlog::EventType::kMariaDBAnnotateRowsEvent);
  const ServerFlavor flavor = type_code >= kFirstMariaDbType ? ServerFlavor::kMariaDB : ServerFlavor::kMySQL;
  switch (mybinlog::ClassifyEvent(type_code, flags, flavor).disposition) {
    case mybinlog::Disposition::kTableMap:
    case mybinlog::Disposition::kGtid:
    case mybinlog::Disposition::kTransactionBoundary:
    case mybinlog::Disposition::kQuery:
      return ReaderEventDisposition::kDecodeAndApply;
    case mybinlog::Disposition::kRows:
      // PARTIAL_UPDATE_ROWS carries JSON diffs the row decoder does not apply.
      return type_code == static_cast<uint8_t>(mybinlog::EventType::kPartialUpdateRowsEvent)
                 ? ReaderEventDisposition::kFailClosed
                 : ReaderEventDisposition::kDecodeAndApply;
    case mybinlog::Disposition::kFraming:
    case mybinlog::Disposition::kDataNeutral:
      return ReaderEventDisposition::kDataNeutral;
    case mybinlog::Disposition::kCompressed:
    case mybinlog::Disposition::kFailClosed:
      return ReaderEventDisposition::kFailClosed;
  }
  return ReaderEventDisposition::kFailClosed;
}

std::string DescribeEventType(uint8_t type_code) {
  const std::string_view name = mybinlog::EventTypeName(type_code);
  if (name == "UNKNOWN") {
    return "event type " + std::to_string(static_cast<unsigned>(type_code));
  }
  return std::string(name);
}

std::string UnreplayableEventRemediation(uint8_t type_code) {
  std::string reason;
  switch (static_cast<mybinlog::EventType>(type_code)) {
    case mybinlog::EventType::kTransactionPayloadEvent:
      reason =
          "Received TRANSACTION_PAYLOAD_EVENT: binlog_transaction_compression was enabled on the server after "
          "initial validation. Compressed events cannot be decoded. Disable compression with: SET GLOBAL "
          "binlog_transaction_compression=OFF";
      break;
    case mybinlog::EventType::kPartialUpdateRowsEvent:
      reason =
          "Received PARTIAL_UPDATE_ROWS_EVENT: binlog_row_value_options=PARTIAL_JSON was enabled on the server after "
          "initial validation. Partial JSON updates cannot be decoded. Disable with: SET GLOBAL "
          "binlog_row_value_options=''";
      break;
    case mybinlog::EventType::kXaPrepareLogEvent:
      reason =
          "Received XA_PREPARE_LOG_EVENT. XA transactions are unsupported because prepared rows cannot be published "
          "before a later XA COMMIT or discarded on XA ROLLBACK";
      break;
    case mybinlog::EventType::kMariaDBQueryCompressedEvent:
    case mybinlog::EventType::kMariaDBWriteRowsCompressedEventV1:
    case mybinlog::EventType::kMariaDBUpdateRowsCompressedEventV1:
    case mybinlog::EventType::kMariaDBDeleteRowsCompressedEventV1:
    case mybinlog::EventType::kMariaDBWriteRowsCompressedEvent:
    case mybinlog::EventType::kMariaDBUpdateRowsCompressedEvent:
    case mybinlog::EventType::kMariaDBDeleteRowsCompressedEvent:
      reason =
          "Received a MariaDB compressed binlog event while log_bin_compress is enabled. Compressed events cannot be "
          "decoded. Disable compression with: SET GLOBAL log_bin_compress=OFF";
      break;
    case mybinlog::EventType::kAnonymousGtidLogEvent:
      reason =
          "Received ANONYMOUS_GTID_LOG_EVENT: the source committed a transaction without a GTID, so gtid_mode is no "
          "longer ON. The transaction has no position to record, and applying its rows would attribute them to the "
          "previous transaction's GTID. Set gtid_mode=ON on the source";
      break;
    case mybinlog::EventType::kIncidentEvent:
      reason =
          "Received INCIDENT_EVENT: the source declared that it lost events, so the binlog contains a gap. The "
          "transactions inside the gap were never written and cannot be replayed from any position";
      break;
    case mybinlog::EventType::kExecuteLoadQueryEvent:
      reason =
          "Received EXECUTE_LOAD_QUERY_EVENT: a statement-based LOAD DATA INFILE. Its rows are never materialized by "
          "the row decoder, so accepting it would leave the index missing every loaded row";
      break;
    case mybinlog::EventType::kStartEventV3:
      reason =
          "Received START_EVENT_V3: the stream uses the binlog format of a server older than MySQL 5.0, which this "
          "build cannot decode";
      break;
    case mybinlog::EventType::kUnknown:
    case mybinlog::EventType::kSlaveEvent:
    case mybinlog::EventType::kEnumEndEvent:
      reason = std::string("Received ") + mybinlog::EventTypeName(type_code) +
               ", which no supported server writes to a binlog. The stream does not match the binlog protocol this "
               "build decodes";
      break;
    default:
      reason = "Received " + DescribeEventType(type_code) +
               ", whose payload this build cannot decode. Accepting it would advance the replication position past "
               "data that was never applied";
      break;
  }
  return reason + kUnreplayableEventRecovery;
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
