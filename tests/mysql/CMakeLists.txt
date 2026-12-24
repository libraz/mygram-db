# MySQL connection tests

# NullBinlogReader tests (no MySQL dependency)
add_executable(null_binlog_reader_test
  null_binlog_reader_test.cpp
)

target_link_libraries(null_binlog_reader_test
  mygramdb_utils
  GTest::gtest_main
)

gtest_discover_tests(null_binlog_reader_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# IBinlogReader::Stop() synchronous-contract tests (no MySQL dependency)
add_executable(binlog_reader_stop_contract_test
  binlog_reader_stop_contract_test.cpp
)

target_link_libraries(binlog_reader_stop_contract_test
  mygramdb_utils
  GTest::gtest_main
)

gtest_discover_tests(binlog_reader_stop_contract_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

if(USE_MYSQL AND MYSQL_FOUND)
  add_executable(ddl_schema_validator_test
    ddl_schema_validator_test.cpp
  )

  target_link_libraries(ddl_schema_validator_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(ddl_schema_validator_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  add_executable(source_requirements_test
    source_requirements_test.cpp
  )

  target_link_libraries(source_requirements_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(source_requirements_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # ENUM/SET field decoder tests
  add_executable(rows_parser_enum_set_test
    rows_parser_enum_set_test.cpp
  )

  target_link_libraries(rows_parser_enum_set_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(rows_parser_enum_set_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # DECIMAL metadata tests (wire-level, no MySQL connection required)
  add_executable(rows_parser_decimal_metadata_test
    rows_parser_decimal_metadata_test.cpp
  )

  target_link_libraries(rows_parser_decimal_metadata_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(rows_parser_decimal_metadata_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # TABLE_MAP per-column metadata tests (wire-level, no MySQL connection required)
  add_executable(table_map_metadata_test
    table_map_metadata_test.cpp
  )

  target_link_libraries(table_map_metadata_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(table_map_metadata_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Table metadata cache tests (no MySQL connection required)
  add_executable(table_metadata_test
    table_metadata_test.cpp
  )

  target_link_libraries(table_metadata_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(table_metadata_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  add_executable(mysql_connection_test
    connection_test.cpp
  )

  target_link_libraries(mysql_connection_test
    mygramdb_mysql
    GTest::gtest_main
  )

  # RESOURCE_LOCK: Prevent parallel execution to avoid MySQL connection conflicts and race conditions
  gtest_discover_tests(mysql_connection_test
    DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Binlog reader tests (split into focused files)

  add_executable(binlog_reader_core_test
    binlog_reader_core_test.cpp
  )

  target_link_libraries(binlog_reader_core_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  mygramdb_add_split_gtests(binlog_reader_core_test
    SOURCE binlog_reader_core_test.cpp
    RESOURCE_LOCK mysql_connection
    SLOW_TIMEOUT 30
    ALL_CONCURRENCY
    SLOW_TESTS
      BinlogReaderFixture.PushBlocksWhenQueueFull
      BinlogReaderFixture.PopBlocksUntilEventArrives
      BinlogReaderFixture.PopReturnsFalseWhenStopping
      BinlogReaderFixture.ShutdownUnblocksQueueOperations
  )

  # Binlog reader tests of the TABLE_MAP events it records or refuses
  add_executable(binlog_reader_table_map_test
    binlog_reader_table_map_test.cpp
  )

  target_link_libraries(binlog_reader_table_map_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_reader_table_map_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
      LABELS CONCURRENCY
  )

  # Binlog reader tests of the GTID position
  add_executable(binlog_reader_position_test
    binlog_reader_position_test.cpp
  )

  target_link_libraries(binlog_reader_position_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_reader_position_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
      LABELS CONCURRENCY
  )

  # Binlog reader tests of the failures and the DDL that stop or repeat the stream
  add_executable(binlog_reader_failure_test
    binlog_reader_failure_test.cpp
  )

  target_link_libraries(binlog_reader_failure_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  mygramdb_add_split_gtests(binlog_reader_failure_test
    SOURCE binlog_reader_failure_test.cpp
    RESOURCE_LOCK mysql_connection
    SLOW_TIMEOUT 30
    ALL_CONCURRENCY
    SLOW_TESTS
      BinlogReaderFixture.ProcessingFailureRequestsReconnectAndDropsQueuedEvents
      BinlogReaderFixture.MidTransactionFailureDoesNotAdvanceGtidToFailedTransaction
  )

  add_executable(binlog_reader_events_test
    binlog_reader_events_test.cpp
  )

  target_link_libraries(binlog_reader_events_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_reader_events_test
    DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  add_executable(binlog_reader_multitable_test
    binlog_reader_multitable_test.cpp
  )

  target_link_libraries(binlog_reader_multitable_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_reader_multitable_test
    DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Rows parser tests
  add_executable(rows_parser_test
    rows_parser_test.cpp
  )

  target_link_libraries(rows_parser_test
    mygramdb_mysql  # Includes mygramdb_storage and mygramdb_config transitively
    GTest::gtest_main
  )

  # RESOURCE_LOCK: Prevent parallel execution to avoid MySQL connection conflicts and race conditions
  gtest_discover_tests(rows_parser_test
    DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Rows parser tests of the date and time columns
  add_executable(rows_parser_temporal_test
    rows_parser_temporal_test.cpp
  )

  target_link_libraries(rows_parser_temporal_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(rows_parser_temporal_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Rows parser tests of the YEAR, BIT, floating-point and integer columns
  add_executable(rows_parser_numeric_test
    rows_parser_numeric_test.cpp
  )

  target_link_libraries(rows_parser_numeric_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(rows_parser_numeric_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Rows parser tests of the DECIMAL columns
  add_executable(rows_parser_decimal_test
    rows_parser_decimal_test.cpp
  )

  target_link_libraries(rows_parser_decimal_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(rows_parser_decimal_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Rows parser tests of the string, BLOB, GEOMETRY and VECTOR columns
  add_executable(rows_parser_string_test
    rows_parser_string_test.cpp
  )

  target_link_libraries(rows_parser_string_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(rows_parser_string_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Rows parser tests of the event header, the column bitmaps and the row image bounds
  add_executable(rows_parser_event_layout_test
    rows_parser_event_layout_test.cpp
  )

  target_link_libraries(rows_parser_event_layout_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(rows_parser_event_layout_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Floating-point canonical text (no MySQL connection required)
  add_executable(floating_point_canonical_test
    floating_point_canonical_test.cpp
  )

  target_link_libraries(floating_point_canonical_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(floating_point_canonical_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Connection validation unit tests (no MySQL connection required)
  add_executable(connection_validate_unit_test
    connection_validate_unit_test.cpp
  )

  target_link_libraries(connection_validate_unit_test
    mygramdb_mysql
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(connection_validate_unit_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Transport option unit tests (no MySQL connection required)
  add_executable(connection_transport_options_test
    connection_transport_options_test.cpp
  )

  target_link_libraries(connection_transport_options_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(connection_transport_options_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Connection recovery after a failed session setup (scripted loopback server)
  add_executable(connection_recovery_test
    connection_recovery_test.cpp
  )

  target_link_libraries(connection_recovery_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(connection_recovery_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Connection validator unit tests (no MySQL connection required)
  add_executable(connection_validator_unit_test
    connection_validator_unit_test.cpp
  )

  target_link_libraries(connection_validator_unit_test
    mygramdb_mysql
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(connection_validator_unit_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Binlog parsing tests (MySQL 8.0 compatibility)
  add_executable(binlog_parsing_test
    binlog_parsing_test.cpp
  )

  target_link_libraries(binlog_parsing_test
    mygramdb_mysql  # Includes mygramdb_storage and mygramdb_config transitively
    GTest::gtest_main
  )

  # RESOURCE_LOCK: Prevent parallel execution to avoid MySQL connection conflicts and race conditions
  gtest_discover_tests(binlog_parsing_test
    DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # QUERY event tests: DDL on a configured table, transaction boundaries, ignored statements
  add_executable(binlog_query_event_test
    binlog_query_event_test.cpp
  )

  target_link_libraries(binlog_query_event_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_query_event_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # ROWS event tests: layout offsets and the events a row image becomes
  add_executable(binlog_rows_event_test
    binlog_rows_event_test.cpp
  )

  target_link_libraries(binlog_rows_event_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_rows_event_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Binlog filter validation tests (SECURITY: Input validation)
  add_executable(binlog_filter_validation_test
    binlog_filter_validation_test.cpp
  )

  target_link_libraries(binlog_filter_validation_test
    mygramdb_server
    GTest::gtest_main
  )

  # Binlog filter evaluator tests
  add_executable(binlog_filter_evaluator_test
    binlog_filter_evaluator_test.cpp
  )

  target_link_libraries(binlog_filter_evaluator_test
    mygramdb_server
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_filter_evaluator_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # RESOURCE_LOCK: Prevent parallel execution to avoid MySQL connection conflicts
  gtest_discover_tests(binlog_filter_validation_test
    DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Binlog reader resource management tests
  add_executable(binlog_reader_resource_test
    binlog_reader_resource_test.cpp
  )

  target_link_libraries(binlog_reader_resource_test
    mygramdb_server
    GTest::gtest_main
  )

  # RESOURCE_LOCK: Prevent parallel execution to avoid MySQL connection conflicts
  gtest_discover_tests(binlog_reader_resource_test
    DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK mysql_connection
  )

  # Binlog reader resource unit tests (no MySQL connection required)
  add_executable(binlog_reader_resource_unit_test
    binlog_reader_resource_unit_test.cpp
  )

  target_link_libraries(binlog_reader_resource_unit_test
    mygramdb_server
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_reader_resource_unit_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # MariaDB event parser tests (no MySQL connection required)
  add_executable(mariadb_event_parser_test
    mariadb_event_parser_test.cpp
  )

  target_link_libraries(mariadb_event_parser_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(mariadb_event_parser_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Binlog event processor tests
  add_executable(binlog_event_processor_test
    binlog_event_processor_test.cpp
  )

  target_link_libraries(binlog_event_processor_test
    mygramdb_server
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_event_processor_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Random row events compared with a plain model of the table
  add_executable(binlog_apply_random_test
    binlog_apply_random_test.cpp
  )

  target_link_libraries(binlog_apply_random_test
    mygramdb_server
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_apply_random_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Separate binary: it replaces the global operator new
  add_executable(binlog_apply_allocation_failure_test
    binlog_apply_allocation_failure_test.cpp
  )

  target_compile_definitions(binlog_apply_allocation_failure_test PRIVATE MYGRAMDB_SYNC_TEST_HOOKS)

  target_link_libraries(binlog_apply_allocation_failure_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_apply_allocation_failure_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Replication onto a table restored from a dump with the older text normalization
  add_executable(binlog_converted_dump_test
    binlog_converted_dump_test.cpp
  )

  target_link_libraries(binlog_converted_dump_test
    mygramdb_server
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_converted_dump_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Rows parser benchmarks: decode cost of a table wider than its configuration
  add_executable(rows_parser_benchmark_test
    rows_parser_benchmark_test.cpp
  )

  target_link_libraries(rows_parser_benchmark_test
    mygramdb_mysql
    GTest::gtest_main
  )

  # Benchmarks decode multi-megabyte events repeatedly, so they need the machine
  # to themselves to produce comparable figures.
  gtest_discover_tests(rows_parser_benchmark_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES
      LABELS "LOAD"
      RUN_SERIAL TRUE
      TIMEOUT 300
  )

  # Binlog stream helpers that need no server connection
  add_executable(binlog_stream_unit_test
    binlog_stream_unit_test.cpp
  )

  target_link_libraries(binlog_stream_unit_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_stream_unit_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Fail-closed dispatch of binlog event types (no MySQL connection required)
  add_executable(binlog_event_dispatch_test
    binlog_event_dispatch_test.cpp
  )

  target_link_libraries(binlog_event_dispatch_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_event_dispatch_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # SYNC replay fence recovery class (no MySQL connection required)
  add_executable(binlog_replay_watermark_test
    binlog_replay_watermark_test.cpp
  )

  target_link_libraries(binlog_replay_watermark_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_replay_watermark_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Positions replication cannot replay from (no MySQL connection required)
  add_executable(binlog_replay_obstacles_test
    binlog_replay_obstacles_test.cpp
  )

  target_link_libraries(binlog_replay_obstacles_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_replay_obstacles_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Reader thread recovery (scripted stream, scripted loopback server)
  add_executable(binlog_reader_recovery_test
    binlog_reader_recovery_test.cpp
  )

  target_link_libraries(binlog_reader_recovery_test
    mygramdb_server
    GTest::gtest_main
    GTest::gmock
  )

  gtest_discover_tests(binlog_reader_recovery_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Start and stop of a reader whose source stops answering (scripted loopback server)
  add_executable(binlog_reader_start_test
    binlog_reader_start_test.cpp
  )

  target_link_libraries(binlog_reader_start_test
    mygramdb_server
    GTest::gtest_main
  )

  gtest_discover_tests(binlog_reader_start_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES LABELS "SLOW" TIMEOUT 120
  )

  # Column type support table (no MySQL connection required)
  add_executable(column_type_support_test
    column_type_support_test.cpp
  )

  target_link_libraries(column_type_support_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(column_type_support_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # Schema change detection in the table metadata cache (no MySQL connection required)
  add_executable(schema_change_detection_test
    schema_change_detection_test.cpp
  )

  target_link_libraries(schema_change_detection_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(schema_change_detection_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # DDL detection across multi-table statements (no MySQL connection required)
  add_executable(ddl_multi_table_statement_test
    ddl_multi_table_statement_test.cpp
  )

  target_link_libraries(ddl_multi_table_statement_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(ddl_multi_table_statement_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # DDL classification of binlog statements (no MySQL connection required)
  add_executable(ddl_classifier_test
    ddl_classifier_test.cpp
  )

  target_link_libraries(ddl_classifier_test
    mygramdb_mysql
    GTest::gtest_main
  )

  gtest_discover_tests(ddl_classifier_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

endif()
