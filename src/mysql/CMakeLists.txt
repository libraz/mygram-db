# MySQL module

if(USE_MYSQL AND MYSQL_FOUND)
  add_library(mygramdb_mysql
    connection.cpp
    connection_gtid.cpp
    connection_errors.cpp
    connection_validator.cpp
    column_type_support.cpp
    ddl_classifier.cpp
    ddl_schema_validator.cpp
    binlog_stream.cpp
    binlog_reader.cpp
    binlog_reader_threads.cpp
    binlog_reader_worker.cpp
    binlog_reader_failures.cpp
    binlog_reader_utils.cpp
    binlog_replay_obstacles.cpp
    binlog_event_parser.cpp
    binlog_query_event.cpp
    binlog_event_disposition.cpp
    binlog_filter_evaluator.cpp
    required_filter_predicate.cpp
    source_requirements.cpp
    binlog_event_processor.cpp
    table_metadata.cpp
    table_schema_cache.cpp
    value_canonicalizer.cpp
    rows_parser.cpp
    rows_parser_filter.cpp
    gtid_waiter.cpp
    mysql_binlog_stream.cpp
    mariadb_binlog_stream.cpp
  )

  target_link_libraries(mygramdb_mysql
    ${MYSQL_LIBRARIES}
    mygramdb_utils
    mygramdb_config   # ddl_schema_validator calls config::SupportedFilterTypes
    mygramdb_storage  # Includes mygramdb_index transitively
    mygramdb_cache    # binlog_event_processor calls cache::CacheManager
    mybinlog::mybinlog
    spdlog
  )

  target_include_directories(mygramdb_mysql PUBLIC
    ${PROJECT_SOURCE_DIR}/src
  )
endif()
