# Storage tests

add_executable(document_store_test
  document_store_test.cpp
)

target_link_libraries(document_store_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(document_store_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# DocumentStore concurrent tests
add_executable(document_store_concurrent_test
  document_store_concurrent_test.cpp
)

target_link_libraries(document_store_concurrent_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(document_store_concurrent_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "CONCURRENCY"
    RESOURCE_LOCK storage_io
)

# DocumentStore stress tests (marked as SLOW for CI)
add_executable(document_store_stress_test
  document_store_stress_test.cpp
)

target_link_libraries(document_store_stress_test
  mygramdb_storage
  GTest::gtest_main
)

# Note: Stress tests are designed to detect concurrency bugs like use-after-free
# through high memory pressure. They are excluded from regular CI runs.
gtest_discover_tests(document_store_stress_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "SLOW\\;CONCURRENCY"
    RESOURCE_LOCK storage_io
    TIMEOUT 60
)

# Stored texts of DocumentStore
add_executable(document_store_text_test
  document_store_text_test.cpp
)

target_link_libraries(document_store_text_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(document_store_text_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Batch operations of DocumentStore
add_executable(document_store_batch_test
  document_store_batch_test.cpp
)

target_link_libraries(document_store_batch_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(document_store_batch_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# DocumentStore saved and loaded back
add_executable(document_store_persistence_test
  document_store_persistence_test.cpp
)

target_link_libraries(document_store_persistence_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(document_store_persistence_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# DocumentStore serialization tests
add_executable(document_store_serialization_test
  document_store_serialization_test.cpp
)

target_link_libraries(document_store_serialization_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(document_store_serialization_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# DocumentStore DocID overflow detection tests
add_executable(document_store_docid_overflow_test
  document_store_docid_overflow_test.cpp
)

target_link_libraries(document_store_docid_overflow_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(document_store_docid_overflow_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Dump commands tests (DUMP SAVE/LOAD/VERIFY/INFO)
add_executable(dump_commands_test
  dump_commands_test.cpp
)

target_link_libraries(dump_commands_test
  mygramdb_storage  # Includes mygramdb_index transitively
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_commands_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# Dump security tests (TOCTOU protection, symlink attacks)
add_executable(dump_security_test
  dump_security_test.cpp
)

target_link_libraries(dump_security_test
  mygramdb_storage  # Includes mygramdb_config transitively
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_security_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# Endian serialization tests
add_executable(endian_serialization_test
  endian_serialization_test.cpp
)

target_include_directories(endian_serialization_test PRIVATE
  ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(endian_serialization_test
  GTest::gtest_main
)

gtest_discover_tests(endian_serialization_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Atomic write tests
add_executable(atomic_write_test
  atomic_write_test.cpp
)

target_link_libraries(atomic_write_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(atomic_write_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# Dump string length limits tests (OOM prevention)
add_executable(dump_string_limits_test
  dump_string_limits_test.cpp
)

target_link_libraries(dump_string_limits_test
  mygramdb_storage  # Includes mygramdb_config transitively
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_string_limits_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# Dump format V1 tests (header serialization)
add_executable(dump_format_v1_test
  dump_format_v1_test.cpp
)

target_link_libraries(dump_format_v1_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_format_v1_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# Dump format V1 files read through the V2 entry points
add_executable(dump_format_v1_dispatch_test
  dump_format_v1_dispatch_test.cpp
)

target_link_libraries(dump_format_v1_dispatch_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_format_v1_dispatch_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# Dump text normalization conversion tests
add_executable(dump_text_conversion_test
  dump_text_conversion_test.cpp
)

target_link_libraries(dump_text_conversion_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(dump_text_conversion_test
  TEST_FILTER "-*.CancelledDuringTheFirstBatch*"
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

gtest_discover_tests(dump_text_conversion_test
  TEST_FILTER "*.CancelledDuringTheFirstBatch*"
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES LABELS "SLOW"
)

# Dump restore cancellation tests
add_executable(dump_restore_cancellation_test
  dump_restore_cancellation_test.cpp
)

target_link_libraries(dump_restore_cancellation_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(dump_restore_cancellation_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Dump format V2 tests (section envelope format)
add_executable(dump_format_v2_test
  dump_format_v2_test.cpp
)

target_link_libraries(dump_format_v2_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_format_v2_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# Limits on section lengths and restore memory in dump format V2
add_executable(dump_format_v2_limits_test
  dump_format_v2_limits_test.cpp
)

target_link_libraries(dump_format_v2_limits_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_format_v2_limits_test
  TEST_FILTER "-*.LargeRestore*"
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

gtest_discover_tests(dump_format_v2_limits_test
  TEST_FILTER "*.LargeRestore*"
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "SLOW"
    RESOURCE_LOCK storage_io
)

# Integrity checks and dump info of dump format V2
add_executable(dump_format_v2_integrity_test
  dump_format_v2_integrity_test.cpp
)

target_link_libraries(dump_format_v2_integrity_test
  mygramdb_storage
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid file I/O conflicts
gtest_discover_tests(dump_format_v2_integrity_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK storage_io
)

# DocumentStore retrieval tests
add_executable(document_store_retrieval_test
  document_store_retrieval_test.cpp
)

target_link_libraries(document_store_retrieval_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(document_store_retrieval_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# FilterIndex tests
add_executable(filter_index_test
  filter_index_test.cpp
)

target_link_libraries(filter_index_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_add_tests(
  TARGET filter_index_test
  SOURCES filter_index_test.cpp
  TEST_LIST filter_index_tests
)
list(FIND filter_index_tests "FilterIndexTest.ConcurrentReadWriteSafety"
  filter_index_concurrency_test_index)
if(filter_index_concurrency_test_index EQUAL -1)
  message(FATAL_ERROR
    "filter_index_test: exact CONCURRENCY test not found: FilterIndexTest.ConcurrentReadWriteSafety")
endif()
set_tests_properties(FilterIndexTest.ConcurrentReadWriteSafety
  PROPERTIES
    LABELS "CONCURRENCY"
    RESOURCE_LOCK index_concurrent_lock
)

# FilterIndex facet API tests
add_executable(filter_index_facet_test
  filter_index_facet_test.cpp
)

target_link_libraries(filter_index_facet_test
  mygramdb_storage
  mygramdb_server
  GTest::gtest_main
)

gtest_discover_tests(filter_index_facet_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# FilterIndex behaviour when a bitmap allocation fails.
# Installs a process-wide CRoaring memory hook, so it needs its own binary.
add_executable(filter_index_allocation_failure_test
  filter_index_allocation_failure_test.cpp
)

target_link_libraries(filter_index_allocation_failure_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(filter_index_allocation_failure_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Growth of the live index and document tables when memory runs out.
# Replaces the global allocator, so it needs its own binary.
add_executable(live_table_growth_failure_test
  live_table_growth_failure_test.cpp
)

target_link_libraries(live_table_growth_failure_test
  mygramdb_storage
  mygramdb_index
  GTest::gtest_main
)

gtest_discover_tests(live_table_growth_failure_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Dump save/load integration test (MySQL only)
if(USE_MYSQL AND MYSQL_FOUND)
  add_executable(dump_save_load_test
    dump_save_load_test.cpp
  )

  target_link_libraries(dump_save_load_test
    mygramdb_cache   # Includes mygramdb_query, mygramdb_storage, mygramdb_index, mygramdb_config transitively
    mygramdb_mysql   # Needed for mysql::Connection
    mygramdb_loader  # Needed for InitialLoader
    GTest::gtest_main
  )

  target_include_directories(dump_save_load_test PRIVATE
    ${CMAKE_SOURCE_DIR}/tests/mysql
  )

  gtest_discover_tests(dump_save_load_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES
      LABELS "MYSQL_INTEGRATION"
      RESOURCE_LOCK mysql_connection
  )
endif()

# Document store benchmarks: comparative cost of the whole-candidate-set paths
add_executable(document_store_benchmark_test
  document_store_benchmark_test.cpp
)

target_link_libraries(document_store_benchmark_test
  mygramdb_storage
  GTest::gtest_main
)

# Benchmarks build stores of 100K+ documents and compare a production path
# against a baseline in the same process, so they need the machine to
# themselves to produce comparable figures.
gtest_discover_tests(document_store_benchmark_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "LOAD"
    RUN_SERIAL TRUE
    TIMEOUT 300
)

# Restore materialization ratio measurement
add_executable(restore_materialization_test
  restore_materialization_test.cpp
)

target_link_libraries(restore_materialization_test
  mygramdb_storage
  GTest::gtest_main
)

# Builds tens of thousands of documents and full n-gram indexes per shape, so
# it needs the machine to itself to produce comparable figures.
gtest_discover_tests(restore_materialization_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "LOAD"
    RUN_SERIAL TRUE
    TIMEOUT 300
)

# FilterIndex ordered access: range and NULL bitmaps per comparison class
add_executable(filter_index_ordered_test
  filter_index_ordered_test.cpp
)

target_link_libraries(filter_index_ordered_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(filter_index_ordered_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# DocumentStore live-document set and primary-key order exceptions
add_executable(document_store_pk_order_test
  document_store_pk_order_test.cpp
)

target_link_libraries(document_store_pk_order_test
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(document_store_pk_order_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)
