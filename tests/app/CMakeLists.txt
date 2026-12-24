# ConfigurationManager tests
add_executable(configuration_manager_test configuration_manager_test.cpp)
target_link_libraries(configuration_manager_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(configuration_manager_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Startup exit status tests
add_executable(exit_status_test exit_status_test.cpp)
target_link_libraries(exit_status_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(exit_status_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Own binary: replaces the global operator new
add_executable(application_allocation_failure_test application_allocation_failure_test.cpp)
target_link_libraries(application_allocation_failure_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(application_allocation_failure_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Descriptor table growth at startup
add_executable(descriptor_table_test descriptor_table_test.cpp)
target_link_libraries(descriptor_table_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(descriptor_table_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Replication start positions follow MySQL's GTID grammar.
# StartupLoader tests: the loader has tables only in MySQL builds, and its retry set is MySQL's.
if(USE_MYSQL AND MYSQL_FOUND)
  add_executable(replication_start_position_test replication_start_position_test.cpp)
  target_link_libraries(replication_start_position_test
      PRIVATE
      mygramdb_app
      GTest::gtest_main
  )

  gtest_discover_tests(replication_start_position_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  add_executable(startup_loader_test startup_loader_test.cpp)
  target_link_libraries(startup_loader_test
      PRIVATE
      mygramdb_app
      GTest::gtest_main
  )

  gtest_discover_tests(startup_loader_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )
endif()

# CommandLineParser tests
add_executable(command_line_parser_test command_line_parser_test.cpp)
target_link_libraries(command_line_parser_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(command_line_parser_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Application tests (dump directory validation)
add_executable(application_test application_test.cpp)
target_link_libraries(application_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(application_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Format of every line a server run logs
add_executable(application_log_format_test application_log_format_test.cpp)
target_link_libraries(application_log_format_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(application_log_format_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Which file the startup dump restore opens
add_executable(startup_dump_test startup_dump_test.cpp)
target_link_libraries(startup_dump_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(startup_dump_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Order of the startup dump restore against replication and readiness
add_executable(startup_restore_test startup_restore_test.cpp)
target_link_libraries(startup_restore_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(startup_restore_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Outcome of the replication catch-up after a startup dump restore
if(USE_MYSQL AND MYSQL_FOUND)
  add_executable(startup_catchup_test startup_catchup_test.cpp)
  target_link_libraries(startup_catchup_test
      PRIVATE
      mygramdb_app
      GTest::gtest_main
  )

  gtest_discover_tests(startup_catchup_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
  )

  # A shutdown request while startup waits for the source
  add_executable(startup_shutdown_test startup_shutdown_test.cpp)
  target_link_libraries(startup_shutdown_test
      PRIVATE
      mygramdb_app
      GTest::gtest_main
  )

  # RESOURCE_LOCK: one case listens on a loopback port
  gtest_discover_tests(startup_shutdown_test
    DISCOVERY_MODE POST_BUILD
    DISCOVERY_TIMEOUT 30
    PROPERTIES RESOURCE_LOCK server_port
  )
endif()

# SignalManager tests (SIGUSR1 log rotation)
add_executable(signal_manager_test signal_manager_test.cpp)
target_link_libraries(signal_manager_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

gtest_discover_tests(signal_manager_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Cross-protocol server wiring tests (shared rate limiter, thread pool metrics)
add_executable(server_wiring_test server_wiring_test.cpp)
target_link_libraries(server_wiring_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

# RESOURCE_LOCK: binds loopback TCP and HTTP ports
gtest_discover_tests(server_wiring_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK server_port
)

# Surface snapshot test (golden file pinning the static external surface)
add_executable(surface_snapshot_test surface_snapshot_test.cpp)
target_link_libraries(surface_snapshot_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

target_compile_definitions(surface_snapshot_test
    PRIVATE
    MYGRAMDB_SPEC_DIR="${CMAKE_SOURCE_DIR}/spec"
)

# RESOURCE_LOCK: the command rows are checked against a running TCP server's dispatcher
gtest_discover_tests(surface_snapshot_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK server_port
)

# ServerOrchestrator teardown after a timed-out shutdown (waits out the 30 s TCP drain)
add_executable(server_orchestrator_test server_orchestrator_test.cpp)
target_link_libraries(server_orchestrator_test
    PRIVATE
    mygramdb_app
    GTest::gtest_main
)

# RESOURCE_LOCK: binds loopback TCP and HTTP ports
gtest_discover_tests(server_orchestrator_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "SLOW"
    RESOURCE_LOCK server_port
    TIMEOUT 120
)
