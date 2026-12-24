# Integration Tests
# These tests verify end-to-end functionality and component interactions

# MySQL Integration Tests
add_subdirectory(mysql)

# Server Integration Tests
add_subdirectory(server)

# Cache Integration Tests
add_subdirectory(cache)

if(UNIX)
  foreach(log_format json jsonl text)
    add_test(
      NAME DaemonModeIntegrationTest.${log_format}
      COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/scripts/daemon_mode.sh $<TARGET_FILE:mygramdb> ${log_format}
    )
    set_tests_properties(DaemonModeIntegrationTest.${log_format} PROPERTIES
      LABELS "INTEGRATION"
      RESOURCE_LOCK daemon_process
      TIMEOUT 15
    )
  endforeach()

  add_test(
    NAME RootPreventionIntegrationTest
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/scripts/root_prevention.sh $<TARGET_FILE:mygramdb>
  )
  set_tests_properties(RootPreventionIntegrationTest PROPERTIES
    LABELS "INTEGRATION"
    TIMEOUT 10
  )
endif()
