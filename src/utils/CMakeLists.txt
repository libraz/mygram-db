add_library(mygramdb_utils STATIC
  atomic_file_writer.cpp
  edit_distance.cpp
  string_utils.cpp
  ngram_sets.cpp
  network_utils.cpp
  memory_utils.cpp
  daemon_utils.cpp
  datetime_converter.cpp
  safe_path.cpp
  sql_utils.cpp
  periodic_worker.cpp
  roaring_staged_edit.cpp
  log_manager.cpp
  writer_turn_mutex.cpp
)

# PIC is required because this static library is linked into the shared
# client library (libmygramclient.so).
set_target_properties(mygramdb_utils PROPERTIES
  POSITION_INDEPENDENT_CODE ON
)

target_include_directories(mygramdb_utils PUBLIC
  ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(mygramdb_utils PUBLIC
  spdlog::spdlog
  roaring
  ${ZLIB_LIBRARIES}
)

target_include_directories(mygramdb_utils SYSTEM PUBLIC
  ${ZLIB_INCLUDE_DIRS}
)

# Link ICU if available
if(USE_ICU AND ICU_FOUND)
  target_link_libraries(mygramdb_utils PUBLIC ${ICU_LIBRARIES})
  if(ICU_INCLUDE_DIRS)
    target_include_directories(mygramdb_utils SYSTEM PUBLIC ${ICU_INCLUDE_DIRS})
  endif()
endif()
