# Application layer library

add_library(mygramdb_app STATIC
  application.cpp
  command_line_parser.cpp
  configuration_manager.cpp
  exit_status.cpp
  server_orchestrator.cpp
  startup_loader.cpp
  startup_restore.cpp
  signal_manager.cpp
  surface_descriptor.cpp
)

target_include_directories(mygramdb_app PUBLIC
  ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(mygramdb_app PUBLIC
  mygramdb_config
  mygramdb_server
  mygramdb_storage
  mygramdb_utils
  spdlog::spdlog
)

# Link MySQL and loader libraries if enabled
if(USE_MYSQL)
  target_link_libraries(mygramdb_app PUBLIC
    mygramdb_mysql
    mygramdb_loader
  )
  target_sources(mygramdb_app PRIVATE source_interrupter.cpp)
endif()
