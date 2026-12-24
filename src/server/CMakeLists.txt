add_library(mygramdb_server STATIC
  tcp_server.cpp
  http_server.cpp
  http_query_request.cpp
  http_query_handlers.cpp
  http_operational_handlers.cpp
  search_pipeline.cpp
  search_ordering.cpp
  search_execution.cpp
  search_boolean_ast.cpp
  search_terms.cpp
  search_filters.cpp
  thread_pool.cpp
  server_stats.cpp
  server_lifecycle_manager.cpp
  response_formatter.cpp
  info_formatter.cpp
  prometheus_formatter.cpp
  readiness.cpp
  statistics_service.cpp
  table_catalog.cpp
  connection_acceptor.cpp
  request_dispatcher.cpp
  snapshot_scheduler.cpp
  reactor_connection.cpp
  io_reactor.cpp
  operation_coordinator.cpp
  replication_pause_guard.cpp
  reactor/event_multiplexer.cpp
  reactor/epoll_multiplexer.cpp
  reactor/kqueue_multiplexer.cpp
  sync_operation_manager.cpp
  sync_snapshot_job.cpp
  rate_limiter.cpp
  socket_utils.cpp
  handlers/command_handler.cpp
  handlers/search_handler.cpp
  handlers/facet_handler.cpp
  handlers/document_handler.cpp
  handlers/dump_handler.cpp
  handlers/admin_handler.cpp
  handlers/replication_handler.cpp
  handlers/debug_handler.cpp
  handlers/cache_handler.cpp
  handlers/sync_handler.cpp
  handlers/variable_handler.cpp
)

target_include_directories(mygramdb_server PUBLIC
  ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(mygramdb_server PUBLIC
  mygramdb_config     # Configuration and schema help
  mygramdb_runtime_config
  mygramdb_cache      # Includes mygramdb_query transitively
  httplib::httplib
  nlohmann_json::nlohmann_json
  Threads::Threads
)

if(USE_MYSQL AND MYSQL_FOUND)
  target_link_libraries(mygramdb_server PUBLIC mygramdb_mysql mygramdb_loader)
endif()
