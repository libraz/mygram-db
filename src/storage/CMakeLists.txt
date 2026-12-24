add_library(mygramdb_storage STATIC
  document_store.cpp
  document_store_persistence.cpp
  document_store_retrieval.cpp
  dump_file_writer.cpp
  dump_format_internal.cpp
  dump_format_v1.cpp
  dump_format_v1_config.cpp
  dump_format_v1_integrity.cpp
  dump_format_v1_reader.cpp
  dump_format_v1_writer.cpp
  dump_format_v2.cpp
  dump_format_v2_integrity.cpp
  dump_format_v2_reader.cpp
  dump_format_v2_writer.cpp
  dump_text_conversion.cpp
  filter_index.cpp
  filter_index_range.cpp
  filter_index_value_key.cpp
  filter_value_conversion.cpp
)

target_include_directories(mygramdb_storage PUBLIC
  ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(mygramdb_storage PUBLIC
  spdlog::spdlog
  mygramdb_utils
  mygramdb_index
  mygramdb_config
  ${ZLIB_LIBRARIES}
)
