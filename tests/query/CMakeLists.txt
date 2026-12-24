# Query parser tests

add_executable(query_parser_test
  query_parser_test.cpp
  query_parser_highlight_test.cpp
  query_parser_fuzzy_test.cpp
  query_parser_facet_test.cpp
  query_parser_null_filter_test.cpp
  query_parser_textless_test.cpp
  query_parser_parentheses_test.cpp
  query_parser_paging_test.cpp
  query_parser_admin_test.cpp
  query_parser_sort_test.cpp
  query_parser_quoting_test.cpp
  query_parser_filter_test.cpp
)

target_link_libraries(query_parser_test
  mygramdb_query
  GTest::gtest_main
)

# Non-performance tests run normally
gtest_discover_tests(query_parser_test
  TEST_FILTER "-*Performance*"
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Performance tests: labeled SLOW (coverage instrumentation makes timing unreliable)
gtest_discover_tests(query_parser_test
  TEST_PREFIX "QueryParserPerf."
  TEST_FILTER "*Performance*"
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "SLOW"
)

# Query AST tests

add_executable(query_ast_test
  query_ast_test.cpp
)

target_link_libraries(query_ast_test
  mygramdb_query
  GTest::gtest_main
)

gtest_discover_tests(query_ast_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Substring scan tests

add_executable(substring_search_test
  substring_search_test.cpp
)

target_link_libraries(substring_search_test
  mygramdb_query
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(substring_search_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Result sorter tests

add_executable(result_sorter_test
  result_sorter_test.cpp
)

target_link_libraries(result_sorter_test
  mygramdb_query
  GTest::gtest_main
)

gtest_discover_tests(result_sorter_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Result sorter ordering guarantees

add_executable(result_sorter_ordering_test
  result_sorter_ordering_test.cpp
)

target_link_libraries(result_sorter_ordering_test
  mygramdb_query
  GTest::gtest_main
)

gtest_discover_tests(result_sorter_ordering_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# BM25 sort tests
add_executable(bm25_sort_test
  bm25_sort_test.cpp
)

target_link_libraries(bm25_sort_test
  mygramdb_query
  mygramdb_storage
  GTest::gtest_main
)

gtest_discover_tests(bm25_sort_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Synonym dictionary tests
add_executable(synonym_dictionary_test
  synonym_dictionary_test.cpp
)

target_link_libraries(synonym_dictionary_test
  mygramdb_query
  GTest::gtest_main
)

gtest_discover_tests(synonym_dictionary_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Highlighter tests
add_executable(highlighter_test
  highlighter_test.cpp
)

target_link_libraries(highlighter_test
  mygramdb_query
  GTest::gtest_main
)

gtest_discover_tests(highlighter_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Result sorter ASC/DESC test

add_executable(result_sorter_asc_desc_test
  result_sorter_asc_desc_test.cpp
)

target_link_libraries(result_sorter_asc_desc_test
  mygramdb_query
  GTest::gtest_main
)

gtest_discover_tests(result_sorter_asc_desc_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# Result sorter benchmarks: pagination cost over a wide match set
add_executable(result_sorter_benchmark_test
  result_sorter_benchmark_test.cpp
)

target_link_libraries(result_sorter_benchmark_test
  mygramdb_query
  GTest::gtest_main
)

# Benchmarks order 300K matches through both paths, so they need the machine to
# themselves to produce comparable figures.
gtest_discover_tests(result_sorter_benchmark_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "LOAD"
    RUN_SERIAL TRUE
    TIMEOUT 300
)

# Highlighter cost: snippet generation work as a document grows
add_executable(highlighter_cost_test
  highlighter_cost_test.cpp
)

target_link_libraries(highlighter_cost_test
  mygramdb_query
  GTest::gtest_main
)

# Renders multi-kilobyte documents repeatedly, so it runs on its own to keep the
# reported timings comparable.
gtest_discover_tests(highlighter_cost_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "LOAD"
    RUN_SERIAL TRUE
    TIMEOUT 300
)

# Result sorter primary-key paging
add_executable(result_sorter_pk_page_test
  result_sorter_pk_page_test.cpp
)

target_link_libraries(result_sorter_pk_page_test
  mygramdb_query
  GTest::gtest_main
)

gtest_discover_tests(result_sorter_pk_page_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)
