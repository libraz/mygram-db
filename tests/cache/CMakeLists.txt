# Cache module tests

# MD5 test
add_executable(md5_test
  md5_test.cpp
)

target_link_libraries(md5_test PRIVATE
  mygramdb_cache_key
  GTest::gtest_main
)

gtest_discover_tests(md5_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# CacheKey test
add_executable(cache_key_test
  cache_key_test.cpp
)

target_link_libraries(cache_key_test PRIVATE
  mygramdb_cache_key
  GTest::gtest_main
)

gtest_discover_tests(cache_key_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# QueryNormalizer test
add_executable(query_normalizer_test
  query_normalizer_test.cpp
)

target_link_libraries(query_normalizer_test PRIVATE
  mygramdb_cache  # Includes mygramdb_query transitively
  GTest::gtest_main
)

gtest_discover_tests(query_normalizer_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# ResultCompressor test
add_executable(result_compressor_test
  result_compressor_test.cpp
)

target_link_libraries(result_compressor_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

gtest_discover_tests(result_compressor_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# InvalidationManager test
add_executable(invalidation_manager_test
  invalidation_manager_test.cpp
)

target_link_libraries(invalidation_manager_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid invalidation manager state conflicts
gtest_discover_tests(invalidation_manager_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK cache_state
)

# Invalidation compared with a full comparison of both texts
add_executable(invalidation_equivalence_test
  invalidation_equivalence_test.cpp
)

target_link_libraries(invalidation_equivalence_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

gtest_discover_tests(invalidation_equivalence_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# QueryCache test
add_executable(query_cache_test
  query_cache_test.cpp
)

target_link_libraries(query_cache_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid cache state conflicts
gtest_discover_tests(query_cache_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK cache_state
)

# Entry time to live
add_executable(query_cache_ttl_test
  query_cache_ttl_test.cpp
)

target_link_libraries(query_cache_ttl_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

mygramdb_add_split_gtests(query_cache_ttl_test
  SOURCE query_cache_ttl_test.cpp
  RESOURCE_LOCK cache_state
  SLOW_TIMEOUT 30
  SLOW_TESTS
    QueryCacheTest.TTLBasicExpiration
    QueryCacheTest.TTLDisabled
    QueryCacheTest.TTLRuntimeUpdate
    QueryCacheTest.TTLWithMetadataLookup
    QueryCacheTest.TTLMultipleEntriesExpiration
    QueryCacheTest.TTLExpiredEntryCleanedUp
    QueryCacheTest.TTLExpiredEntryNotReturned
    QueryCacheTest.TTLExpiredEntryRemovalUpdatesStatsImmediately
    QueryCacheTest.TTLExpiredMemoryReclaimed
    QueryCacheTest.TTLExpirationStats
    QueryCacheTest.M4_TTLExpirationCountedAtLookupTime
    QueryCacheTest.M4_TTLExpirationCountedAtLookupWithMetadataTime
    QueryCacheTest.M4_TTLExpirationNoDoubleCounting
    QueryCacheTest.TTLExpirationCountedOnceWhenPendingSetIsFull
    QueryCacheTest.TTLExpiredIncrementsTTLExpiredCounter
    QueryCacheTest.TTLExpiredWithMetadataIncrementsTTLExpiredCounter
)

# Eviction, its callback and the LRU refresh
add_executable(query_cache_eviction_test
  query_cache_eviction_test.cpp
)

target_link_libraries(query_cache_eviction_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

mygramdb_add_split_gtests(query_cache_eviction_test
  SOURCE query_cache_eviction_test.cpp
  RESOURCE_LOCK cache_state
  SLOW_TIMEOUT 30
  CONCURRENCY_TESTS
    QueryCacheTest.LRUEviction
    QueryCacheTest.Bug0070_ApproximateLRUStillEvictsOldEntries
    QueryCacheTest.Bug0070_AccessCountIncrement
    QueryCacheTest.RefreshLRUStatsAlwaysUpdated
    QueryCacheTest.EvictionCallbackFiresWithoutHoldingCacheLock
    QueryCacheTest.StaleLruCounterStartsAtZeroAndStaysZeroUnderNormalOps
    QueryCacheTest.EvictionCallbackCanCallGetMetadataWithoutDeadlock
  SLOW_TESTS
    QueryCacheTest.LRUEviction
    QueryCacheTest.Bug0070_ApproximateLRUStillEvictsOldEntries
    QueryCacheTest.Bug0070_AccessCountIncrement
    QueryCacheTest.RefreshLRUStatsAlwaysUpdated
)

# Counters of misses, rejections and decompression failures
add_executable(query_cache_statistics_test
  query_cache_statistics_test.cpp
)

target_link_libraries(query_cache_statistics_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid cache state conflicts
gtest_discover_tests(query_cache_statistics_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK cache_state
)

# Concurrent lookups, inserts and removals
add_executable(query_cache_concurrency_test
  query_cache_concurrency_test.cpp
)

target_link_libraries(query_cache_concurrency_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

mygramdb_add_split_gtests(query_cache_concurrency_test
  SOURCE query_cache_concurrency_test.cpp
  RESOURCE_LOCK cache_state
  SLOW_TIMEOUT 30
  ALL_CONCURRENCY
  SLOW_TESTS
    QueryCacheTest.ConcurrentLookupAndErase
    QueryCacheTest.ConcurrentLookupsNoMetadataCorruption
    QueryCacheTest.ConcurrentLookupEvictionABA
    QueryCacheTest.Bug0070_ConcurrentLookupsNoLockUpgrade
    QueryCacheTest.ConcurrentSetMinQueryCostAndSetTtlWithLookupInsert
)

# CacheManager test
add_executable(cache_manager_test
  cache_manager_test.cpp
)

target_link_libraries(cache_manager_test PRIVATE
  mygramdb_cache  # Includes mygramdb_query, mygramdb_storage, mygramdb_config transitively
  GTest::gtest_main
)

mygramdb_add_split_gtests(cache_manager_test
  SOURCE cache_manager_test.cpp
  RESOURCE_LOCK cache_state
  SLOW_TIMEOUT 30
  ALL_CONCURRENCY
  SLOW_TESTS
    CacheManagerTest.PerTableNgramSettings
    CacheManagerTest.LRUEvictionCleansUpMetadata
    CacheManagerTest.DestructorSafeWithShortTTLEntries
    CacheManagerTest.ClearDoesNotLeavePhantomInvalidationMetadata
    CacheManagerTest.ClearWaitsForAtomicInsertRegistrationBoundary
    CacheManagerTest.DisableConcurrentInsertNoResidualEntries
    CacheManagerTest.EnableThenImmediateInvalidateDelivers
    CacheManagerTest.DisableEnableCycleInvalidationStillWorks
)

# Inserts that wait between BeginInsert and their commit
add_executable(cache_manager_pending_test
  cache_manager_pending_test.cpp
)

target_link_libraries(cache_manager_pending_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid cache state conflicts
gtest_discover_tests(cache_manager_pending_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "CONCURRENCY"
    RESOURCE_LOCK cache_state
)

# Memory budget shared by cached results and the invalidation index
add_executable(cache_manager_budget_test
  cache_manager_budget_test.cpp
)

target_link_libraries(cache_manager_budget_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid cache state conflicts
gtest_discover_tests(cache_manager_budget_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "CONCURRENCY"
    RESOURCE_LOCK cache_state
)

# Admission into a cache whose budget or key is still held by residents
add_executable(cache_admission_test
  cache_admission_test.cpp
)

target_link_libraries(cache_admission_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

mygramdb_add_split_gtests(cache_admission_test
  SOURCE cache_admission_test.cpp
  RESOURCE_LOCK cache_state
  SLOW_TIMEOUT 30
  SLOW_TESTS
    CacheAdmissionTest.ExpiredResidentIsReplacedAndCountedOnce
)

# Separate binary: it replaces the global operator new
add_executable(cache_allocation_failure_test
  cache_allocation_failure_test.cpp
)

target_link_libraries(cache_allocation_failure_test PRIVATE
  mygramdb_server  # Includes mygramdb_cache transitively
  GTest::gtest_main
)

gtest_discover_tests(cache_allocation_failure_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
)

# InvalidationQueue test
add_executable(invalidation_queue_test
  invalidation_queue_test.cpp
)

target_link_libraries(invalidation_queue_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid invalidation queue conflicts
gtest_discover_tests(invalidation_queue_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "SLOW"
    RESOURCE_LOCK cache_state
    TIMEOUT 30
)

# CacheThreadSafety test
add_executable(cache_thread_safety_test
  cache_thread_safety_test.cpp
)

target_link_libraries(cache_thread_safety_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid cache state conflicts
gtest_discover_tests(cache_thread_safety_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK cache_state
)

# CacheMetrics test (validates performance monitoring)
add_executable(cache_metrics_test
  cache_metrics_test.cpp
)

target_link_libraries(cache_metrics_test PRIVATE
  mygramdb_server  # Includes mygramdb_cache transitively
  GTest::gtest_main
)

# RESOURCE_LOCK: Prevent parallel execution to avoid cache state conflicts
gtest_discover_tests(cache_metrics_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES RESOURCE_LOCK cache_state TIMEOUT 60
)

# Cache benchmarks: sweep and maintenance cost against cache size
add_executable(query_cache_benchmark_test
  query_cache_benchmark_test.cpp
)

target_link_libraries(query_cache_benchmark_test PRIVATE
  mygramdb_cache
  GTest::gtest_main
)

# Benchmarks fill caches of 100K+ entries and compare per-operation cost across
# sizes, so they need the machine to themselves to produce comparable figures.
gtest_discover_tests(query_cache_benchmark_test
  DISCOVERY_MODE POST_BUILD
  DISCOVERY_TIMEOUT 30
  PROPERTIES
    LABELS "LOAD"
    RESOURCE_LOCK cache_state
    RUN_SERIAL TRUE
    TIMEOUT 300
)
