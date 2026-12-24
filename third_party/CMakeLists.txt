# Third-party dependencies
# These will be fetched via FetchContent or found via find_package

include(FetchContent)

# Set policy for yaml-cpp to suppress deprecation warnings
if(POLICY CMP0048)
  cmake_policy(SET CMP0048 NEW)
endif()

# Set policy for FetchContent to allow FetchContent_Populate for lz4
# lz4 requires manual target creation, so we need to use the old method
if(POLICY CMP0169)
  cmake_policy(SET CMP0169 OLD)
endif()

# yaml-cpp for YAML parsing (pinned to stable release)
FetchContent_Declare(
  yaml-cpp
  GIT_REPOSITORY https://github.com/jbeder/yaml-cpp.git
  GIT_TAG yaml-cpp-0.9.0
)
set(YAML_CPP_FORMAT_SOURCE OFF CACHE BOOL "" FORCE)
set(YAML_BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
set(YAML_CPP_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(YAML_CPP_BUILD_TOOLS OFF CACHE BOOL "" FORCE)
set(YAML_CPP_INSTALL OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(yaml-cpp)

# Mark yaml-cpp includes as system to exclude from clang-tidy
get_target_property(YAML_CPP_IID yaml-cpp INTERFACE_INCLUDE_DIRECTORIES)
if(YAML_CPP_IID)
  set_target_properties(yaml-cpp PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${YAML_CPP_IID}")
endif()

# Google Test for testing
if(BUILD_TESTS)
  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG v1.18.0
  )
  set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)

  # Mark googletest includes as system to exclude from clang-tidy
  get_target_property(GTEST_IID gtest INTERFACE_INCLUDE_DIRECTORIES)
  if(GTEST_IID)
    set_target_properties(gtest PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${GTEST_IID}")
  endif()
  get_target_property(GTEST_MAIN_IID gtest_main INTERFACE_INCLUDE_DIRECTORIES)
  if(GTEST_MAIN_IID)
    set_target_properties(gtest_main PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${GTEST_MAIN_IID}")
  endif()
  get_target_property(GMOCK_IID gmock INTERFACE_INCLUDE_DIRECTORIES)
  if(GMOCK_IID)
    set_target_properties(gmock PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${GMOCK_IID}")
  endif()
endif()

# spdlog for logging
FetchContent_Declare(
  spdlog
  GIT_REPOSITORY https://github.com/gabime/spdlog.git
  GIT_TAG v1.17.0
)
FetchContent_MakeAvailable(spdlog)

# libmybinlog decodes the binlog wire format. MYBINLOG_SOURCE_DIR (environment,
# exported by the Makefile) points the build at a local checkout instead.
if(NOT "$ENV{MYBINLOG_SOURCE_DIR}" STREQUAL "" AND NOT DEFINED FETCHCONTENT_SOURCE_DIR_LIBMYBINLOG)
  set(FETCHCONTENT_SOURCE_DIR_LIBMYBINLOG "$ENV{MYBINLOG_SOURCE_DIR}" CACHE PATH
      "Local libmybinlog checkout")
endif()
FetchContent_Declare(
  libmybinlog
  GIT_REPOSITORY https://github.com/libraz/libmybinlog.git
  GIT_TAG v0.3.5
)
FetchContent_MakeAvailable(libmybinlog)
# Properties go on the library mybinlog::mybinlog aliases, not on the alias.
get_target_property(MYBINLOG_TARGET mybinlog::mybinlog ALIASED_TARGET)
get_target_property(MYBINLOG_IID ${MYBINLOG_TARGET} INTERFACE_INCLUDE_DIRECTORIES)
set_target_properties(${MYBINLOG_TARGET} PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${MYBINLOG_IID}")

# Mark spdlog includes as system to exclude from clang-tidy
get_target_property(SPDLOG_IID spdlog INTERFACE_INCLUDE_DIRECTORIES)
if(SPDLOG_IID)
  set_target_properties(spdlog PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${SPDLOG_IID}")
endif()

# LZ4 for result compression
# Note: lz4 doesn't provide a standard CMake target in its repository
# We need to build it manually by fetching the source and creating our own target
FetchContent_Declare(
  lz4
  GIT_REPOSITORY https://github.com/lz4/lz4.git
  GIT_TAG v1.11.1
)
FetchContent_GetProperties(lz4)
if(NOT lz4_POPULATED)
  FetchContent_Populate(lz4)
  # Build the static library we need (not using lz4's CMake in build/cmake)
  if(NOT TARGET lz4)
    add_library(lz4 STATIC
      ${lz4_SOURCE_DIR}/lib/lz4.c
      ${lz4_SOURCE_DIR}/lib/lz4hc.c
      ${lz4_SOURCE_DIR}/lib/lz4frame.c
      ${lz4_SOURCE_DIR}/lib/xxhash.c)
    target_include_directories(lz4 PUBLIC ${lz4_SOURCE_DIR}/lib)
    set_target_properties(lz4 PROPERTIES POSITION_INDEPENDENT_CODE ON)
  endif()
endif()

get_target_property(LZ4_IID lz4 INTERFACE_INCLUDE_DIRECTORIES)
if(LZ4_IID)
  set_target_properties(lz4 PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${LZ4_IID}")
endif()

# CRoaring for Roaring bitmaps
FetchContent_Declare(
  roaring
  GIT_REPOSITORY https://github.com/RoaringBitmap/CRoaring.git
  # Held at v5.5.5: v5.7.1 rewrites array intersection, in-place unions, range cardinality and
  # run_optimize, and converts a run container that an edit takes past 2047 runs. Raise it
  # together with a measurement of search and apply speed against this version.
  GIT_TAG v5.5.5
)
set(ENABLE_ROARING_TESTS OFF CACHE BOOL "" FORCE)
set(ROARING_BUILD_STATIC ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(roaring)

# Mark roaring includes as system to exclude from clang-tidy
get_target_property(ROARING_IID roaring INTERFACE_INCLUDE_DIRECTORIES)
if(ROARING_IID)
  set_target_properties(roaring PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${ROARING_IID}")
endif()

# nlohmann/json for JSON parsing
FetchContent_Declare(
  nlohmann_json
  GIT_REPOSITORY https://github.com/nlohmann/json.git
  GIT_TAG v3.12.0
)
set(JSON_BuildTests OFF CACHE BOOL "" FORCE)
set(JSON_Install OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(nlohmann_json)

# Mark nlohmann_json includes as system to exclude from clang-tidy
get_target_property(NLOHMANN_JSON_IID nlohmann_json INTERFACE_INCLUDE_DIRECTORIES)
if(NLOHMANN_JSON_IID)
  set_target_properties(nlohmann_json PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${NLOHMANN_JSON_IID}")
endif()

# pboettch/json-schema-validator for JSON Schema validation
FetchContent_Declare(
  json-schema-validator
  GIT_REPOSITORY https://github.com/pboettch/json-schema-validator.git
  GIT_TAG 2.4.1
)
set(JSON_VALIDATOR_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(JSON_VALIDATOR_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(json-schema-validator)

# Mark json-schema-validator includes as system to exclude from clang-tidy
get_target_property(JSON_VALIDATOR_IID nlohmann_json_schema_validator INTERFACE_INCLUDE_DIRECTORIES)
if(JSON_VALIDATOR_IID)
  set_target_properties(nlohmann_json_schema_validator PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${JSON_VALIDATOR_IID}")
endif()

# cpp-httplib for HTTP server (header-only)
FetchContent_Declare(
  httplib
  GIT_REPOSITORY https://github.com/yhirose/cpp-httplib.git
  GIT_TAG v0.72.0
)
set(HTTPLIB_REQUIRE_OPENSSL OFF CACHE BOOL "" FORCE)
set(HTTPLIB_REQUIRE_ZLIB OFF CACHE BOOL "" FORCE)
set(HTTPLIB_REQUIRE_BROTLI OFF CACHE BOOL "" FORCE)
set(HTTPLIB_REQUIRE_ZSTD OFF CACHE BOOL "" FORCE)
# The REQUIRE_ options above only decide whether a missing library is fatal.
# Detection is governed by the USE_*_IF_AVAILABLE options, which default to ON
# and would link whichever of these the build host happens to have installed --
# so the same source would produce a different binary on two machines, and the
# include directories those packages export leak into every target that links
# httplib. This server speaks plain HTTP and compresses nothing at this layer,
# so the detection is turned off rather than merely made non-fatal.
set(HTTPLIB_USE_OPENSSL_IF_AVAILABLE OFF CACHE BOOL "" FORCE)
set(HTTPLIB_USE_WOLFSSL_IF_AVAILABLE OFF CACHE BOOL "" FORCE)
set(HTTPLIB_USE_MBEDTLS_IF_AVAILABLE OFF CACHE BOOL "" FORCE)
set(HTTPLIB_USE_ZLIB_IF_AVAILABLE OFF CACHE BOOL "" FORCE)
set(HTTPLIB_USE_BROTLI_IF_AVAILABLE OFF CACHE BOOL "" FORCE)
set(HTTPLIB_USE_ZSTD_IF_AVAILABLE OFF CACHE BOOL "" FORCE)
set(HTTPLIB_INSTALL OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(httplib)

# Mark httplib includes as system to exclude from clang-tidy
# Note: httplib::httplib is an ALIAS, need to use the actual target 'httplib'
if(TARGET httplib)
  # Same default as the TCP listener asks for (ApiConfig::kDefaultMaxConnections); the kernel caps it.
  target_compile_definitions(httplib INTERFACE CPPHTTPLIB_LISTEN_BACKLOG=10000)
  get_target_property(HTTPLIB_IID httplib INTERFACE_INCLUDE_DIRECTORIES)
  if(HTTPLIB_IID)
    set_target_properties(httplib PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${HTTPLIB_IID}")
  endif()
endif()

# Abseil for absl::flat_hash_map (heterogeneous lookup in C++17)
FetchContent_Declare(
  abseil
  GIT_REPOSITORY https://github.com/abseil/abseil-cpp.git
  GIT_TAG 20260817.0
)
set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)
set(ABSL_BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(ABSL_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(abseil)

# Mark abseil includes as system to suppress -Wpedantic warnings from __int128
# Abseil creates many targets, so we recursively mark all of them
function(mark_targets_as_system dir)
  get_property(targets DIRECTORY "${dir}" PROPERTY BUILDSYSTEM_TARGETS)
  foreach(target ${targets})
    get_target_property(iid ${target} INTERFACE_INCLUDE_DIRECTORIES)
    if(iid)
      set_target_properties(${target} PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${iid}")
    endif()
  endforeach()
  get_property(subdirs DIRECTORY "${dir}" PROPERTY SUBDIRECTORIES)
  foreach(subdir ${subdirs})
    mark_targets_as_system("${subdir}")
  endforeach()
endfunction()
mark_targets_as_system(${abseil_SOURCE_DIR})

# Note: libmysqlclient should be installed on the system
# find_package(MySQL REQUIRED) will be called in src/mysql/CMakeLists.txt
