/**
 * @file mygramclient_c_internal.h
 * @brief What the C API files share: the handle, C strings, the last error and the exception guard; not installed
 */

// NOLINTBEGIN(readability-identifier-naming, cppcoreguidelines-owning-memory,
// cppcoreguidelines-no-malloc, readability-implicit-bool-conversion)

#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "client/mygramclient.h"
#include "client/mygramclient_c.h"
#ifdef MYGRAMCLIENT_C_TEST_HOOKS
#include "client/mygramclient_c_testing.h"
#endif
#include "utils/error.h"

// Opaque handle structure
struct MygramClient_C {
  std::unique_ptr<mygramdb::client::MygramClient> client;
  mutable std::mutex error_mutex;
  std::string last_error;
  int last_error_code = static_cast<int>(mygram::utils::ErrorCode::kSuccess);
};

// Hidden: the shared library must not export these.
#pragma GCC visibility push(hidden)

namespace mygramdb::client::internal {

using mygram::utils::ErrorCode;

// Helper: Allocate C string copy
// cppcoreguidelines-no-malloc)
inline char* strdup_safe(const std::string& str) {
#ifdef MYGRAMCLIENT_C_TEST_HOOKS
  if (mygramdb::client::testing::ShouldFailCStringAllocation()) {
    return nullptr;
  }
#endif
  char* result = static_cast<char*>(malloc(str.size() + 1));
  if (result != nullptr) {
    std::memcpy(result, str.c_str(), str.size() + 1);
  }
  return result;
}

// Helper: Convert vector<string> to char** array
// Returns nullptr on empty input. On allocation failure, frees all prior
// entries and returns nullptr.
// cppcoreguidelines-no-malloc)
inline char** string_vector_to_c_array(const std::vector<std::string>& vec) {
  if (vec.empty()) {
    return nullptr;
  }

  auto** result = static_cast<char**>(malloc(sizeof(char*) * vec.size()));
  if (result == nullptr) {
    return nullptr;
  }

  for (size_t i = 0; i < vec.size(); ++i) {
    result[i] = strdup_safe(vec[i]);
    if (result[i] == nullptr) {
      // Free all previously allocated entries
      for (size_t j = 0; j < i; ++j) {
        free(result[j]);
      }
      free(result);
      return nullptr;
    }
  }

  return result;
}

inline bool string_vector_to_c_array_checked(const std::vector<std::string>& vec, char*** out) {
  if (out == nullptr) {
    return false;
  }
  *out = nullptr;
  if (vec.empty()) {
    return true;
  }
  char** converted = string_vector_to_c_array(vec);
  if (converted == nullptr) {
    return false;
  }
  *out = converted;
  return true;
}

// Helper: Free char** array
inline void free_c_string_array(char** array, size_t count) {
  if (array == nullptr) {
    return;
  }

  for (size_t i = 0; i < count; ++i) {
    free(array[i]);
  }
  free(array);
}

inline void set_last_error(MygramClient_C* client, const std::string& message,
                           ErrorCode code = ErrorCode::kClientCommandFailed) {
  if (client == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(client->error_mutex);
  client->last_error = message;
  client->last_error_code = static_cast<int>(code);
}

inline void set_last_error(MygramClient_C* client, const mygram::utils::Error& error) {
  if (client == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(client->error_mutex);
  client->last_error = error.to_string();
  client->last_error_code = static_cast<int>(error.code());
}

inline void clear_last_error(MygramClient_C* client) {
  if (client == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(client->error_mutex);
  client->last_error.clear();
  client->last_error_code = static_cast<int>(ErrorCode::kSuccess);
}

inline int invalid_argument(MygramClient_C* client, const char* message) {
  set_last_error(client, message, ErrorCode::kClientInvalidArgument);
  return -1;
}

inline bool V2FieldAvailable(uint32_t struct_size, size_t offset, size_t field_size) {
  return static_cast<size_t>(struct_size) >= offset + field_size;
}

inline void record_c_api_exception(MygramClient_C* client, const char* message) noexcept {
  if (client == nullptr) {
    return;
  }
  try {
    set_last_error(client, message, ErrorCode::kClientCommandFailed);
  } catch (...) {
    // Even recording the error can allocate. Preserve the C boundary first;
    // callers still receive the operation's safe failure value.
  }
}

template <typename Result, typename Fn>
inline Result c_api_guard(MygramClient_C* client, Result failure, Fn&& fn) noexcept {
  try {
#ifdef MYGRAMCLIENT_C_TEST_HOOKS
    mygramdb::client::testing::ThrowOnCApiEntryIfRequested();
#endif
    return fn();
  } catch (const std::exception& exception) {
    record_c_api_exception(client, exception.what());
  } catch (...) {
    record_c_api_exception(client, "Unknown exception in C API");
  }
  return failure;
}

template <typename Fn>
inline void c_api_guard_void(MygramClient_C* client, Fn&& fn) noexcept {
  try {
#ifdef MYGRAMCLIENT_C_TEST_HOOKS
    mygramdb::client::testing::ThrowOnCApiEntryIfRequested();
#endif
    fn();
  } catch (const std::exception& exception) {
    record_c_api_exception(client, exception.what());
  } catch (...) {
    record_c_api_exception(client, "Unknown exception in C API");
  }
}

}  // namespace mygramdb::client::internal

#pragma GCC visibility pop

#define DEFINE_C_INT_WRAPPER(name, client_expr, call_args, ...)                   \
  int name(__VA_ARGS__) {                                                         \
    return c_api_guard(client_expr, -1, [&]() { return name##_impl call_args; }); \
  }

#define DEFINE_C_INT_POINTER_OUT_WRAPPER(name, client_expr, out, call_args, ...)  \
  int name(__VA_ARGS__) {                                                         \
    if (out != nullptr) {                                                         \
      *out = nullptr;                                                             \
    }                                                                             \
    return c_api_guard(client_expr, -1, [&]() { return name##_impl call_args; }); \
  }

// NOLINTEND(readability-identifier-naming, cppcoreguidelines-owning-memory,
// cppcoreguidelines-no-malloc, readability-implicit-bool-conversion)
