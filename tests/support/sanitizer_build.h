#pragma once

namespace mygramdb::testing {

/// Whether AddressSanitizer instruments this build, for GCC and Clang.
constexpr bool IsAddressSanitizerBuild() {
#if defined(__has_feature)
#if __has_feature(address_sanitizer)
  return true;
#endif
#endif
#if defined(__SANITIZE_ADDRESS__)
  return true;
#else
  return false;
#endif
}

/// Whether ThreadSanitizer instruments this build, for GCC and Clang.
constexpr bool IsThreadSanitizerBuild() {
#if defined(__has_feature)
#if __has_feature(thread_sanitizer)
  return true;
#endif
#endif
#if defined(__SANITIZE_THREAD__)
  return true;
#else
  return false;
#endif
}

}  // namespace mygramdb::testing
