#pragma once

#include <gtest/gtest.h>
#include <unistd.h>

/// Skips a test that needs a running server: the server refuses to start as root.
#define MYGRAMDB_SKIP_AS_ROOT()                                                          \
  do {                                                                                   \
    if (::getuid() == 0 || ::geteuid() == 0) {                                           \
      GTEST_SKIP() << "The server refuses to start as root; run the tests unprivileged"; \
    }                                                                                    \
  } while (false)
