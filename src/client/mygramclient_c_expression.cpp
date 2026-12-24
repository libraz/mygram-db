/**
 * @file mygramclient_c_expression.cpp
 * @brief Search expression functions of the C API; they take no client handle
 */

// NOLINTBEGIN(readability-identifier-naming, cppcoreguidelines-owning-memory,
// cppcoreguidelines-no-malloc, readability-implicit-bool-conversion)

#include <cstdlib>
#include <string>

#include "client/mygramclient_c.h"
#include "client/mygramclient_c_internal.h"
#include "client/search_expression.h"

using namespace mygramdb::client;
using namespace mygramdb::client::internal;

// Each function is written as name_impl; the exported name wraps it in the exception guard below.
namespace {

#define mygramclient_parse_search_expression mygramclient_parse_search_expression_impl
#define mygramclient_parse_search_expression_ex mygramclient_parse_search_expression_ex_impl
#define mygramclient_convert_search_expression mygramclient_convert_search_expression_impl
#define mygramclient_convert_search_expression_ex mygramclient_convert_search_expression_ex_impl
#define mygramclient_free_parsed_expression mygramclient_free_parsed_expression_impl

void mygramclient_free_parsed_expression_impl(MygramParsedExpression_C* parsed);

int mygramclient_parse_search_expression_ex(const char* expression, MygramParsedExpression_C** parsed,
                                            char** diagnostic) {
  if (parsed != nullptr) {
    *parsed = nullptr;
  }
  if (diagnostic != nullptr) {
    *diagnostic = nullptr;
  }
  const auto set_diagnostic = [diagnostic](const std::string& message) {
    if (diagnostic != nullptr) {
      *diagnostic = strdup_safe(message);
    }
  };
  if (expression == nullptr || parsed == nullptr) {
    set_diagnostic("Invalid argument: expression and parsed must not be NULL");
    return -1;
  }

  auto simplified = SimplifySearchExpression(expression);
  if (!simplified) {
    set_diagnostic(simplified.error().message());
    return -1;
  }

  // Allocate result
  auto* result = static_cast<MygramParsedExpression_C*>(malloc(sizeof(MygramParsedExpression_C)));
  if (result == nullptr) {
    set_diagnostic("Memory allocation failed");
    return -1;
  }
  result->main_term = nullptr;
  result->and_terms = nullptr;
  result->and_count = 0;
  result->not_terms = nullptr;
  result->not_count = 0;

  // Copy main term
  result->main_term = strdup_safe(simplified->main_term);
  if (result->main_term == nullptr) {
    free(result);
    set_diagnostic("Memory allocation failed");
    return -1;
  }

  // Copy AND terms
  if (!string_vector_to_c_array_checked(simplified->and_terms, &result->and_terms)) {
    mygramclient_free_parsed_expression(result);
    set_diagnostic("Memory allocation failed");
    return -1;
  }
  result->and_count = simplified->and_terms.size();

  // Copy NOT terms
  if (!string_vector_to_c_array_checked(simplified->not_terms, &result->not_terms)) {
    mygramclient_free_parsed_expression(result);
    set_diagnostic("Memory allocation failed");
    return -1;
  }
  result->not_count = simplified->not_terms.size();

  *parsed = result;
  return 0;
}

int mygramclient_parse_search_expression(const char* expression, MygramParsedExpression_C** parsed) {
  return mygramclient_parse_search_expression_ex(expression, parsed, nullptr);
}

int mygramclient_convert_search_expression_ex(const char* expression, char** converted, char** diagnostic) {
  if (converted != nullptr) {
    *converted = nullptr;
  }
  if (diagnostic != nullptr) {
    *diagnostic = nullptr;
  }
  const auto set_diagnostic = [diagnostic](const std::string& message) {
    if (diagnostic != nullptr) {
      *diagnostic = strdup_safe(message);
    }
  };
  if (expression == nullptr || converted == nullptr) {
    set_diagnostic("Invalid argument: expression and converted must not be NULL");
    return -1;
  }
  auto result = ConvertSearchExpression(expression);
  if (!result) {
    set_diagnostic(result.error().message());
    return -1;
  }
  *converted = strdup_safe(*result);
  if (*converted == nullptr) {
    set_diagnostic("Memory allocation failed");
    return -1;
  }
  return 0;
}

int mygramclient_convert_search_expression(const char* expression, char** converted) {
  return mygramclient_convert_search_expression_ex(expression, converted, nullptr);
}

void mygramclient_free_parsed_expression(MygramParsedExpression_C* parsed) {
  if (parsed == nullptr) {
    return;
  }

  free(parsed->main_term);
  free_c_string_array(parsed->and_terms, parsed->and_count);
  free_c_string_array(parsed->not_terms, parsed->not_count);
  free(parsed);
}

}  // namespace

#undef mygramclient_parse_search_expression
#undef mygramclient_parse_search_expression_ex
#undef mygramclient_convert_search_expression
#undef mygramclient_convert_search_expression_ex
#undef mygramclient_free_parsed_expression

extern "C" {

int mygramclient_parse_search_expression(const char* expression, MygramParsedExpression_C** parsed) {
  if (parsed != nullptr) {
    *parsed = nullptr;
  }
  return c_api_guard(static_cast<MygramClient_C*>(nullptr), -1,
                     [&]() { return mygramclient_parse_search_expression_impl(expression, parsed); });
}

int mygramclient_parse_search_expression_ex(const char* expression, MygramParsedExpression_C** parsed,
                                            char** diagnostic) {
  if (parsed != nullptr) {
    *parsed = nullptr;
  }
  if (diagnostic != nullptr) {
    *diagnostic = nullptr;
  }
  return c_api_guard(static_cast<MygramClient_C*>(nullptr), -1,
                     [&]() { return mygramclient_parse_search_expression_ex_impl(expression, parsed, diagnostic); });
}

int mygramclient_convert_search_expression(const char* expression, char** converted) {
  if (converted != nullptr) {
    *converted = nullptr;
  }
  return c_api_guard(static_cast<MygramClient_C*>(nullptr), -1,
                     [&]() { return mygramclient_convert_search_expression_impl(expression, converted); });
}

int mygramclient_convert_search_expression_ex(const char* expression, char** converted, char** diagnostic) {
  if (converted != nullptr) {
    *converted = nullptr;
  }
  if (diagnostic != nullptr) {
    *diagnostic = nullptr;
  }
  return c_api_guard(static_cast<MygramClient_C*>(nullptr), -1, [&]() {
    return mygramclient_convert_search_expression_ex_impl(expression, converted, diagnostic);
  });
}

void mygramclient_free_parsed_expression(MygramParsedExpression_C* parsed) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_parsed_expression_impl(parsed); });
}

}  // extern "C"

// NOLINTEND(readability-identifier-naming, cppcoreguidelines-owning-memory,
// cppcoreguidelines-no-malloc, readability-implicit-bool-conversion)
