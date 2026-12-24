/**
 * @file mygramclient_c.cpp
 * @brief C API wrapper implementation
 *
 * This file implements a C API wrapper which requires manual memory management
 * and uses C naming conventions. All related warnings are suppressed for the entire file.
 */

// NOLINTBEGIN(readability-identifier-naming, cppcoreguidelines-owning-memory,
// cppcoreguidelines-no-malloc, readability-implicit-bool-conversion)

#include "client/mygramclient_c.h"

#include <cstdlib>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "client/mygramclient.h"
#include "client/mygramclient_c_internal.h"
#include "client/search_expression.h"
#include "utils/error.h"

using namespace mygramdb::client;
using namespace mygramdb::client::internal;
using mygram::utils::ErrorCode;

/**
 * @brief Run a void-returning C++ client method and translate to C return code.
 *
 * Validates the client handle, invokes @p fn with a reference to the wrapped
 * MygramClient, stores any error message in last_error, and returns 0/-1.
 */
template <typename Fn>
static int ForwardVoid(MygramClient_C* client, Fn&& fn) {
  if (client == nullptr || client->client == nullptr) {
    return invalid_argument(client, "Invalid argument: client must not be NULL");
  }
  auto result = fn(*client->client);
  if (!result) {
    set_last_error(client, result.error());
    return -1;
  }
  clear_last_error(client);
  return 0;
}

template <typename Fn>
static int ForwardString(MygramClient_C* client, char** out, Fn&& fn) {
  if (out != nullptr) {
    *out = nullptr;
  }
  if (client == nullptr || client->client == nullptr || out == nullptr) {
    return invalid_argument(client, "Invalid argument: client and output must not be NULL");
  }
  auto result = fn(*client->client);
  if (!result) {
    set_last_error(client, result.error());
    return -1;
  }
  *out = strdup_safe(*result);
  if (*out == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  clear_last_error(client);
  return 0;
}

static MygramClient_C* CreateClient(ClientConfig config) {
  try {
    auto client_c = std::make_unique<MygramClient_C>();
    client_c->client = std::make_unique<MygramClient>(std::move(config));
    return client_c.release();
  } catch (...) {
    return nullptr;
  }
}

// Keep the existing implementations readable and route every exported symbol
// through the uniform wrappers defined at the end of this translation unit.
namespace {

#define mygramclient_create mygramclient_create_impl
#define mygramclient_create_v2 mygramclient_create_v2_impl
#define mygramclient_destroy mygramclient_destroy_impl
#define mygramclient_connect mygramclient_connect_impl
#define mygramclient_disconnect mygramclient_disconnect_impl
#define mygramclient_is_connected mygramclient_is_connected_impl
#define mygramclient_get mygramclient_get_impl
#define mygramclient_info mygramclient_info_impl
#define mygramclient_get_config mygramclient_get_config_impl
#define mygramclient_set_variable mygramclient_set_variable_impl
#define mygramclient_show_variables mygramclient_show_variables_impl
#define mygramclient_cache_clear mygramclient_cache_clear_impl
#define mygramclient_cache_stats mygramclient_cache_stats_impl
#define mygramclient_cache_enable mygramclient_cache_enable_impl
#define mygramclient_cache_disable mygramclient_cache_disable_impl
#define mygramclient_optimize mygramclient_optimize_impl
#define mygramclient_sync mygramclient_sync_impl
#define mygramclient_sync_status mygramclient_sync_status_impl
#define mygramclient_sync_stop mygramclient_sync_stop_impl
#define mygramclient_dump_info mygramclient_dump_info_impl
#define mygramclient_dump_status mygramclient_dump_status_impl
#define mygramclient_dump_verify mygramclient_dump_verify_impl
#define mygramclient_save mygramclient_save_impl
#define mygramclient_load mygramclient_load_impl
#define mygramclient_replication_status mygramclient_replication_status_impl
#define mygramclient_free_replication_status mygramclient_free_replication_status_impl
#define mygramclient_replication_stop mygramclient_replication_stop_impl
#define mygramclient_replication_start mygramclient_replication_start_impl
#define mygramclient_debug_on mygramclient_debug_on_impl
#define mygramclient_debug_off mygramclient_debug_off_impl
#define mygramclient_send_command mygramclient_send_command_impl
#define mygramclient_get_last_error mygramclient_get_last_error_impl
#define mygramclient_get_last_error_code mygramclient_get_last_error_code_impl
#define mygramclient_free_document mygramclient_free_document_impl
#define mygramclient_free_server_info mygramclient_free_server_info_impl
#define mygramclient_free_string mygramclient_free_string_impl
#define mygramclient_parse_search_expression mygramclient_parse_search_expression_impl
#define mygramclient_parse_search_expression_ex mygramclient_parse_search_expression_ex_impl
#define mygramclient_convert_search_expression mygramclient_convert_search_expression_impl
#define mygramclient_convert_search_expression_ex mygramclient_convert_search_expression_ex_impl
#define mygramclient_free_parsed_expression mygramclient_free_parsed_expression_impl

void mygramclient_free_parsed_expression_impl(MygramParsedExpression_C* parsed);

MygramClient_C* mygramclient_create(const MygramClientConfig_C* config) {
  if (config == nullptr) {
    return nullptr;
  }

  ClientConfig cpp_config;
  cpp_config.host = (config->host != nullptr) ? config->host : "127.0.0.1";
  cpp_config.port = config->port != 0 ? config->port : ClientConfig{}.port;
  cpp_config.timeout_ms = config->timeout_ms != 0 ? config->timeout_ms : 5000;
  cpp_config.recv_buffer_size = config->recv_buffer_size != 0 ? config->recv_buffer_size : 65536;
  return CreateClient(std::move(cpp_config));
}

MygramClient_C* mygramclient_create_v2(const MygramClientConfigV2_C* config) {
  if (config == nullptr) {
    return nullptr;
  }
  constexpr size_t kMinimumSize = offsetof(MygramClientConfigV2_C, recv_buffer_size) + sizeof(uint32_t);
  // struct_size is the only field callers are required to make readable
  // before compatibility can be established. Never inspect version or any
  // later member until this prefix proves it is present.
  if (config->struct_size < kMinimumSize) {
    return nullptr;
  }
  if (config->version != MYGRAMCLIENT_CONFIG_V2_VERSION) {
    return nullptr;
  }

  ClientConfig cpp_config;
  if (config->host != nullptr) {
    cpp_config.host = config->host;
  }
  if (config->port != 0) {
    cpp_config.port = config->port;
  }
  if (config->timeout_ms != 0) {
    cpp_config.timeout_ms = config->timeout_ms;
  }
  if (config->recv_buffer_size != 0) {
    cpp_config.recv_buffer_size = config->recv_buffer_size;
  }
  if (V2FieldAvailable(config->struct_size, offsetof(MygramClientConfigV2_C, unix_socket_path),
                       sizeof(config->unix_socket_path)) &&
      config->unix_socket_path != nullptr) {
    cpp_config.unix_socket_path = config->unix_socket_path;
  }
  if (V2FieldAvailable(config->struct_size, offsetof(MygramClientConfigV2_C, dump_save_timeout_ms),
                       sizeof(config->dump_save_timeout_ms)) &&
      config->dump_save_timeout_ms != 0) {
    cpp_config.dump_save_timeout_ms = config->dump_save_timeout_ms;
  }
  if (V2FieldAvailable(config->struct_size, offsetof(MygramClientConfigV2_C, max_response_bytes),
                       sizeof(config->max_response_bytes)) &&
      config->max_response_bytes != 0) {
    cpp_config.max_response_bytes = config->max_response_bytes;
  }
  if (V2FieldAvailable(config->struct_size, offsetof(MygramClientConfigV2_C, connect_timeout_ms),
                       sizeof(config->connect_timeout_ms)) &&
      config->connect_timeout_ms != 0) {
    cpp_config.connect_timeout_ms = config->connect_timeout_ms;
  }
  if (V2FieldAvailable(config->struct_size, offsetof(MygramClientConfigV2_C, dump_load_timeout_ms),
                       sizeof(config->dump_load_timeout_ms)) &&
      config->dump_load_timeout_ms != 0) {
    cpp_config.dump_load_timeout_ms = config->dump_load_timeout_ms;
  }
  if (V2FieldAvailable(config->struct_size, offsetof(MygramClientConfigV2_C, dump_verify_timeout_ms),
                       sizeof(config->dump_verify_timeout_ms)) &&
      config->dump_verify_timeout_ms != 0) {
    cpp_config.dump_verify_timeout_ms = config->dump_verify_timeout_ms;
  }
  if (V2FieldAvailable(config->struct_size, offsetof(MygramClientConfigV2_C, optimize_timeout_ms),
                       sizeof(config->optimize_timeout_ms)) &&
      config->optimize_timeout_ms != 0) {
    cpp_config.optimize_timeout_ms = config->optimize_timeout_ms;
  }

  return CreateClient(std::move(cpp_config));
}

void mygramclient_destroy(MygramClient_C* client) {
  delete client;
}

int mygramclient_connect(MygramClient_C* client) {
  if (client == nullptr || client->client == nullptr) {
    return invalid_argument(client, "Invalid argument: client must not be NULL");
  }

  auto result = client->client->Connect();
  if (!result) {
    set_last_error(client, result.error());
    return -1;
  }

  clear_last_error(client);
  return 0;
}

void mygramclient_disconnect(MygramClient_C* client) {
  if (client != nullptr && client->client != nullptr) {
    client->client->Disconnect();
  }
}

int mygramclient_is_connected(const MygramClient_C* client) {
  if (client == nullptr || client->client == nullptr) {
    return 0;
  }

  return client->client->IsConnected() ? 1 : 0;
}

int mygramclient_get(MygramClient_C* client, const char* table, const char* primary_key, MygramDocument_C** doc) {
  if (doc != nullptr) {
    *doc = nullptr;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || primary_key == nullptr || doc == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, primary_key, and doc must not be NULL");
  }

  auto get_result = client->client->Get(table, primary_key);

  if (!get_result) {
    set_last_error(client, get_result.error());
    return -1;
  }

  auto& document = *get_result;

  auto* doc_c = static_cast<MygramDocument_C*>(malloc(sizeof(MygramDocument_C)));
  if (doc_c == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }

  doc_c->primary_key = strdup_safe(document.primary_key);
  if (doc_c->primary_key == nullptr) {
    free(doc_c);
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  doc_c->field_count = document.fields.size();

  if (doc_c->field_count > 0) {
    doc_c->field_keys = static_cast<char**>(malloc(sizeof(char*) * doc_c->field_count));
    doc_c->field_values = static_cast<char**>(malloc(sizeof(char*) * doc_c->field_count));

    if (doc_c->field_keys == nullptr || doc_c->field_values == nullptr) {
      free(doc_c->primary_key);
      free(doc_c->field_keys);
      free(doc_c->field_values);
      free(doc_c);
      set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
      return -1;
    }

    for (size_t i = 0; i < doc_c->field_count; ++i) {
      doc_c->field_keys[i] = strdup_safe(document.fields[i].first);
      if (doc_c->field_keys[i] == nullptr) {
        // Free all previously allocated keys and values
        for (size_t j = 0; j < i; ++j) {
          free(doc_c->field_keys[j]);
          free(doc_c->field_values[j]);
        }
        free(doc_c->field_keys);
        free(doc_c->field_values);
        free(doc_c->primary_key);
        free(doc_c);
        set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
        return -1;
      }
      doc_c->field_values[i] = strdup_safe(document.fields[i].second);
      if (doc_c->field_values[i] == nullptr) {
        // Free current key and all previously allocated keys/values
        free(doc_c->field_keys[i]);
        for (size_t j = 0; j < i; ++j) {
          free(doc_c->field_keys[j]);
          free(doc_c->field_values[j]);
        }
        free(doc_c->field_keys);
        free(doc_c->field_values);
        free(doc_c->primary_key);
        free(doc_c);
        set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
        return -1;
      }
    }
  } else {
    doc_c->field_keys = nullptr;
    doc_c->field_values = nullptr;
  }

  *doc = doc_c;
  clear_last_error(client);
  return 0;
}

int mygramclient_info(MygramClient_C* client, MygramServerInfo_C** info) {
  if (info != nullptr) {
    *info = nullptr;
  }
  if (client == nullptr || client->client == nullptr || info == nullptr) {
    return invalid_argument(client, "Invalid argument: client and info must not be NULL");
  }

  auto info_result = client->client->Info();

  if (!info_result) {
    set_last_error(client, info_result.error());
    return -1;
  }

  auto& server_info = *info_result;

  auto* info_c = static_cast<MygramServerInfo_C*>(malloc(sizeof(MygramServerInfo_C)));
  if (info_c == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }

  info_c->version = strdup_safe(server_info.version);
  if (info_c->version == nullptr) {
    free(info_c);
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  info_c->uptime_seconds = server_info.uptime_seconds;
  info_c->total_requests = server_info.total_requests;
  info_c->active_connections = server_info.active_connections;
  info_c->index_size_bytes = server_info.index_size_bytes;
  info_c->doc_count = server_info.doc_count;
  info_c->table_count = 0;
  info_c->tables = nullptr;
  if (!string_vector_to_c_array_checked(server_info.tables, &info_c->tables)) {
    free(info_c->version);
    free(info_c);
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  info_c->table_count = server_info.tables.size();

  *info = info_c;
  clear_last_error(client);
  return 0;
}

int mygramclient_get_config(MygramClient_C* client, char** config_str) {
  return ForwardString(client, config_str, [](MygramClient& c) { return c.GetConfig(); });
}

int mygramclient_set_variable(MygramClient_C* client, const char* name, const char* value) {
  if (name == nullptr || value == nullptr) {
    return invalid_argument(client, "Invalid argument: name and value must not be NULL");
  }
  return ForwardVoid(client, [name, value](MygramClient& c) { return c.SetVariable(name, value); });
}

int mygramclient_show_variables(MygramClient_C* client, const char* like_pattern, char** response) {
  std::string pattern = like_pattern != nullptr ? like_pattern : "";
  return ForwardString(client, response, [&pattern](MygramClient& c) { return c.ShowVariables(pattern); });
}

int mygramclient_cache_clear(MygramClient_C* client, const char* table) {
  std::string table_name = table != nullptr ? table : "";
  return ForwardVoid(client, [&table_name](MygramClient& c) { return c.CacheClear(table_name); });
}

int mygramclient_cache_stats(MygramClient_C* client, char** response) {
  return ForwardString(client, response, [](MygramClient& c) { return c.CacheStats(); });
}

int mygramclient_cache_enable(MygramClient_C* client) {
  return ForwardVoid(client, [](MygramClient& c) { return c.CacheEnable(); });
}

int mygramclient_cache_disable(MygramClient_C* client) {
  return ForwardVoid(client, [](MygramClient& c) { return c.CacheDisable(); });
}

int mygramclient_optimize(MygramClient_C* client, const char* table, char** response) {
  std::string table_name = table != nullptr ? table : "";
  return ForwardString(client, response, [&table_name](MygramClient& c) { return c.Optimize(table_name); });
}

int mygramclient_sync(MygramClient_C* client, const char* table, char** response) {
  if (table == nullptr) {
    if (response != nullptr) {
      *response = nullptr;
    }
    return invalid_argument(client, "Invalid argument: table must not be NULL");
  }
  return ForwardString(client, response, [table](MygramClient& c) { return c.Sync(table); });
}

int mygramclient_sync_status(MygramClient_C* client, char** response) {
  return ForwardString(client, response, [](MygramClient& c) { return c.SyncStatus(); });
}

int mygramclient_sync_stop(MygramClient_C* client, const char* table, char** response) {
  std::string table_name = table != nullptr ? table : "";
  return ForwardString(client, response, [&table_name](MygramClient& c) { return c.SyncStop(table_name); });
}

int mygramclient_dump_info(MygramClient_C* client, const char* filepath, char** response) {
  if (filepath == nullptr) {
    if (response != nullptr) {
      *response = nullptr;
    }
    return invalid_argument(client, "Invalid argument: filepath must not be NULL");
  }
  return ForwardString(client, response, [filepath](MygramClient& c) { return c.DumpInfo(filepath); });
}

int mygramclient_dump_status(MygramClient_C* client, char** response) {
  return ForwardString(client, response, [](MygramClient& c) { return c.DumpStatus(); });
}

int mygramclient_dump_verify(MygramClient_C* client, const char* filepath, char** response) {
  if (filepath == nullptr) {
    if (response != nullptr) {
      *response = nullptr;
    }
    return invalid_argument(client, "Invalid argument: filepath must not be NULL");
  }
  return ForwardString(client, response, [filepath](MygramClient& c) { return c.DumpVerify(filepath); });
}

int mygramclient_save(MygramClient_C* client, const char* filepath, char** saved_path) {
  if (saved_path != nullptr) {
    *saved_path = nullptr;
  }
  if (client == nullptr || client->client == nullptr || saved_path == nullptr) {
    return invalid_argument(client, "Invalid argument: client and saved_path must not be NULL");
  }

  std::string filepath_str = filepath != nullptr ? filepath : "";
  auto save_result = client->client->Save(filepath_str);

  if (!save_result) {
    set_last_error(client, save_result.error());
    return -1;
  }

  *saved_path = strdup_safe(*save_result);
  if (*saved_path == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  clear_last_error(client);
  return 0;
}

int mygramclient_load(MygramClient_C* client, const char* filepath, char** loaded_path) {
  if (loaded_path != nullptr) {
    *loaded_path = nullptr;
  }
  if (client == nullptr || client->client == nullptr || filepath == nullptr || loaded_path == nullptr) {
    return invalid_argument(client, "Invalid argument: client, filepath, and loaded_path must not be NULL");
  }

  auto load_result = client->client->Load(filepath);

  if (!load_result) {
    set_last_error(client, load_result.error());
    return -1;
  }

  *loaded_path = strdup_safe(*load_result);
  if (*loaded_path == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  clear_last_error(client);
  return 0;
}

int mygramclient_replication_status(MygramClient_C* client, MygramReplicationStatus_C** status) {
  if (status != nullptr) {
    *status = nullptr;
  }
  if (client == nullptr || client->client == nullptr || status == nullptr) {
    return invalid_argument(client, "Invalid argument: client and status must not be NULL");
  }

  auto repl_result = client->client->GetReplicationStatus();
  if (!repl_result) {
    set_last_error(client, repl_result.error());
    return -1;
  }

  const auto& repl = *repl_result;

  auto* out = static_cast<MygramReplicationStatus_C*>(malloc(sizeof(MygramReplicationStatus_C)));
  if (out == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }

  // Initialize all pointer fields to NULL up front so partial failure
  // below leaves the struct in a state safe to free.
  out->gtid = nullptr;
  out->status_str = nullptr;
  out->running = repl.running ? 1 : 0;
  out->processed_events = repl.processed_events;
  out->queue_size = repl.queue_size;

  out->gtid = strdup_safe(repl.gtid);
  if (out->gtid == nullptr) {
    free(out);
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }

  out->status_str = strdup_safe(repl.status_str);
  if (out->status_str == nullptr) {
    free(out->gtid);
    free(out);
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }

  *status = out;
  clear_last_error(client);
  return 0;
}

void mygramclient_free_replication_status(MygramReplicationStatus_C* status) {
  if (status == nullptr) {
    return;
  }
  free(status->gtid);
  free(status->status_str);
  free(status);
}

int mygramclient_replication_stop(MygramClient_C* client) {
  return ForwardVoid(client, [](MygramClient& c) { return c.StopReplication(); });
}

int mygramclient_replication_start(MygramClient_C* client) {
  return ForwardVoid(client, [](MygramClient& c) { return c.StartReplication(); });
}

int mygramclient_debug_on(MygramClient_C* client) {
  return ForwardVoid(client, [](MygramClient& c) { return c.EnableDebug(); });
}

int mygramclient_debug_off(MygramClient_C* client) {
  return ForwardVoid(client, [](MygramClient& c) { return c.DisableDebug(); });
}

int mygramclient_send_command(MygramClient_C* client, const char* command, char** response) {
  if (response != nullptr) {
    *response = nullptr;
  }
  if (client == nullptr || client->client == nullptr || command == nullptr || response == nullptr) {
    return invalid_argument(client, "Invalid argument: client, command, and response must not be NULL");
  }

  auto result = client->client->SendCommand(command);
  if (!result) {
    set_last_error(client, result.error());
    return -1;
  }

  *response = strdup_safe(*result);
  if (*response == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  clear_last_error(client);
  return 0;
}

const char* mygramclient_get_last_error(const MygramClient_C* client) {
  if (client == nullptr) {
    return "Invalid client handle";
  }
  thread_local std::string error_snapshot;
  try {
    std::lock_guard<std::mutex> lock(client->error_mutex);
    error_snapshot = client->last_error;
    return error_snapshot.c_str();
  } catch (...) {
    return "Unable to copy client error";
  }
}

int mygramclient_get_last_error_code(const MygramClient_C* client) {
  if (client == nullptr) {
    return static_cast<int>(ErrorCode::kUnknown);
  }

  std::lock_guard<std::mutex> lock(client->error_mutex);
  return client->last_error_code;
}

void mygramclient_free_document(MygramDocument_C* doc) {
  if (doc == nullptr) {
    return;
  }

  free(doc->primary_key);
  free_c_string_array(doc->field_keys, doc->field_count);
  free_c_string_array(doc->field_values, doc->field_count);
  free(doc);
}

void mygramclient_free_server_info(MygramServerInfo_C* info) {
  if (info == nullptr) {
    return;
  }

  free(info->version);
  free_c_string_array(info->tables, info->table_count);
  free(info);
}

void mygramclient_free_string(char* str) {
  free(str);
}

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

#undef mygramclient_create
#undef mygramclient_create_v2
#undef mygramclient_destroy
#undef mygramclient_connect
#undef mygramclient_disconnect
#undef mygramclient_is_connected
#undef mygramclient_get
#undef mygramclient_info
#undef mygramclient_get_config
#undef mygramclient_set_variable
#undef mygramclient_show_variables
#undef mygramclient_cache_clear
#undef mygramclient_cache_stats
#undef mygramclient_cache_enable
#undef mygramclient_cache_disable
#undef mygramclient_optimize
#undef mygramclient_sync
#undef mygramclient_sync_status
#undef mygramclient_sync_stop
#undef mygramclient_dump_info
#undef mygramclient_dump_status
#undef mygramclient_dump_verify
#undef mygramclient_save
#undef mygramclient_load
#undef mygramclient_replication_status
#undef mygramclient_free_replication_status
#undef mygramclient_replication_stop
#undef mygramclient_replication_start
#undef mygramclient_debug_on
#undef mygramclient_debug_off
#undef mygramclient_send_command
#undef mygramclient_get_last_error
#undef mygramclient_get_last_error_code
#undef mygramclient_free_document
#undef mygramclient_free_server_info
#undef mygramclient_free_string
#undef mygramclient_parse_search_expression
#undef mygramclient_parse_search_expression_ex
#undef mygramclient_convert_search_expression
#undef mygramclient_convert_search_expression_ex
#undef mygramclient_free_parsed_expression

extern "C" {

MygramClient_C* mygramclient_create(const MygramClientConfig_C* config) {
  return c_api_guard<MygramClient_C*>(nullptr, nullptr, [&]() { return mygramclient_create_impl(config); });
}

MygramClient_C* mygramclient_create_v2(const MygramClientConfigV2_C* config) {
  return c_api_guard<MygramClient_C*>(nullptr, nullptr, [&]() { return mygramclient_create_v2_impl(config); });
}

void mygramclient_destroy(MygramClient_C* client) {
  c_api_guard_void(nullptr, [&]() { mygramclient_destroy_impl(client); });
}

DEFINE_C_INT_WRAPPER(mygramclient_connect, client, (client), MygramClient_C* client)

void mygramclient_disconnect(MygramClient_C* client) {
  c_api_guard_void(client, [&]() { mygramclient_disconnect_impl(client); });
}

int mygramclient_is_connected(const MygramClient_C* client) {
  return c_api_guard(const_cast<MygramClient_C*>(client), 0, [&]() { return mygramclient_is_connected_impl(client); });
}

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_get, client, doc, (client, table, primary_key, doc),
                                 MygramClient_C* client, const char* table, const char* primary_key,
                                 MygramDocument_C** doc)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_info, client, info, (client, info), MygramClient_C* client,
                                 MygramServerInfo_C** info)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_get_config, client, config_str, (client, config_str),
                                 MygramClient_C* client, char** config_str)

DEFINE_C_INT_WRAPPER(mygramclient_set_variable, client, (client, name, value), MygramClient_C* client, const char* name,
                     const char* value)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_show_variables, client, response, (client, like_pattern, response),
                                 MygramClient_C* client, const char* like_pattern, char** response)

DEFINE_C_INT_WRAPPER(mygramclient_cache_clear, client, (client, table), MygramClient_C* client, const char* table)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_cache_stats, client, response, (client, response), MygramClient_C* client,
                                 char** response)
DEFINE_C_INT_WRAPPER(mygramclient_cache_enable, client, (client), MygramClient_C* client)
DEFINE_C_INT_WRAPPER(mygramclient_cache_disable, client, (client), MygramClient_C* client)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_optimize, client, response, (client, table, response),
                                 MygramClient_C* client, const char* table, char** response)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_sync, client, response, (client, table, response), MygramClient_C* client,
                                 const char* table, char** response)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_sync_status, client, response, (client, response), MygramClient_C* client,
                                 char** response)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_sync_stop, client, response, (client, table, response),
                                 MygramClient_C* client, const char* table, char** response)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_dump_info, client, response, (client, filepath, response),
                                 MygramClient_C* client, const char* filepath, char** response)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_dump_status, client, response, (client, response), MygramClient_C* client,
                                 char** response)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_dump_verify, client, response, (client, filepath, response),
                                 MygramClient_C* client, const char* filepath, char** response)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_save, client, saved_path, (client, filepath, saved_path),
                                 MygramClient_C* client, const char* filepath, char** saved_path)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_load, client, loaded_path, (client, filepath, loaded_path),
                                 MygramClient_C* client, const char* filepath, char** loaded_path)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_replication_status, client, status, (client, status),
                                 MygramClient_C* client, MygramReplicationStatus_C** status)

void mygramclient_free_replication_status(MygramReplicationStatus_C* status) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_replication_status_impl(status); });
}

DEFINE_C_INT_WRAPPER(mygramclient_replication_stop, client, (client), MygramClient_C* client)
DEFINE_C_INT_WRAPPER(mygramclient_replication_start, client, (client), MygramClient_C* client)
DEFINE_C_INT_WRAPPER(mygramclient_debug_on, client, (client), MygramClient_C* client)
DEFINE_C_INT_WRAPPER(mygramclient_debug_off, client, (client), MygramClient_C* client)
DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_send_command, client, response, (client, command, response),
                                 MygramClient_C* client, const char* command, char** response)

const char* mygramclient_get_last_error(const MygramClient_C* client) {
  return c_api_guard<const char*>(const_cast<MygramClient_C*>(client), "C API exception",
                                  [&]() { return mygramclient_get_last_error_impl(client); });
}

int mygramclient_get_last_error_code(const MygramClient_C* client) {
  return c_api_guard(const_cast<MygramClient_C*>(client), static_cast<int>(ErrorCode::kClientCommandFailed),
                     [&]() { return mygramclient_get_last_error_code_impl(client); });
}

void mygramclient_free_document(MygramDocument_C* doc) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_document_impl(doc); });
}

void mygramclient_free_server_info(MygramServerInfo_C* info) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_server_info_impl(info); });
}

void mygramclient_free_string(char* str) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_string_impl(str); });
}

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
