# Client API parity

The C and C++ clients use the same wire protocol. The table below is the public parity contract for features that need explicit API support.

| Capability | C++ API | C API |
| --- | --- | --- |
| Literal search | `Search` | `mygramclient_search` |
| Grouped/boolean expression | `SearchRaw` | `mygramclient_search_raw` |
| Grouped/boolean expression with highlights | `SearchRawWithHighlights` | `mygramclient_search_raw_with_highlights` |
| Lossless web-expression conversion | `ConvertSearchExpression` | `mygramclient_convert_search_expression` |
| Expression failure diagnostics | typed `Error` | `mygramclient_parse_search_expression_ex` / `mygramclient_convert_search_expression_ex` |
| Typed literal/boolean/match-all mode, comparison and IS NULL filters, fuzzy, highlight | `Search(..., SearchOptions)` | `mygramclient_search_with_options` |
| Typed COUNT with query mode and filters | `Count(..., CountOptions)` | `mygramclient_count_with_options` |
| Paginated facets and total distinct value count | `Facet(..., offset)` / `FacetResponse::total_count` | `mygramclient_facet_paged` / `MygramFacetResult_C::total_count` |
| TCP host, port, request timeout, receive buffer | `ClientConfig` | `MygramClientConfig_C` or `MygramClientConfigV2_C` |
| Unix domain socket | `ClientConfig::unix_socket_path` | `MygramClientConfigV2_C::unix_socket_path` |
| Connection timeout | `ClientConfig::connect_timeout_ms` | `MygramClientConfigV2_C::connect_timeout_ms` |
| Asynchronous DUMP SAVE completion timeout | `ClientConfig::dump_save_timeout_ms` | `MygramClientConfigV2_C::dump_save_timeout_ms` |
| DUMP LOAD / VERIFY timeout | `ClientConfig::dump_load_timeout_ms` / `dump_verify_timeout_ms` | Matching V2 fields |
| OPTIMIZE timeout | `ClientConfig::optimize_timeout_ms` | `MygramClientConfigV2_C::optimize_timeout_ms` |
| Maximum response frame size | `ClientConfig::max_response_bytes` | `MygramClientConfigV2_C::max_response_bytes` |

Use `Search` for literal user text. It quotes standalone reserved words such as `AND`, `FILTER`, and `LIMIT`. Set `SearchOptions::query_mode` to `QueryMode::kBoolean` when an intentional expression such as `alpha AND (xqz OR jkv)` must be combined with typed filters, sorting, fuzzy search, or highlights. `SearchRaw` remains the compact expression-only API.

`QueryMode::kMatchAll` (C: `MYGRAM_QUERY_MATCH_ALL`) sends no search expression. The query covers every indexed row narrowed by the filters, with rows matching a `NOT` term removed, and `and_terms` act as the search terms. It requires an empty `query` (C: `NULL` or `""`). Highlight, fuzzy and a `_score` sort need search text, so match-all searches carrying them fail with `kClientInvalidArgument` before anything is sent. In literal and boolean modes an empty or whitespace-only `query` fails the same way, as it does through `Search`, `Count`, `SearchWithHighlights`, `SearchRaw` and `SearchRawWithHighlights`; list rows with match-all mode instead.

`FilterOp::kIsNull` / `kIsNotNull` (C: `MYGRAM_FILTER_IS_NULL` / `MYGRAM_FILTER_IS_NOT_NULL`) send `FILTER <col> IS NULL` / `IS NOT NULL` and take an empty `value` (C: `NULL` or `""`). `IS NULL` matches rows storing no value for the column, including values that could not be converted at ingest.

`CountOptions` carries the COUNT clauses: `query_mode`, `and_terms`, `not_terms` and typed `filters`. The options overload accepts only a `CountOptions` argument, so `Count(table, query, {})` still selects the term-vector overload. The C counterpart is `MygramCountOptions_C` with `mygramclient_count_with_options`; zero-initialize it and set `struct_size`.

## Search semantics across surfaces

Literal text is the default for typed clients and HTTP. Boolean syntax is always
an explicit choice, so `alpha AND beta` does not change meaning when an
application moves between surfaces.

| Surface | Literal text | Boolean expression | Filters / fuzzy / highlight |
| --- | --- | --- | --- |
| TCP | quote the search token | unquoted expression | protocol clauses |
| HTTP | `"mode": "literal"` (default) | `"mode": "boolean"` | JSON fields |
| C++ | `Search` | `SearchRaw` | `SearchOptions` |
| C | `mygramclient_search` | `mygramclient_search_raw` | `MygramSearchOptions_C` |
| `mygram-cli` | caller quotes the protocol token | protocol Boolean expression | protocol clauses |

`mygram-cli` sends each command line, and the space-joined arguments of a
single command, to the server as typed; it quotes nothing on your behalf. In
arguments a tab becomes a space and other control bytes are dropped. A
`DUMP SAVE` path goes through the typed save call and is read as the server
reads it: the last non-empty token, decoded with the server's escape set. A
line carrying a `-` flag is sent as typed, so the server rejects it.

For the C options API, zero-initialize `MygramSearchOptions_C`, set
`struct_size`, and use `limit == 0` for the server default. The zero default
`MYGRAM_QUERY_LITERAL` preserves literal search; select `MYGRAM_QUERY_BOOLEAN`
for a boolean expression. The zero default `sort_desc` sorts primary keys
descending like every other search entry point; a negative value sorts
ascending. Comparison filters support `=`, `!=`, `>`, `>=`,
`<`, and `<=`, plus `IS NULL` and `IS NOT NULL`; fuzzy distance is 1 or 2.

For facet navigation, C++ callers pass `offset` as the final `Facet` argument.
C callers use `mygramclient_facet_paged`, or
`mygramclient_facet_advanced_paged` when AND/NOT/FILTER clauses are required.
`facets.size()` / `count` is the number of values in the returned page, while
`total_count` is the distinct value count before OFFSET and LIMIT. The original
C facet functions remain available and use offset zero.

The standalone C expression helpers do not take a client handle. Use their
`_ex` variants when a concrete parse diagnostic is required; on failure the
`diagnostic` output is allocated and must be released with
`mygramclient_free_string`. The original functions remain as ABI-compatible
diagnostic-free wrappers.

New C programs should use the size/versioned configuration:

```c
MygramClientConfigV2_C config = {0};
config.struct_size = sizeof(config);
config.version = MYGRAMCLIENT_CONFIG_V2_VERSION;
config.host = "127.0.0.1";
config.port = 11016;
config.timeout_ms = 5000;
config.connect_timeout_ms = 3000;
config.dump_save_timeout_ms = 600000;
config.dump_load_timeout_ms = 600000;
config.dump_verify_timeout_ms = 600000;
config.optimize_timeout_ms = 600000;
config.max_response_bytes = 64 * 1024 * 1024;

MygramClient_C *client = mygramclient_create_v2(&config);
```

Set `unix_socket_path` to use a Unix domain socket; it takes precedence over the TCP host and port. `timeout_ms` is a total ordinary-command deadline, not a timeout reset by each partial receive. `connect_timeout_ms` separates connection establishment from request execution. DUMP SAVE, DUMP LOAD, DUMP VERIFY, and OPTIMIZE have operation-specific deadlines because they can legitimately exceed an ordinary request timeout. `max_response_bytes` bounds one response frame. A zero V2 field uses the C++ client default; a zero operation-specific C++ field falls back to `timeout_ms`. The legacy `MygramClientConfig_C` and `mygramclient_create` remain ABI-compatible and support the original TCP fields.

`timeout_ms == 0` and `recv_buffer_size == 0` select the defaults on both the C
and C++ APIs. Receive buffers larger than 16 MiB are clamped to 16 MiB.

A `unix_socket_path` longer than the platform's socket address buffer is
rejected by `Connect()` with `kClientInvalidArgument` and a message naming the
path, rather than truncated to a shorter name that may belong to another
socket. The limit is 103 bytes on macOS and 107 on Linux.

A C handle may be shared between threads. Connection lifecycle calls and
commands are serialized on the handle; disconnect waits for an in-flight
command to finish and does not cancel it. Do not call `mygramclient_destroy()`
while another thread is using the handle. Its error state is synchronized but
per handle, and the last writer wins: threads sharing a handle may read each
other's error, so give each thread its own handle when it needs its own error.
`mygramclient_get_last_error()` returns a thread-local snapshot valid until the
same thread calls that getter again. Every writable out-parameter is initialized
to `NULL` (or zero for numeric outputs) before an operation that can fail.

`SendCommand` and `mygramclient_send_command` read exactly one reply, framed
by the command that was sent, so a reply is never cut short. The one byte
sequence left on the socket is the trailing CRLF after an `OK FACET` reply whose
header omits the distinct-value total; the next read skips it as a leading
blank line. A `DEBUG ON` or `DEBUG OFF` sent through them is tracked the same
way as `EnableDebug` / `DisableDebug`. Keywords that select the DUMP LOAD,
DUMP VERIFY and OPTIMIZE deadlines are matched case-insensitively.

When the server has `api.admin_token` set, administrative commands need `AUTH`
first. Neither API has a method for it: send `AUTH <token>` through
`SendCommand` or `mygramclient_send_command` after every connect, because the
server keeps the authentication per connection. These two calls return an
`ERROR` reply as text and report success, so check that the reply is
`OK AUTHENTICATED`; in C++, `ParseServerErrorResponse` turns an `ERROR` reply
into an `Error`.

`ReplicationStatus` and `MygramReplicationStatus_C` carry the state (`running`,
`stopped`, `failed` or `not_configured`), the current GTID, the processed event
count and the queue size. The error fields (`crc_errors`, `schema_incompatible`,
`last_error_code`, `last_error`) and the last-applied times are only in the raw
reply to `REPLICATION STATUS`.

C result strings are NUL-terminated and carry no length. A primary key, field
value or snippet that itself contains a NUL byte appears cut at the first one,
and the call still succeeds, so two different keys can look equal. The C++ API
returns such values whole. From C, `mygramclient_send_command` returns `SEARCH`
keys and `GET` values in their escaped wire form, where the byte reads as `\x00`.

`Sync` rejects a table named `status` or `stop` in any letter case, because the
server reads those words as `SYNC` subcommands.

Future V2 fields may be appended. A caller must initialize the structure to zero and set `struct_size` to the size it knows. The library ignores fields beyond that size and rejects unknown version values or a structure shorter than the original V2 prefix.

Complete C and C++ connect/search/result-iteration examples are installed under
`share/doc/mygramdb/examples/client`. Their `CMakeLists.txt` builds directly
against the installed `MygramDBClient` package.
