# クライアントAPIの機能対応

CクライアントとC++クライアントは同じwire protocolを使用します。明示的なAPI対応が必要な機能については、次の表を公開契約とします。

| 機能 | C++ API | C API |
| --- | --- | --- |
| リテラル検索 | `Search` | `mygramclient_search` |
| グループ化・boolean式 | `SearchRaw` | `mygramclient_search_raw` |
| ハイライト付きグループ化・boolean式 | `SearchRawWithHighlights` | `mygramclient_search_raw_with_highlights` |
| web式のlossless変換 | `ConvertSearchExpression` | `mygramclient_convert_search_expression` |
| 式解析の失敗診断 | typed `Error` | `mygramclient_parse_search_expression_ex` / `mygramclient_convert_search_expression_ex` |
| 型付きliteral/boolean/match-all mode、比較filterとIS NULL filter、fuzzy、highlight | `Search(..., SearchOptions)` | `mygramclient_search_with_options` |
| query modeとfilterを指定する型付きCOUNT | `Count(..., CountOptions)` | `mygramclient_count_with_options` |
| facetのpaginationとdistinct値総数 | `Facet(..., offset)` / `FacetResponse::total_count` | `mygramclient_facet_paged` / `MygramFacetResult_C::total_count` |
| TCP host、port、要求timeout、受信buffer | `ClientConfig` | `MygramClientConfig_C` または `MygramClientConfigV2_C` |
| Unix domain socket | `ClientConfig::unix_socket_path` | `MygramClientConfigV2_C::unix_socket_path` |
| 接続timeout | `ClientConfig::connect_timeout_ms` | `MygramClientConfigV2_C::connect_timeout_ms` |
| 非同期DUMP SAVE完了timeout | `ClientConfig::dump_save_timeout_ms` | `MygramClientConfigV2_C::dump_save_timeout_ms` |
| DUMP LOAD / VERIFY timeout | `ClientConfig::dump_load_timeout_ms` / `dump_verify_timeout_ms` | 対応するV2 field |
| OPTIMIZE timeout | `ClientConfig::optimize_timeout_ms` | `MygramClientConfigV2_C::optimize_timeout_ms` |
| 応答frameの最大size | `ClientConfig::max_response_bytes` | `MygramClientConfigV2_C::max_response_bytes` |

利用者が入力した通常の文字列には `Search` を使用してください。`AND`、`FILTER`、`LIMIT` などの単独予約語は自動的に引用されます。`alpha AND (xqz OR jkv)` のような意図的な式を型付きfilter、sort、fuzzy、highlightと組み合わせる場合は、`SearchOptions::query_mode` に `QueryMode::kBoolean` を設定します。`SearchRaw` は式だけを渡す簡潔なAPIとして残ります。

`QueryMode::kMatchAll`（Cでは `MYGRAM_QUERY_MATCH_ALL`）は検索式を送りません。対象は索引されたすべての行で、filterで絞り込み、`NOT` 語に一致する行を除きます。`and_terms` は検索語として働きます。`query` は空にしてください（Cでは `NULL` または `""`）。highlight、fuzzy、`_score` によるsortは検索語を必要とするため、これらを指定したmatch-all検索は送信前に `kClientInvalidArgument` で失敗します。literal modeとboolean modeでは、空または空白だけの `query` も同じく送信前に失敗します。`Search`、`Count`、`SearchWithHighlights`、`SearchRaw`、`SearchRawWithHighlights` でも同じです。行を一覧するにはmatch-all modeを使用してください。

`FilterOp::kIsNull` / `kIsNotNull`（Cでは `MYGRAM_FILTER_IS_NULL` / `MYGRAM_FILTER_IS_NOT_NULL`）は `FILTER <col> IS NULL` / `IS NOT NULL` を送り、`value` は空にします（Cでは `NULL` または `""`）。`IS NULL` はその列に値を格納していない行に一致します。取り込み時に型変換できなかった値の行も含みます。

`CountOptions` はCOUNTの節（`query_mode`、`and_terms`、`not_terms`、型付き `filters`）を持ちます。options overloadは `CountOptions` 型の引数だけを受け付けるので、`Count(table, query, {})` は従来どおりterm vectorを取るoverloadに解決されます。Cでは `MygramCountOptions_C` と `mygramclient_count_with_options` を使用します。構造体をゼロ初期化し、`struct_size` を設定してください。

## 各surfaceの検索semantics

typed clientとHTTPはリテラル検索が既定です。boolean syntaxは常に明示的に
選ぶため、applicationがsurfaceを変更しても `alpha AND beta` の意味は
変わりません。

| Surface | リテラルtext | Boolean式 | Filter / fuzzy / highlight |
| --- | --- | --- | --- |
| TCP | 検索tokenをquote | quoteしない式 | protocol clause |
| HTTP | `"mode": "literal"`（既定） | `"mode": "boolean"` | JSON field |
| C++ | `Search` | `SearchRaw` | `SearchOptions` |
| C | `mygramclient_search` | `mygramclient_search_raw` | `MygramSearchOptions_C` |
| `mygram-cli` | 利用者が protocol text 内で引用符を付ける | protocol Boolean 式 | protocol clause |

`mygram-cli` は入力した command 行、および単発実行時に空白で連結した引数を入力どおり server へ送ります。quote は代行しません。引数中の tab は空白に置き換え、その他の制御 byte は取り除きます。`DUMP SAVE` の path は型付きの save 呼び出しを経由します。path は server と同じ規則で読み取ります。空でない最後の token を path とし、server と同じ escape 規則で decode します。`-` で始まる flag を含む行は入力どおり送り、server がエラーを返します。

C options APIでは `MygramSearchOptions_C` をゼロ初期化し、`struct_size` を
設定してください。`limit == 0` はserver既定値を使います。ゼロ既定の
`MYGRAM_QUERY_LITERAL` はliteral検索を維持し、boolean式には
`MYGRAM_QUERY_BOOLEAN` を指定します。ゼロ既定の `sort_desc` は他の検索entry pointと同じく
主キー降順で、負の値を指定すると昇順になります。比較filterは `=`、`!=`、`>`、`>=`、
`<`、`<=`、`IS NULL`、`IS NOT NULL` を、fuzzy distanceは1または2を指定できます。

facet navigationでは、C++ callerは `Facet` の最後の引数に `offset` を渡します。
C callerは `mygramclient_facet_paged`、AND/NOT/FILTER clauseも必要な場合は
`mygramclient_facet_advanced_paged` を使用します。`facets.size()` / `count` は
返却page内の値数、`total_count` はOFFSET/LIMIT適用前のdistinct値総数です。
既存のC facet関数も残り、offset 0として動作します。

standaloneのC式helperはclient handleを取りません。具体的な解析診断が必要な場合は
`_ex` variantを使用してください。失敗時の `diagnostic` はallocateされるため、
`mygramclient_free_string` で解放します。既存関数はABI互換の診断なしwrapperとして
残ります。

新しいCプログラムではsize/version付き設定を使用します。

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

Unix domain socketを使う場合は `unix_socket_path` を設定します。この設定はTCPのhost/portより優先されます。`timeout_ms` は部分受信ごとに延長されない通常command全体の期限です。`connect_timeout_ms` は接続確立の期限を要求実行から分離します。DUMP SAVE、DUMP LOAD、DUMP VERIFY、OPTIMIZEには、通常要求より長時間かかり得るため操作別の期限があります。`max_response_bytes` は1 response frameの上限です。V2のゼロfieldはC++クライアントの既定値を使用し、C++ APIで操作別timeoutをゼロにすると `timeout_ms` へfallbackします。従来の `MygramClientConfig_C` と `mygramclient_create` はABI互換のまま残り、元のTCP設定を引き続き利用できます。

`timeout_ms == 0` と `recv_buffer_size == 0` はC/C++の両APIで既定値を
選びます。16 MiBを超える受信bufferは16 MiBにclampされます。

platformのsocket addressのbufferを超える長さの `unix_socket_path` は、
別のsocketを指しかねない短い名前へ切り詰めるのではなく、`Connect()` が
`kClientInvalidArgument` とそのpathを名指すmessageで拒否します。上限は
macOSで103 byte、Linuxで107 byteです。

C handleはthread間で共有できます。接続lifecycle callとcommandはhandle上で
直列化され、disconnectは実行中commandをcancelせず完了まで待ちます。別threadが
handleを使用中に `mygramclient_destroy()` を呼ばないでください。error stateは
同期されますがhandleごとで、最後に書き込んだthreadが優先されます。handleを共有する
threadは互いのerrorを読む可能性があるため、各threadが自分のerrorを必要とする場合は
threadごとにhandleを持たせてください。`mygramclient_get_last_error()` は同じthreadが
次にgetterを呼ぶまで有効なthread-local snapshotを返します。失敗し得るoperationは、書き込み
可能なpointer out-parameterを事前に `NULL`、numeric outputを0に初期化します。

`SendCommand` と `mygramclient_send_command` は、送信したcommandに応じて応答を
区切り、応答を1つだけ読み取ります。応答が途中で切れることはありません。socketに
残る唯一のbyte列は、distinct-value総数を持たない `OK FACET` headerの応答に続く
末尾のCRLFで、次の読み取りが先頭の空行として読み飛ばします。これらで送った `DEBUG ON` / `DEBUG OFF` も
`EnableDebug` / `DisableDebug` と同じく追跡されます。DUMP LOAD、DUMP VERIFY、
OPTIMIZEの期限を選ぶkeywordは大文字小文字を区別せずに照合します。

serverに `api.admin_token` が設定されている場合、管理commandの前に `AUTH` が必要です。
専用のmethodはC++にもCにもありません。認証は接続ごとに保持されるため、接続するたびに
`SendCommand` または `mygramclient_send_command` で `AUTH <token>` を送ってください。
この2つのcallは `ERROR` 応答も文字列として返し、call自体は成功します。応答が
`OK AUTHENTICATED` であることを確認してください。C++では `ParseServerErrorResponse` で
`ERROR` 応答を `Error` に変換できます。

`ReplicationStatus` と `MygramReplicationStatus_C` が持つのは、状態（`running`、
`stopped`、`failed`、`not_configured` のいずれか）、現在のGTID、処理済みevent数、queueの
長さです。error関連のfield（`crc_errors`、`schema_incompatible`、`last_error_code`、
`last_error`）と最終適用時刻は、`REPLICATION STATUS` の生の応答から読み取ってください。

C APIが返す文字列はNUL終端で、長さを持ちません。値そのものにNUL byteを含む
primary key、field値、snippetは最初のNULで切れて見えます。callは成功を返すため、
異なるkeyが同じに見えることがあります。C++ APIは値全体を返します。Cからは
`mygramclient_send_command` を使うと、`SEARCH` のkeyと `GET` の値をescape済みの
wire形式で受け取れます。NUL byteは `\x00` と表記されます。

`Sync` は、大文字小文字を問わず `status` または `stop` という名前のtableを拒否します。
serverがこの2語を `SYNC` のsubcommandとして読むためです。

V2には将来fieldを末尾追加できます。呼び出し側は構造体をゼロ初期化し、自身が認識するsizeを `struct_size` に設定してください。libraryはそのsizeを越えるfieldを無視し、未知のversionまたは元のV2 prefixより短い構造体を拒否します。

C/C++のconnect、search、result走査を一通り示すexampleは
`share/doc/mygramdb/examples/client` にinstallされます。同梱の
`CMakeLists.txt` はinstall済み `MygramDBClient` packageを直接使用します。
