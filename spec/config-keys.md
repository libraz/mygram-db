# Configuration Keys

This file is normative for MygramDB's configuration surface. It describes what the code does today: the keys the parser accepts, the exact defaults it produces, the ranges it enforces, and which keys can be changed while the server is running. Changing a default, widening or narrowing a range, or moving a key between the startup-only and runtime-mutable classes is a surface change.

Configuration is loaded from a YAML (`.yaml`, `.yml`) or JSON (`.json`) file. Format is chosen by extension; an unrecognized extension is tried as YAML and then as JSON (`src/config/config_loader.cpp`). YAML is converted to JSON before anything else, so YAML and JSON accept exactly the same key set (`src/config/config_yaml.cpp`). An unquoted YAML scalar is a boolean when it is `true` or `false` and a number when it is a decimal integer, decimal fraction or exponent form such as `1e-3`; anything else, including hexadecimal, octal, `.inf`, `.nan`, `True` and `yes`, is a string. A quoted scalar is always a string. Every configuration is validated against a JSON Schema that is compiled into the binary from `src/config/config-schema.json` (`src/config/CMakeLists.txt`); this happens for every load and cannot be turned off.

The root object requires `tables`; `mysql` is optional because connection values may come from environment variables. Startup still requires a non-empty effective `mysql.user` and `mysql.database`. Unknown top-level keys are rejected. Every object in the schema sets `additionalProperties: false`, so a misspelled key anywhere is a hard startup failure rather than a silently ignored value.

## Reading the tables

| Column | Meaning |
|---|---|
| Key | Fully qualified dotted path. `tables[]` denotes a per-table array element. |
| Type | Type as enforced by the schema. |
| Valid range / allowed values | Schema constraint, plus any additional constraint the parser applies. |
| Default | The value the code produces when the key is absent. |
| Mutability | `startup-only` or `runtime-mutable`. `unread` marks a key that is parsed and stored but never consumed by any component (see [Unread keys](#unread-keys)). |
| Validated where | Where the value is constrained. `src/config/config-schema.json` alone means schema-only, enforced by `src/config/config_validator.cpp`. |

Runtime mutation is available through the variable surface. The mutable set is an explicit allowlist at `src/config/runtime_variable_manager.cpp`; every other key is readable but rejects mutation with error 1009 `kConfigVariableNotMutable`, "immutable (requires restart)". A name that is not a configuration key at all is rejected with 1008 `kConfigUnknownVariable` (`src/config/runtime_variable_manager.cpp`), and a rejected value for a mutable key with 1004 `kConfigInvalidValue`. When the server was started with `--schema`, a `SET` is accepted only if the whole configuration it would leave behind, with every assignment of that `SET` applied, passes that schema.

## `mysql`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `mysql.host` | string | any | `127.0.0.1` | startup-only | `src/config/config-schema.json` |
| `mysql.port` | integer | 1–65535 | `3306` | startup-only | `src/config/config-schema.json`, env path `src/config/config_mysql.cpp` |
| `mysql.user` | string | minLength 1; must be non-empty after environment override | (none — required from file or environment) | startup-only | `src/config/config_mysql.cpp` |
| `mysql.password` | string | any | `""` | startup-only | `src/config/config-schema.json` |
| `mysql.database` | string | minLength 1, no NUL; must be a quotable SQL identifier | (none — required) | startup-only | `src/config/config_mysql.cpp`, `src/utils/sql_utils.cpp` |
| `mysql.use_gtid` | boolean | `true` only | `true` | startup-only · unread | `src/config/config_mysql.cpp` |
| `mysql.binlog_format` | string | `ROW` only | `ROW` | startup-only · unread | `src/config/config_mysql.cpp` |
| `mysql.binlog_row_image` | string | `FULL` only | `FULL` | startup-only · unread | `src/config/config_mysql.cpp` |
| `mysql.connect_timeout_ms` | integer | 100–60000 | `3000` | startup-only | `src/config/config-schema.json` |
| `mysql.read_timeout_ms` | integer | 1000–86400000 | `3600000` | startup-only | `src/config/config-schema.json` |
| `mysql.write_timeout_ms` | integer | 1000–86400000 | `3600000` | startup-only | `src/config/config-schema.json` |
| `mysql.session_timeout_sec` | integer | 60–86400 | `3600` | startup-only | `src/config/config-schema.json` |
| `mysql.ssl_enable` | boolean | — | `false` | startup-only | `src/config/config-schema.json` |
| `mysql.ssl_ca` | string | no `..` component, no NUL; required when `ssl_enable` and `ssl_verify_server_cert` are both true | `""` | startup-only | `src/config/config_mysql.cpp` |
| `mysql.ssl_cert` | string | no `..` component, no NUL | `""` | startup-only | `src/config/config_mysql.cpp` |
| `mysql.ssl_key` | string | no `..` component, no NUL | `""` | startup-only | `src/config/config_mysql.cpp` |
| `mysql.ssl_verify_server_cert` | boolean | — | `true` | startup-only | `src/config/config-schema.json` |
| `mysql.ignored_ddl_prefixes` | string[] | each entry non-empty, no `;`, first word one of `ALTER`, `ANALYZE`, `CHECK`, `CREATE`, `DROP`, `OPTIMIZE`, `RENAME`, `REPAIR`, `TRUNCATE` | `[]` | startup-only | `src/config/config_mysql.cpp` |
| `mysql.datetime_timezone` | string | `^[+-](0[0-9]\|1[0-4]):[0-5][0-9]$` | `+00:00` | startup-only | `src/config/config-schema.json`, parsed at `src/config/config_mysql.cpp` |

`mysql.binlog_format` and `mysql.binlog_row_image` are assertions about the server, not settings sent to it. The parser rejects any value other than `ROW`/`FULL`, and the actual enforcement queries the live server (`src/mysql/connection_validator.cpp`). The configured values themselves are never used to drive behavior.

Startup, manual and automatic `SYNC`, and `--check-source` derive their MySQL connection settings from the same configuration. The connection uses `mysql.connect_timeout_ms`, `mysql.read_timeout_ms`, and `mysql.write_timeout_ms`, rounded up to whole seconds, as well as `mysql.session_timeout_sec`. Its TLS settings come from `mysql.ssl_enable`, `mysql.ssl_ca`, `mysql.ssl_cert`, `mysql.ssl_key`, and `mysql.ssl_verify_server_cert`. The binlog connection and the metadata connection beside it take the same settings except `mysql.read_timeout_ms`: they use the fixed read timeout `kBinlogReadTimeoutSec` (`src/mysql/binlog_reader_internal.h`). (`src/app/server_orchestrator.cpp`, `src/app/application.cpp`, `src/server/sync_snapshot_job.cpp`.)

### Server requirements

With replication enabled, startup checks the source and its configured tables before restoring a dump or opening the listeners. `--check-source` runs the same source and table checks. The reader checks source settings again on reconnect and reports the applicable error code on failure. See `README.md` for supported source versions. (`src/mysql/connection_validator.cpp`, `src/app/server_orchestrator.cpp`.)

| Requirement | Applies to | Code |
|---|---|---|
| `log_bin=ON` | both | `2008` |
| `gtid_mode=ON` (MariaDB: always on) | MySQL | `2006` |
| `binlog_format=ROW` | both | `2008` |
| `binlog_row_image=FULL` | both | `2008` |
| `binlog_row_metadata=FULL`, so TABLE_MAP events carry column names | both | `2008` |
| `binlog_checksum=CRC32`, so every event written from now on is integrity-checked | both | `2008` |
| no binlog compression: `binlog_transaction_compression` OFF (MySQL), `log_bin_compress` OFF (MariaDB) | both | `2008` |
| `binlog_row_value_options` without `PARTIAL_JSON` | MySQL | `2008` |
| `binlog_storage_engine` unset (the engine-integrated binary log has no per-event checksum) | MariaDB | `2008` |
| `log_replica_updates=ON` (MySQL) / `log_slave_updates=ON` (MariaDB) when the server is itself a replica | both | `2008` |

Whether the server is a replica is decided by `SHOW REPLICA STATUS` returning rows (MySQL) or by a non-empty `@@GLOBAL.gtid_slave_pos` (MariaDB: the SQL thread records every replicated GTID group there, in GTID and in file/position mode, and reading it needs no privilege). On MySQL the statement needs `REPLICATION CLIENT`; when it is refused, validation fails with the server's privilege error rather than assuming the server is not a replica. A MariaDB server that was once a replica keeps a non-empty `gtid_slave_pos`, so it is held to the same requirement. The required account grants are `REPLICATION SLAVE`, `REPLICATION CLIENT` and `SELECT` on the monitored schema.

The snapshot and metadata session is pinned to `time_zone='+00:00'` and an empty `sql_mode` (so `PAD_CHAR_TO_FULL_LENGTH` cannot pad `CHAR` values the binlog row image does not pad), and the initial snapshot runs under `REPEATABLE READ`. On MariaDB the snapshot position is the exact binlog position of the snapshot (`Binlog_snapshot_file`/`Binlog_snapshot_position` converted with `BINLOG_GTID_POS`); on MySQL it is the `gtid_executed` value read just before the snapshot opens.

Every MygramDB source connection tries to remove its session statement time limit after identifying the server flavor. It runs `SET SESSION max_execution_time = 0` on MySQL or `SET SESSION max_statement_time = 0` on MariaDB. The global value and other sessions are unaffected. If the source refuses the statement, the connection remains open and MygramDB logs `session_statement_limit_not_lifted` with the native error number (`src/mysql/connection.cpp`).

An enforced MySQL 3024 or MariaDB 1969 is reported as 2001, with a hint to exempt the account from the source or proxy limit. Automatic initial loading gives up on that table after this error. After correcting the limit, run `SYNC <table>`.

### Stream handling

Properties of how the reader consumes the binlog that an operator can observe (`src/mysql/binlog_reader_threads.cpp`, `src/mysql/binlog_reader_failures.cpp`, `src/mysql/binlog_stream.cpp`).

- **Checksum per file.** The source sends each binlog file with that file's own checksum algorithm, declared in its `FORMAT_DESCRIPTION_EVENT`. The reader verifies CRC32 frames and accepts frames of a file written with `binlog_checksum=NONE`, so a file written before the setting was changed still streams. A CRC32 mismatch, or an unknown algorithm byte, fails the frame and reconnects from the applied position.
- **Column metadata from TABLE_MAP.** Column names, signedness and ENUM/SET labels are read from the optional metadata of each `TABLE_MAP_EVENT`; no schema query is made. A `TABLE_MAP_EVENT` of a monitored table written without full row metadata (`binlog_row_metadata` was not `FULL`) stops replication with `2017`, because the event stays in the binlog as written; the message names `binlog_row_metadata=FULL`. Optional metadata that does not parse also stops a monitored table with `2017`; for a table that is not replicated, or whose rows its SYNC snapshot covers, the block is not read.
- **Name matching.** The reader reads `lower_case_table_names` from the source. With `0`, database and table names from the binlog match the configured names byte-exactly; with any other value they match ASCII case-insensitively. Row events and DDL statements follow the same rule.
- **Statement lexing.** A `QUERY_EVENT` is lexed under the `sql_mode` it was logged with: `ANSI_QUOTES` makes a double-quoted span an identifier, `NO_BACKSLASH_ESCAPES` makes a backslash in a string literal an ordinary character. When the status variables cannot be walked to the mode, the statement is judged under every combination and the strictest result applies. The source logs a stored-program definition (`CREATE`/`ALTER` of a `PROCEDURE`, `FUNCTION`, `TRIGGER`, `EVENT` or `PACKAGE`) as a single event, so from the definition's header the whole rest of the event is that definition: nothing in or after its body is classified (documented limit), and the event is one statement that is safe to ignore. Statements before the definition in the same event classify normally.
- **Unknown event types.** An event type this build does not recognize is skipped when its header carries `LOG_EVENT_IGNORABLE_F` (`0x80`), as the source's own replicas do; without the flag it stops replication with `2017`.
- **DDL that changes rows without row events.** Some statements remove or replace rows of a configured table and write no row event for them: partition and tablespace maintenance, `CREATE OR REPLACE TABLE`, and `ALTER IGNORE TABLE` as described next (`src/mysql/ddl_classifier.cpp`). Each stops replication with `2017` unless the table's SYNC snapshot covers it.
- **ALTER IGNORE.** `IGNORE` deletes every row that the new definition rejects. `ALTER IGNORE TABLE` on a configured table stops replication with `2017` unless every clause is one of:
  - `ADD COLUMN` that is nullable or has a default, without `KEY`, `PRIMARY KEY`, `UNIQUE`, `CHECK` or `REFERENCES`. The types `JSON` (implies a check) and `SERIAL` (implies a unique key), and any type the classifier does not know, also stop.
  - `DROP COLUMN` (a configured column stops with `2012`, see below)
  - `ADD INDEX` or `ADD KEY`, `DROP INDEX` or `DROP KEY`, `RENAME INDEX` or `RENAME KEY`
  - `ALTER COLUMN ... SET DEFAULT` or `DROP DEFAULT`
  - `RENAME TO` and `RENAME COLUMN`, which follow the rules for `ALTER TABLE` without `IGNORE`
  - `ADD PARTITION`
  - the table options `COMMENT` and `AUTO_INCREMENT`
  - `ALGORITHM` and `LOCK`, which choose how the statement runs

  Limitation: rows that already violate an existing `CHECK`, written with `check_constraint_checks=OFF`, can be deleted even by a listed clause, and replication does not stop for that.
- **Dropped or renamed tables.** `DROP TABLE` of a configured table, and `RENAME TABLE` or `ALTER TABLE ... RENAME [TO|AS|=]` that has a configured table as its old or new name, stop replication with `2012`; a renamed table is not followed. As in the two entries below, a statement that the table's SYNC snapshot covers does not stop it. A single binlog event that both truncates a configured table and changes its schema also stops with `2012` (`src/mysql/ddl_classifier.cpp`).
- **Dropped or replaced databases.** `DROP DATABASE` and MariaDB's `CREATE OR REPLACE DATABASE`, also written with `SCHEMA`, stop replication with `2012` when a configured table is in that database (`src/mysql/ddl_classifier.cpp`). MariaDB logs no `DROP` for a database it replaces, nor for its tables.
- **Dropped or renamed columns.** `ALTER TABLE` that drops or renames a configured column stops replication with `2012`, even when the same statement adds a column of that name, because the new values arrive without row events. A column dropped in one statement and added again in a later one also needs a `SYNC` of the table.
- **Rollback after rows.** Rows are applied as they arrive. A `ROLLBACK`, with or without `TO SAVEPOINT`, that follows rows of a configured table in the same transaction stops replication with `2017`, because the index may hold rows the source discarded. MariaDB logs the discarded rows with the rollback when a `ROLLBACK TO SAVEPOINT` follows a change to a non-transactional table, and when the transaction created or dropped a temporary table. A rollback that the source does not log is not affected.
- **Dump errors.** The source reports every fatal dump error as MySQL error `1236`. Only a message saying that the GTIDs the replica requires were purged is reported as an unavailable position, which tells the operator to run `SYNC`. The first `SYNC` establishes a new position for every table, so run it for each replicated table. Every other `1236` (replica ahead of the source, oversized packet, corrupt or truncated binlog) stops replication with `2008` carrying the server's message.

### Table requirements

Checked for each monitored table at startup and again after every DDL on it (`src/mysql/ddl_schema_validator.cpp`, `src/mysql/connection.cpp`). Failure is `2012`, with two exceptions when the server, replication or a `SYNC` starts: a primary-key column that is not unique fails with `2011`, and a configured column that the table does not have fails with `2010`. After a DDL on a running server, the same two faults stop replication with `2012`, and `REPLICATION START` answers `2012` until a `SYNC` or `DUMP LOAD` (`src/mysql/binlog_reader_utils.cpp`, `src/mysql/binlog_reader.cpp`).

- The primary-key column is a single-column `PRIMARY KEY`, or a single-column `UNIQUE` key declared `NOT NULL` (a nullable `UNIQUE` column does not count). A key on a prefix of the column counts. A key with a second part does not, even when that part is an expression.
- The table is not the child of a foreign key with `ON UPDATE` or `ON DELETE` `CASCADE`, `SET NULL` or `SET DEFAULT`, because InnoDB applies those changes without writing row events. MySQL 9.0 or later with `innodb_native_foreign_keys=OFF` is exempt: the server layer writes a row event for every child row.
- No column, configured or not, is an old-format MariaDB `TIME(n)`, `DATETIME(n)` or `TIMESTAMP(n)` with `n > 0` (`SHOW COLUMNS` shows `/* mariadb-5.3 */`); the width of such a column is not described by TABLE_MAP, so no row of the table can be decoded. The same types with `n = 0` are accepted.
- No configured column is declared `year(2)`.
- A change to a configured column's type, nullability, collation, generation kind (`STORED`/`VIRTUAL`) or generation expression after DDL is a schema change, including `MODIFY ... AS (expr) STORED`.

A filter's configured type must match the declared column type. This table describes the type match for both `filters` and `required_filters`. The other column requirements above also apply. (`IsFilterTypeCompatible` in `src/mysql/ddl_schema_validator.cpp`.)

| Configured type | Accepted source declaration |
|---|---|
| `tinyint` | signed `tinyint`, including `tinyint(1)` |
| `tinyint_unsigned` | `tinyint unsigned` |
| `smallint` | signed `smallint` |
| `smallint_unsigned` | `smallint unsigned` |
| `mediumint` | signed `mediumint` |
| `mediumint_unsigned` | `mediumint unsigned` |
| `int` | signed `int` or `integer` |
| `int_unsigned` | `int unsigned` or `integer unsigned` |
| `bigint` | signed `bigint` |
| `bigint_unsigned` | `bigint unsigned` |
| `double` | `double` or `real` |
| `string`, `varchar`, `text` | `char`, `varchar`, `tinytext`, `text`, `mediumtext`, or `longtext` |
| `datetime`, `date`, `timestamp`, `time` | the corresponding source type |
| `boolean` | signed `tinyint(1)` |

A type mismatch returns 2012. The diagnostic lists the table's mismatched filter columns in configuration order, with required filters first. It joins the clauses with `; `. Each clause ends with `(use type: <type>)`, `(use one of: <type>, <type>, ...)` in schema enum order, or `(no filter type accepts this column type)`. Each clause names the table as `<database>.<table>`. A table check can report the following message.

```text
Configured filter column 'comic_type_id' expects type 'int' but MySQL reports 'tinyint unsigned' in 'mydb.comics' (use type: tinyint_unsigned); Configured filter column 'flag' expects type 'int' but MySQL reports 'tinyint(1)' in 'mydb.comics' (use one of: tinyint, boolean)
```

## `tables[]`

Each element requires `name` and `text_source`. Table identity is `(database, name)`; a duplicate identity is a hard failure (`src/config/config.cpp`).

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `tables[].name` | string | minLength 1, no NUL, quotable SQL identifier | (none — required) | startup-only | `src/config/config_tables.cpp` |
| `tables[].database` | string | minLength 1, no NUL, quotable SQL identifier | value of `mysql.database` | startup-only | `src/config/config.cpp`, `src/config/config_tables.cpp` |
| `tables[].primary_key` | string | minLength 1, no NUL, quotable SQL identifier | `id` | startup-only | `src/config/config_tables.cpp` |
| `tables[].text_source.column` | string | minLength 1, no NUL, quotable SQL identifier; exactly one of `column`/`concat` required | `""` | startup-only | `src/config/config_tables.cpp`, `src/config/config-schema.json` |
| `tables[].text_source.concat` | string[] | minItems 2, each minLength 1, no NUL, quotable SQL identifier | `[]` | startup-only | `src/config/config_tables.cpp`, `src/config/config-schema.json` |
| `tables[].text_source.delimiter` | string | any | `" "` (single space) | startup-only | `src/config/config-schema.json` |
| `tables[].required_filters[].name` | string | minLength 1, no NUL, quotable SQL identifier | (none — required) | startup-only | `src/config/config_tables.cpp` |
| `tables[].required_filters[].type` | string | `tinyint`, `tinyint_unsigned`, `smallint`, `smallint_unsigned`, `mediumint`, `mediumint_unsigned`, `int`, `int_unsigned`, `bigint`, `bigint_unsigned`, `double`, `string`, `varchar`, `text`, `datetime`, `date`, `timestamp`, `time`, `boolean` | (none — required) | startup-only | `src/config/config_tables.cpp`, `src/config/config-schema.json` |
| `tables[].required_filters[].op` | string | `=`, `!=`, `<`, `>`, `<=`, `>=`, `IS NULL`, `IS NOT NULL`; `boolean` type restricted to `=`, `!=`, `IS NULL`, `IS NOT NULL` | (none — required) | startup-only | `src/config/config_tables.cpp` |
| `tables[].required_filters[].value` | string \| number \| boolean | must be absent for `IS NULL`/`IS NOT NULL`, present otherwise; empty string permitted only for `string`/`varchar`/`text`; an unquoted `true` or `false` is stored as `1` or `0` in both formats, and is refused for `string`/`varchar`/`text`. Quote a value meant as text: an unquoted `1.50` stays `1.50` from YAML but becomes `1.5` from JSON | (none) | startup-only | `src/config/config_tables.cpp` |
| `tables[].required_filters[].bitmap_index` | boolean | — | `false` | startup-only · unread | `src/config/config-schema.json` |
| `tables[].filters[].name` | string | minLength 1, no NUL, quotable SQL identifier | (none — required) | startup-only | `src/config/config_tables.cpp` |
| `tables[].filters[].type` | string | same enum as `required_filters[].type` | (none — required) | startup-only | `src/config/config_tables.cpp` |
| `tables[].filters[].dict_compress` | boolean | — | `false` | startup-only · unread | `src/config/config-schema.json` |
| `tables[].filters[].bitmap_index` | boolean | — | `false` | startup-only · unread | `src/config/config-schema.json` |
| `tables[].filters[].bucket` | string | `minute`, `hour`, `day` | `""` | startup-only · unread | `src/config/config-schema.json` |
| `tables[].ngram_size` | integer | 1–10 | `2`, or `index.ngram_size` when that legacy key is present | startup-only | `src/config/config-schema.json`, inheritance at `src/config/config.cpp` |
| `tables[].kanji_ngram_size` | integer | 0–10; `0` means inherit the effective `ngram_size` | effective `ngram_size` | startup-only | `src/config/config.cpp`, `src/config/config_tables.cpp` |
| `tables[].cross_boundary_ngrams` | boolean | — | `true` | startup-only | `src/config/config-schema.json` |
| `tables[].posting.block_size` | integer | 8–1024 | `128` | startup-only · unread | `src/config/config-schema.json` |
| `tables[].posting.freq_bits` | integer | `0`, `4`, `8` | `0` | startup-only · unread | `src/config/config-schema.json` |
| `tables[].posting.use_roaring` | string | `auto`, `always`, `never` | `auto` | startup-only · unread | `src/config/config-schema.json` |
| `tables[].synonyms.enable` | boolean | — | `false` | startup-only | `src/config/config-schema.json` |
| `tables[].synonyms.file` | string | minLength 1, no `..` component, no NUL; required when `enable` is true | `""` | startup-only | `src/config/config_tables.cpp`, `src/config/config-schema.json` |

`tables[].kanji_ngram_size` applies only to CJK ideographs; kana and other scripts use `ngram_size` (`src/utils/string_utils.cpp`). A column named in both `required_filters` and `filters` must carry the same `type` in both places; conflicting types are a hard failure (`src/config/config_tables.cpp`). `tables[].where_clause` is not accepted: the schema rejects it as an unknown property, and the parser carries an explicit rejection with a migration message (`src/config/config_tables.cpp`).

## Ingestion value limits

Snapshot loading, `SYNC`, and binlog ingestion share these document-field limits, measured in bytes: primary keys 1 MiB; at most 1,000 filters per document; filter names 1 KiB; string filter values 64 KiB; normalized text and original text 16 MiB each. The persisted document store uses the same bounds ([persistence format, §3](persistence-formats.md#3-document-store-serialization-format)).

If normalization expands text beyond its limit, snapshot loading or `SYNC` fails explicitly and does not publish that candidate document. Binlog ingestion reports the limit error without advancing its GTID position; recovery must be explicit after the source data or configuration is corrected.

## `index` (legacy)

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `index.ngram_size` | integer | 1–10 | `2` | startup-only | `src/config/config-schema.json`, applied at `src/config/config.cpp` |

This value is applied only to tables that do not carry their own `ngram_size` (`src/config/config.cpp`). It is not stored on `Config` and does not appear in the variable surface.

## `build`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `build.mode` | string | `select_snapshot` only | `select_snapshot` | startup-only · unread | `src/config/config-schema.json` |
| `build.batch_size` | integer | 100–100000 | `5000` | startup-only | `src/config/config-schema.json`, consumed at `src/loader/initial_loader.cpp` |
| `build.parallelism` | integer | 1–64 | `2` | startup-only · unread | `src/config/config-schema.json` |
| `build.throttle_ms` | integer | 0–10000 | `0` | startup-only · unread | `src/config/config-schema.json` |

## `replication`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `replication.enable` | boolean | — | `true` | startup-only | `src/config/config-schema.json` |
| `replication.auto_initial_snapshot` | boolean | — | `false` | startup-only | `src/config/config-schema.json`, cross-check `src/config/config.cpp` |
| `replication.server_id` | integer | 0–4294967295; must be non-zero when replication is enabled (including when the block is omitted) and operationally unique among replication clients | `0` (valid only when disabled) | startup-only | `src/config/config-schema.json`, final-state validation in `src/config/config_validator.cpp` |
| `replication.start_from` | string | `snapshot`, `latest`, or `gtid=<position>`, where the position is a MySQL GTID set (`UUID[:tag]:txn[-txn]`, comma-separated per source; a transaction number must be below 2^63−1) or a MariaDB GTID list (`domain-server-seq`, comma-separated per domain); a value neither grammar accepts, including one holding only separators (`gtid=,`), is rejected when replication is enabled | `snapshot` | startup-only | `src/config/config.cpp` |
| `replication.queue_size` | integer | 100–1000000 | `10000` | startup-only | `src/config/config-schema.json` |
| `replication.reconnect_backoff_min_ms` | integer | 100–60000 | `500` | startup-only · unread | `src/config/config-schema.json` |
| `replication.reconnect_backoff_max_ms` | integer | 1000–600000 | `10000` | startup-only · unread | `src/config/config-schema.json` |

With `replication.enable: true`, `auto_initial_snapshot: true` requires `start_from: snapshot`. Any other start position is a hard failure (`src/config/config.cpp`). With replication disabled, the server accepts the combination and ignores `start_from`.

On a MySQL-enabled build with `auto_initial_snapshot: true`, the server opens the TCP listener and the HTTP listener when enabled, then runs `SYNC` for each uninitialized table in configuration order. It also loads uninitialized tables this way if `dump.load_on_startup: true` and no dump is restored. With `dump.load_on_startup: true` the dump is restored first, also after the listeners open. Until the restore ends, reads return 6029, the server is `not_ready`, and operations that need exclusive access are refused. With replication enabled, the reader starts after the restore, from the dump's position, and the restored tables answer reads once it has caught up with the source position, waiting up to 60 seconds. If the reader cannot start or catch up, the process stays up. Restored tables then answer reads with replication stopped, while `INFO` and the HTTP readiness routes report `not_ready`; reads depend on the table's own state, not on that verdict. After a failed restore the load from MySQL still runs. A shutdown request during the catch-up ends the process normally. When replication starts from `snapshot` and there is no snapshot GTID, the reader starts at the latest source position.

Each table has its own consistent snapshot. With replication enabled, each snapshot starts at its own GTID position and the table counts as initialized after its replay and catch-up complete. During the load, tables can represent different source positions. The server stays `not_ready` until every table is initialized and the other readiness conditions are met. Replication can apply rows to an uninitialized table before its snapshot replaces the live data. Its document count in `INFO` and `/metrics` can therefore be nonzero while the table rejects reads. With replication enabled, an active `SYNC` gates all configured tables because it uses the shared reader. Reads of those tables return 6029. An initialized table can answer between attempts. With replication disabled, a `SYNC` blocks reads only of its own table.

The automatic loader retries source failures 2000, 2002, and 2004. It waits 5 seconds after the first failure and doubles the delay for each consecutive failure up to 300 seconds. A failed `SYNC` with 4011 because replication is already paused follows the same backoff. That failure occurs before the snapshot query and leaves the budget intact. Only retryable failures after the snapshot `SELECT` has been sent consume the per-table budget. The fifth such failure ends automatic loading of that table. Permanent failures also end automatic loading of the affected table. The process stays up, and an operator can correct the cause and run `SYNC <table>`. Each automatic attempt is an in-flight `SYNC`: while one runs, an operator `SYNC` (including one for a table the loader has given up on while it loads another table), `DUMP SAVE`, `DUMP LOAD`, `OPTIMIZE` or `REPLICATION START` returns 4011, so the manual `SYNC` succeeds between attempts or after the loader finishes. A configuration with auto loading disabled and no startup dump request needs a manual `SYNC` or `DUMP LOAD` to initialize its tables.

The server logs `server_listening` once when the listeners are open. It logs `server_ready` once, when all configured tables first have initial data and the listeners are open. If a startup dump restore initializes every table, this happens when the restore and its catch-up end. If an operator initializes the tables with `SYNC` or `DUMP LOAD`, it happens when the last table is initialized. Use `/health/ready` or the TCP `INFO` readiness fields for the current readiness verdict. An automatic load that gives up on a table logs `startup_load_abandoned` at error level. The entry identifies the table, error code, message, and budget used.

A bare `UUID:N` or `UUID:tag:N` entry in `start_from: gtid=<position>` means "through N": startup widens it to `UUID:1-N` or `UUID:tag:1-N` (`src/app/server_orchestrator.cpp`, `src/mysql/binlog_reader_utils.cpp`), for each source separately. An entry that is already a range or carries several intervals is taken as written. A position read from the source or from a dump is always used as written, so a transaction missing from it is applied when it arrives. Every later reconnect resumes from the applied position.

## `memory`

Every key in this table is constrained by `src/config/config-schema.json`; a cell in the last column is filled in only where another file is also involved.

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `memory.hard_limit_mb` | integer | 256–2147483647 | `8192` | startup-only · unread | `src/config/config-schema.json` |
| `memory.soft_target_mb` | integer | 128–2147483647 | `4096` | startup-only · unread | `src/config/config-schema.json` |
| `memory.arena_chunk_mb` | integer | 1–1024 | `64` | startup-only · unread | |
| `memory.roaring_threshold` | number | 0.0–1.0 | `0.18` | startup-only | `src/config/config-schema.json`, consumed at `src/app/server_orchestrator.cpp` |
| `memory.minute_epoch` | boolean | — | `true` | startup-only · unread | |
| `memory.normalize.nfkc` | boolean | — | `true` | startup-only | |
| `memory.normalize.width` | string | `keep`, `narrow`, `wide` | `narrow` | startup-only | |
| `memory.normalize.lower` | boolean | — | `false` | startup-only | |
| `memory.verify_text` | string | `off`, `ascii`, `all` | `off` | startup-only | `src/config/config-schema.json`, consumed at `src/server/search_execution.cpp` |

`memory.normalize.width` is applied after NFKC. `narrow` replaces every fullwidth or halfwidth variant with the ordinary character it stands for: `ＡＢＣ` becomes `ABC`, and `ｶﾞ` becomes the single character `ガ`, so voiced and unvoiced kana stay distinct. `wide` converts characters to their fullwidth form. `keep` converts nothing. NFKC folds the same variants itself, so `narrow` and `keep` give the same text while `memory.normalize.nfkc` is `true`; they differ only when it is `false`.

## `dump`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `dump.dir` | string | no `..` component, no NUL | `/var/lib/mygramdb/dumps` | startup-only | `src/config/config.cpp` |
| `dump.default_filename` | string | non-empty basename (no `/`, no `\`), no `..` component | `mygramdb.dmp` | startup-only | `src/config/config.cpp` |
| `dump.load_on_startup` | boolean | — | `false` | startup-only | `src/config/config-schema.json`, consumed at `src/app/server_orchestrator.cpp` |
| `dump.interval_sec` | integer | 0–86400; `0` disables periodic dumps | `0` | startup-only | `src/config/config-schema.json`, consumed at `src/server/snapshot_scheduler.cpp` |
| `dump.retain` | integer | 1–100 | `3` | startup-only | `src/config/config-schema.json`, consumed at `src/server/snapshot_scheduler.cpp` |
| `dump.restore_memory_budget_mb` | integer | 1–1048576 | `4096` | startup-only | `src/config/config-schema.json`, consumed at `src/app/server_orchestrator.cpp` |
| `dump.restore_max_section_mb` | integer | 1–1048576 | `2048` | startup-only | `src/config/config-schema.json`, consumed at `src/app/server_orchestrator.cpp` |

After each successful periodic dump, the server removes the oldest files in `dump.dir` whose names have the form `auto_YYYYMMDD_HHMMSS.dmp`, until `dump.retain` of them are left. It removes no other file, including a `DUMP SAVE` file whose name only starts with `auto_` (`src/server/snapshot_scheduler.cpp`).

At startup the server removes the temporary files that an interrupted save by the same user left in `dump.dir` and its subdirectories, if no process has the process ID recorded for them and they were last modified at least one hour ago. A younger file stays until a later start. Symlinked subdirectories are not searched (`src/server/server_lifecycle_manager.cpp`, `src/utils/atomic_file_writer.cpp`).

## `api.tcp`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `api.tcp.bind` | string | valid IP literal (with optional IPv6 scope) or hostname; no `/`, no `..`, no whitespace, no NUL | `127.0.0.1` | startup-only | `src/config/config.cpp`, `src/config/config_validator.cpp` |
| `api.tcp.port` | integer | 1–65535 | `11016` | startup-only | `src/config/config-schema.json` |
| `api.tcp.max_connections` | integer | 1–1000000 | `10000` | startup-only | `src/config/config-schema.json`, consumed at `src/server/connection_acceptor.cpp` |
| `api.tcp.worker_threads` | integer | 0–16384; `0` = auto | `0` | startup-only | `src/config/config-schema.json`, auto-sizing at `src/server/thread_pool.cpp` |
| `api.tcp.recv_timeout_sec` | integer | 0–86400; `0` disables the first-frame deadline | `60` | startup-only | `src/config/config-schema.json` |
| `api.tcp.idle_timeout_sec` | integer | 0–86400; `0` disables idle reaping | `300` | startup-only | `src/config/config-schema.json` |
| `api.tcp.reaper_interval_sec` | integer | 1–3600 | `5` | startup-only | `src/config/config-schema.json` |
| `api.tcp.thread_pool_queue_size` | integer | 0–1000000; `0` = unbounded | `1000` | startup-only | `src/config/config-schema.json` |
| `api.tcp.keepalive.enabled` | boolean | — | `true` | startup-only | `src/config/config-schema.json` |
| `api.tcp.keepalive.idle_sec` | integer | 1–86400 | `60` | startup-only | `src/config/config-schema.json` |
| `api.tcp.keepalive.interval_sec` | integer | 1–3600 | `20` | startup-only | `src/config/config-schema.json` |
| `api.tcp.keepalive.probe_count` | integer | 1–32 | `3` | startup-only | `src/config/config-schema.json` |
| `api.tcp.max_write_queue_bytes` | integer | 4096–1073741824 | `16777216` (16 MiB) | startup-only | `src/config/config-schema.json` |
| `api.tcp.max_total_buffered_bytes` | integer | 1048576–68719476736 | `268435456` (256 MiB) | startup-only | `src/config/config-schema.json` |
| `api.tcp.max_pending_frames` | integer | 4–1000000 | `1024` | startup-only | `src/config/config-schema.json` |
| `api.tcp.max_pending_frame_bytes` | integer | 4096–1073741824; an independent byte budget from `api.max_query_length`, which counts characters | `4194304` (4 MiB) | startup-only | `src/config/config-schema.json` |

## `api.http`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `api.http.enable` | boolean | — | `false` | startup-only | `src/config/config-schema.json` |
| `api.http.bind` | string | same rule as `api.tcp.bind` | `127.0.0.1` | startup-only | `src/config/config.cpp`, `src/config/config_validator.cpp` |
| `api.http.port` | integer | 1–65535 | `8080` | startup-only | `src/config/config-schema.json` |
| `api.http.max_connections` | integer | 1–1000000 | `10000` | startup-only | `src/config/config-schema.json`, consumed at `src/server/http_server.cpp` |
| `api.http.trusted_proxies` | string[] | every entry must be a numeric IPv4 or IPv6 address | `[]` | startup-only | `src/config/config.cpp` |
| `api.http.enable_cors` | boolean | — | `false` | startup-only | `src/config/config-schema.json` |
| `api.http.cors_allow_origin` | string | must be non-empty when `api.http.enable` and `api.http.enable_cors` are both true | `""` | startup-only | `src/config/config_network.cpp` |
| `api.http.read_timeout_sec` | integer | 1–3600 | `5` | startup-only | `src/config/config-schema.json` |
| `api.http.write_timeout_sec` | integer | 1–3600 | `5` | startup-only | `src/config/config-schema.json` |
| `api.http.max_body_bytes` | integer | 0–1073741824; `0` disables the limit (`set_payload_max_length(SIZE_MAX)`, which is what lifting it takes — omitting the call falls back to cpp-httplib's compiled-in 100 MB ceiling) | `16777216` (16 MiB) | startup-only | `src/config/config-schema.json`, applied at `src/server/http_server.cpp` |

## `api` (top-level)

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `api.default_limit` | integer | 5–1000 at load; 5–1000 at runtime | `100` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `api.max_query_length` | integer | 0–4096 at load; 0–4096 at runtime; `0` = unlimited | `128` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `api.admin_token` | string | any; must be non-empty when either listener is publicly bound — `api.tcp.bind` is not loopback and no Unix socket is configured, or `api.http.enable` is true and `api.http.bind` is not loopback | `""` | startup-only | `src/config/config_network.cpp` |

## `api.rate_limiting`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `api.rate_limiting.enable` | boolean | — | `false` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `api.rate_limiting.capacity` | integer | 1–10000 at load; 1–10000 at runtime | `100` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `api.rate_limiting.refill_rate` | integer | 1–1000 at load; 1–1000 at runtime | `10` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `api.rate_limiting.max_clients` | integer | 10–100000 | `10000` | startup-only | `src/config/config-schema.json` |

The TCP server always constructs a rate limiter, carrying `enable` as its initial state (`src/server/tcp_server.cpp`), so toggling `api.rate_limiting.enable` at runtime takes effect even when rate limiting was off at startup. The limiter instance is shared with the HTTP server, so a client's quota spans both protocols.

## `api.unix_socket`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `api.unix_socket.path` | string | no `..` component, no NUL; empty disables the Unix socket | `""` | startup-only | `src/config/config.cpp` |

A configured Unix socket replaces the TCP listener, which is why `api.tcp.bind` is exempted from the public-bind checks when this key is set (`src/config/config_network.cpp`).

## `server` (legacy)

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `server.host` | string | same rule as `api.tcp.bind` | (unset; falls through to `api.tcp.bind`) | startup-only | `src/config/config.cpp` |
| `server.port` | integer | 1–65535 | (unset; falls through to `api.tcp.port`) | startup-only | `src/config/config-schema.json` |

These write into `api.tcp.bind` / `api.tcp.port`. The `server` block is parsed before the `api` block (`src/config/config.cpp`), so when both are present `api.tcp` wins. They have no independent presence in the variable surface.

## `network`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `network.allow_cidrs` | string[] | every entry must parse as an IPv4 or IPv6 CIDR | `[]` | startup-only | `src/config/config.cpp` |

An empty or omitted list denies every request, health probes included (fail-closed, `src/utils/network_utils.h`) and produces a startup warning rather than a failure (`src/app/server_orchestrator.cpp`). A universal entry (`0.0.0.0/0`, `::/0`) combined with a non-loopback `api.tcp.bind` or `api.http.bind` is a hard failure (`src/config/config_network.cpp`).

## `logging`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `logging.level` | string | `debug`, `info`, `warn`, `error` | `info` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `logging.format` | string | `json`, `text`, `jsonl` | `json` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `logging.file` | string | no `..` component, no NUL; empty means stdout | `""` | startup-only | `src/config/config.cpp` |

When `logging.file` is set, the log is a rotating file sink capped at 100 MiB per file with 5 retained rotations (`src/app/configuration_manager.cpp`). Those two bounds are compiled in and are not configuration keys. Lines logged before the configuration is applied go to that file too, not to stdout (`src/app/application.cpp`). In the `json` and `text` formats, every line of the file has the logger name `[mygramdb]` between the time and the level; a line on stdout does not (`src/utils/log_manager.cpp`).

`logging.format` sets the shape of every line. The same event in each format:

```text
json:  [2026-12-24 08:43:22.785] [info] {"event":"server_listening","tables":1,"tcp_port":29417}
text:  [2026-12-24 08:43:25.872] [info] event=server_listening tables=1 tcp_port=29417
jsonl: {"time":"2026-12-24T08:43:28.960+09:00","level":"info","event":"server_listening","tables":1,"tcp_port":29417}
```

- `json` and `text` start with the local time and the level in brackets. `jsonl` has no prefix: the whole line is one JSON object (`src/utils/log_manager.cpp`).
- `time` is the local time with milliseconds and the UTC offset. `level` is `debug`, `info`, `warning`, `error` or `critical`; the `warn` setting appears as `warning`.
- `event` names the event and its fields follow as further keys. `message` holds text for a reader and is present only on some lines. A line that has no event carries its whole text in `message`.
- `time`, `level`, `event` and `message` occur at most once in a line, and no other field uses those names (`src/utils/structured_log.h`).

A server run holds its first lines, such as `config_loaded`, until the configuration sets their format and destination. They are written in that format, but a crash or `SIGKILL` between the start of the process and that point loses them.

On `SIGUSR1` a running server reopens `logging.file` at its path, so an external tool can rename the file and then send the signal. If the file cannot be opened, the server keeps writing to the previous one and logs `log_file_reopen_failed`. Without `logging.file` the signal has no effect (`src/app/application.cpp`, `src/app/configuration_manager.cpp`).

The event names in this table, and those that other parts of `spec/` name as log events, are stable. Any other event name in the log is not part of the surface and may change. A line below `logging.level` is not written, and a line can be missing when there is no memory left to write it.

| Event | Level | Written when |
|---|---|---|
| `accept_exception` | `error` | An unexpected exception, such as a lack of memory, interrupted taking over an accepted connection on the TCP port or the Unix socket, and the connection was closed. The server goes on. |
| `document_ids_exhausted` | `warning` | A dump is being saved and a table has no free document ID left. The line does not name the table. No document can be added to that table, nor after the dump is loaded; a `SYNC` assigns new IDs. |
| `http_connection_limit_reached` | `warning` | A connection was refused because `api.http.max_connections` are open. Written at most once a minute; `suppressed_since_last_log` counts the refusals not logged. |
| `http_server_listen_failed` | `error` | At startup, the HTTP address could not be bound, or the listener ended before it could serve. The start fails. |
| `http_server_listener_exited` | `error` | The HTTP listener ended although the server was not asked to stop. On a running server, HTTP requests are not answered again until a restart. During startup, `http_server_listen_failed` follows and the start fails. |
| `log_file_reopen_failed` | `error` | The log file could not be reopened after `SIGUSR1`. |
| `replication_restart_failed` | `error` | Replication could not be started after a `DUMP SAVE`, a `DUMP LOAD`, an automatic snapshot or a `SYNC`, so it is stopped. |
| `server_stop_incomplete` | `error` | A step of the shutdown failed. `component` names the first one that did: `tcp_server`, `http_server`, `binlog_reader` or `mysql_connection`. |
| `table_growth_failed` | `critical` | An index or document table could not be enlarged, and the process ends (see [Exit status](#exit-status)). |

## `cache`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `cache.enabled` | boolean | — | `true` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `cache.max_memory_mb` | integer | 1–1048576; when `cache.enabled` is true, also at most 50% of detected physical memory (check skipped if detection is unavailable) | `32` (stored as 33554432 bytes) | startup-only | `src/config/config-schema.json`, final-state validation in `src/config/config_validator.cpp` |
| `cache.min_query_cost_ms` | number | ≥ 0.0 at load and at runtime; runtime also rejects nan/inf | `10.0` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `cache.ttl_seconds` | integer | 0-2147483647 at load and at runtime; `0` = no TTL | `3600` | runtime-mutable | `src/config/config-schema.json`, runtime `src/config/runtime_variable_manager.cpp` |
| `cache.invalidation_strategy` | string | `ngram`, `table` | `ngram` | startup-only | `src/config/config-schema.json`, consumed at `src/cache/cache_manager.cpp` |
| `cache.compression_enabled` | boolean | — | `true` | startup-only | `src/config/config-schema.json` |
| `cache.eviction_batch_size` | integer | 1-2147483647 | `10` | startup-only | `src/config/config-schema.json`, consumed at `src/cache/cache_manager.cpp` |
| `cache.invalidation.batch_size` | integer | 1-2147483647 | `1000` | startup-only | `src/config/config-schema.json`, consumed at `src/cache/cache_manager.cpp` |
| `cache.invalidation.max_delay_ms` | integer | 0-2147483647 | `100` | startup-only | `src/config/config-schema.json`, consumed at `src/cache/cache_manager.cpp` |
| `cache.invalidation.max_queue_size` | integer | 1-2147483647 | `100000` | startup-only | `src/config/config-schema.json`, consumed at `src/cache/cache_manager.cpp` |

`cache.max_memory_mb` is the configuration key; the value is stored internally in bytes. The variable surface exposes both `cache.max_memory_mb` and a derived read-only `cache.max_memory_bytes` (`src/config/runtime_variable_manager.cpp`); the latter is not a configuration key and cannot appear in a config file.

The cache internals are constructed even when `cache.enabled` is `false` (`src/cache/cache_manager.cpp`), which is what makes the runtime toggle effective from a startup-disabled state.

## `bm25`

| Key | Type | Valid range / allowed values | Default | Mutability | Validated where |
|---|---|---|---|---|---|
| `bm25.enable` | boolean | — | `false` | startup-only | `src/config/config-schema.json` |
| `bm25.k1` | number | ≥ 0.0 | `1.2` | startup-only | `src/config/config-schema.json` |
| `bm25.b` | number | 0.0–1.0 | `0.75` | startup-only | `src/config/config-schema.json` |

## Unread keys

These keys are accepted by the schema, parsed into the configuration structure, echoed by the variable surface, and written into the dump config section (both container versions) — but no component ever reads them to make a decision. Setting them changes nothing about server behavior.

- `mysql.use_gtid` — compatibility field; only `true` is accepted (`src/config/config_mysql.cpp`).
- `mysql.binlog_format`, `mysql.binlog_row_image` — the effective values are read from the live MySQL server (`src/mysql/connection_validator.cpp`).
- `tables[].required_filters[].bitmap_index`
- `tables[].filters[].dict_compress`, `tables[].filters[].bitmap_index`, `tables[].filters[].bucket`
- `tables[].posting.block_size`, `tables[].posting.freq_bits`, `tables[].posting.use_roaring`
- `build.mode` — the schema enum has one member and nothing branches on it.
- `build.parallelism`, `build.throttle_ms`
- `replication.reconnect_backoff_min_ms`, `replication.reconnect_backoff_max_ms`
- `memory.hard_limit_mb`, `memory.soft_target_mb`, `memory.arena_chunk_mb`, `memory.minute_epoch`

## Unschematized keys

No other accepted key is absent from the schema.

## CLI flags (server binary)

Parsed by `src/app/command_line_parser.cpp`. `-h`/`--help`, `-v`/`--version` and `--print-surface` are scanned across the whole argument vector first and short-circuit everything else, including config loading (`src/app/command_line_parser.cpp`).

| Flag | Argument | Effect | Overrides |
|---|---|---|---|
| `-c`, `--config` | file path | Configuration file to load | — |
| (positional) | file path | Same as `--config`; a second positional argument, or one given together with `--config` in either order, is an error | — |
| `-d`, `--daemon` | — | Daemonize; also absolutizes `dump.dir`, `logging.file`, `mysql.ssl_ca`, `mysql.ssl_cert`, `mysql.ssl_key`, `api.unix_socket.path`, and each `tables[].synonyms.file` before any file is opened (`src/app/configuration_manager.cpp`) | — |
| `-t`, `--config-test` | — | Load and validate the config and referenced files, print a summary, and exit without connecting to MySQL (`src/app/configuration_manager.cpp`) | — |
| `--check-source` | — | Run `--config-test`, then check the MySQL connection and source requirements under the same conditions as startup (`src/app/application.cpp`) | — |
| `-s`, `--schema` | schema file path | Validate the config against this schema *in addition to* the built-in schema | — |
| `-h`, `--help` | — | Print usage and exit 0 | — |
| `-v`, `--version` | — | Print version and exit 0 | — |
| `--print-surface` | — | Print the external surface snapshot and exit 0 without reading a configuration file (`src/app/surface_descriptor.cpp`) | — |

`mygramdb -c <config> --check-source` validates the configuration before making a network connection. The flag takes no argument and runs once even if repeated or combined with `-t`. It ignores `-d`. Help, version, and `--print-surface` take precedence.

- If replication, automatic initial loading and startup dump restore are all disabled, it prints `Source check skipped: this configuration does not connect to MySQL` and exits 0.
- Otherwise it tries the source connection once. A failed connection writes one line of the form `[<code description> (<code>)] Failed to connect to MySQL: <client error>` to stderr. If it connects and replication is disabled, it prints `Source requirement checks skipped: replication is disabled` and exits 0.
- With replication enabled, it checks server requirements first. A server requirement failure is reported alone. If those checks pass, it checks each configured table and writes one diagnostic per failing table to stderr in configuration order. The first diagnostic matches the one startup reports for the same failure and determines the exit status. Each diagnostic line has the form `[<code description> (<code>)] <message>`. A table diagnostic's message starts with `Table '<database>.<table>' does not meet the table requirements: `, and a server requirement diagnostic's message starts with `Connection validation failed: `. If all checks pass, the command prints `Source meets the requirements` and exits 0.
- A build without MySQL support prints `Source check skipped: this build does not connect to MySQL` and exits 0 after config validation (`src/app/application.cpp`).

The source check covers the connection and source-validation stage of startup. Dump restore, reader initialization, GTID setup for streaming, and opening listeners occur later during normal startup. Normal startup can retry connection failures. Authentication failure (2003) ends the connection stage immediately in both modes.

A configuration file path is mandatory; omitting it is an error (`src/app/command_line_parser.cpp`). An empty path given to `--config` or `--schema` is an error too, and when either option is repeated the last path is used (`src/app/command_line_parser.cpp`). An unrecognized `-`-prefixed argument is an error (`src/app/command_line_parser.cpp`).

No CLI flag overrides a configuration key. The only override mechanism is the environment.

### Exit status

The server binary uses the stage that failed to determine its exit status, including for `-t` and `--check-source` (`src/app/application.cpp`, `src/app/application_lifecycle.h`).

| Status | Condition |
|---|---|
| 0 | Normal exit, graceful startup cancellation, or successful check, including a skipped source check after successful config validation. |
| 78 (`EX_CONFIG`) | Argument, configuration file, configuration validation, or table initialization failure. Also an invalid TLS file reference found by `-t` or by a start that connects to MySQL, an invalid synonym file reference, refusal to run as root, source authentication failure (2003), or a diagnosed source requirement failure such as missing grants, an unsupported source setting, or an incompatible table. |
| 1 | Other failures, including unreachable source, a source check that returns 2000, 2001, 2002 or 2004, log or dump-directory setup failure, daemon path resolution or daemonization failure, reader initialization or start failure that prevents serving, or listener bind failure. |

With `-d`, the launcher exits 0 when it hands off to the daemon. A subsequent daemon error does not change that status. The shipped systemd unit restarts failures after 5 seconds and suppresses restarts for status 78. After fixing the cause of a 78 exit, start the service again. The Docker entrypoint passes through the config-test status (`support/docker/entrypoint.sh`). The container health check (`support/docker/healthcheck.sh`) sends `INFO` to the endpoint the entrypoint recorded, whether HTTP is enabled or not, and is healthy when the server answers. A container can be healthy while its tables are still loading.

When an index or document table cannot be enlarged while a replicated row is applied, most likely because memory ran out, the table is unusable and the process ends itself with `SIGABRT` instead of an exit status (`src/utils/grow_or_terminate.h`). It first writes this line to standard error, and the same text to the server log as `table_growth_failed` if there is memory left for that:

```text
mygramdb: fatal: could not enlarge an in-memory index or document table, most likely because memory ran out; the table is unusable, so the process ends
```

With `-d`, standard error is discarded, so only the log file can show the reason. The shipped systemd unit restarts the server after this end too. This paragraph covers replicated rows only: when memory runs out while a `SYNC` or a `DUMP LOAD` fills a table, the process can end as well, and neither the line nor the event is guaranteed.

### Precedence

For the six keys that participate in environment overrides, the order is:

1. Environment variable (highest)
2. Configuration file value
3. Built-in default (lowest)

This is implemented at `src/config/config_mysql.cpp`. An environment variable set to the empty string counts as unset and falls through to the configuration file (`src/config/config_mysql.cpp`).

Environment overrides are applied only on the normal load path. The validation-only path used by `CONFIG VERIFY` deliberately skips them so the file itself is what gets inspected (`src/config/config_loader.cpp`, `src/config/config.h`). A configuration that supplies `mysql.user` only through `MYGRAM_MYSQL_USER` therefore starts but fails `CONFIG VERIFY`; the failure message states that environment overrides do not apply on that path (`src/config/config_mysql.cpp`).

## Environment variables

Every override in this table is applied in `src/config/config_mysql.cpp` and `src/config/config.cpp`.

| Variable | Key it overrides | Behavior on invalid input |
|---|---|---|
| `MYGRAM_MYSQL_HOST` | `mysql.host` | — |
| `MYGRAM_MYSQL_PORT` | `mysql.port` | Hard startup failure if not an integer in 1–65535 |
| `MYGRAM_MYSQL_USER` | `mysql.user` | — |
| `MYGRAM_MYSQL_PASSWORD` | `mysql.password` | — |
| `MYGRAM_MYSQL_DATABASE` | `mysql.database` | Hard startup failure if the result is empty or unquotable |
| `MYGRAM_API_ADMIN_TOKEN` | `api.admin_token` | — |

These six are the only environment variables read anywhere in `src/`. When neither `MYGRAM_API_ADMIN_TOKEN` nor `api.admin_token` is set, the token is the empty string (`src/config/config.cpp`).

## Client CLI flags (`mygram-cli`)

Parsed by `src/cli/mygram-cli.cpp`. The first argument that is not a recognized option begins the command; every remaining argument is taken verbatim as part of that command (`src/cli/mygram-cli.cpp`). With no command, the client runs interactively.

| Flag | Argument | Effect | Default |
|---|---|---|---|
| `-h` | HOST | Server hostname or IP | `127.0.0.1` |
| `-p` | PORT | Server port; rejected outside 1–65535 | `11016` |
| `-s` | SOCKET_PATH | Connect over a Unix domain socket instead of TCP | (unset) |
| `--timeout` | MS | Command timeout; also sets the dump save/load/verify and optimize timeouts to the same value | `30000`; `300000` for dump and optimize operations |
| `--connect-timeout` | MS | Connection timeout; must be a positive integer | `30000` |
| `--retry` | N | Retry budget for refused connections and, with `--wait-ready`, for retryable command replies. Must be ≥ 0 | `0` |
| `--retry-interval` | SEC | Seconds between retries; must be ≥ 0 | `3` |
| `--wait-ready` | — | Retry connection failures, retryable command errors such as 6028 and 6029, and `INFO` replies that report `not_ready`. An `OK INFO` frame containing `readiness_reason: Initial load failed and needs operator action` ends the wait immediately with status 1. Defaults to 100 retries unless `--retry` is explicit (`src/cli/mygram_cli_response.cpp`, `src/cli/mygram-cli.cpp`) | off |
| `--version`, `-V` | — | Print client version and exit 0 | — |
| `--help` | — | Print usage and exit 0 | — |

`mygram-cli --wait-ready --retry 0 INFO` makes a single readiness probe and exits nonzero when the server is unready. Plain `mygram-cli INFO` exits 0 for a successful INFO frame even when it reports `not_ready`. When the server is reachable, `--wait-ready SEARCH …` retries 6029 even for a table whose initial load needs operator action.

The exit status of an interactive session, whether its input is a terminal or a pipe, reflects the session and not the replies: it is 1 when the connection is lost, when a reply over the client's size limit closes it, or when output cannot be written, and 0 otherwise, even after `ERROR` replies; run one command per invocation to get a status per command. In every mode, output that cannot be written to standard output makes the client print `Failed to write to standard output` to standard error and exit 1 (`src/cli/mygram-cli.cpp`).

`-h` is the host flag, not help; help is `--help` only. The client reads no environment variables and no configuration file.

## Validation failures

### Hard startup failure

The process exits with the status for the stage that fails. Config-file problems surface before any socket or log file is opened.

**File and format**

- Configuration file missing, unreadable, or empty — `src/config/config_loader.cpp`
- YAML syntax error — `src/config/config_loader.cpp`
- JSON syntax error — `src/config/config_loader.cpp`
- Unrecognized extension and the content parses as neither YAML nor JSON — `src/config/config_loader.cpp`
- A `--schema` file that cannot be read (1000 `kConfigFileNotFound`), or that is empty, is not JSON, or is not a usable JSON Schema (1005 `kConfigSchemaError`); the message names the schema file — `src/config/config_loader.cpp`

**Schema**

- Any violation of the built-in schema: unknown property at any level, wrong type, out-of-range number, invalid enum member, missing `tables`, a table missing `name` or `text_source`, `text_source` with neither or both of `column`/`concat`, `tables` empty, `synonyms.enable: true` without `file` — `src/config/config_validator.cpp`
- Any violation of a `--schema` file, checked after the built-in schema passes — `src/config/config_validator.cpp`

**MySQL**

- `mysql.user` empty after environment override — `src/config/config_mysql.cpp`. The message names the sources
  the parse actually consulted, so on the validation-only path it reports that environment overrides
  are not applied instead of offering `MYGRAM_MYSQL_USER` as a remedy — `src/config/config_mysql.cpp`
- `mysql.database` empty or not a quotable identifier — `src/config/config_mysql.cpp`
- `MYGRAM_MYSQL_PORT` not an integer in 1–65535 — `src/config/config_mysql.cpp`
- `mysql.use_gtid: false` — `src/config/config_mysql.cpp`
- `mysql.binlog_format` other than `ROW` — `src/config/config_mysql.cpp`
- `mysql.binlog_row_image` other than `FULL` — `src/config/config_mysql.cpp`
- `mysql.ignored_ddl_prefixes` entry that is blank, contains `;`, or leads with a non-DDL verb — `src/config/config_mysql.cpp`
- `mysql.ssl_enable` and `mysql.ssl_verify_server_cert` both true with an empty `mysql.ssl_ca` — `src/config/config_mysql.cpp`
- `..` component or NUL in any of `mysql.ssl_ca`, `mysql.ssl_cert`, `mysql.ssl_key` — `src/config/config_validator.cpp`

**Tables**

- Table name, database, primary key, text-source column, concat column, or filter name that is empty or not a quotable identifier — `src/config/config_tables.cpp`
- Filter type `enum` or `set` — `src/config/config_tables.cpp`
- Filter type `float` — `src/config/config_tables.cpp`
- Any other unsupported filter type — `src/config/config_tables.cpp`. The parser's unsupported-type and missing-required-filter-type diagnostics list all nineteen supported types in schema order.
- `kanji_ngram_size` outside 0–10 — `src/config/config_tables.cpp`
- `where_clause` present — `src/config/config_tables.cpp`
- Invalid required-filter operator — `src/config/config_tables.cpp`
- Boolean required filter with an ordering operator — `src/config/config_tables.cpp`
- `value` present with `IS NULL`/`IS NOT NULL`, or absent with any other operator — `src/config/config_tables.cpp`
- Empty `value` on a non-string filter type — `src/config/config_tables.cpp`
- Boolean `value` on a `string`, `varchar` or `text` filter — `src/config/config_tables.cpp`
- `value` given as an array, object, or null — `src/config/config_tables.cpp`
- A required-filter value that cannot be converted to the declared type, such as `value: "abc"` for `type: int` — `ValidateRequiredFilterValues` in `src/mysql/required_filter_predicate.cpp`. MySQL-enabled builds check these values during normal config loading, `-t`, and TCP `CONFIG VERIFY`, without connecting to the source. The check reports 1004 (`kConfigInvalidValue`).
- Same filter column declared with two different types — `src/config/config_tables.cpp`
- `synonyms.enable: true` with an empty `synonyms.file` — `src/config/config_tables.cpp`
- `..` component or NUL in `synonyms.file` — `src/config/config_tables.cpp`
- Two tables with the same `(database, name)` identity — `src/config/config.cpp`

**Configured columns, checked against MySQL when replication starts**

Every column named by `primary_key`, `text_source` or a filter is looked up with `SHOW FULL COLUMNS` and refused when the initial snapshot and the binlog row image would not produce the same string for it (`src/mysql/ddl_schema_validator.cpp`). Each of these is a hard failure with `kMySQLInvalidSchema`:

- `BINARY`, `VARBINARY`, `TINYBLOB`, `BLOB`, `MEDIUMBLOB`, `LONGBLOB` — `src/mysql/ddl_schema_validator.cpp`
- A character type whose collation is not `utf8mb4_*`, `utf8mb3_*`, `utf8_*` or `ascii_*` — `src/mysql/ddl_schema_validator.cpp`
- Any `ZEROFILL` column: the result set carries the padded digits and the row image the unpadded number — `src/mysql/ddl_schema_validator.cpp`
- `JSON`, `GEOMETRY` and its subtypes, `VECTOR`, `FLOAT`: both paths produce a string and the two differ — `src/mysql/ddl_schema_validator.cpp`, `src/mysql/column_type_support.h`
- A declared type this build does not decode from a row image, such as a vendor type absent from `src/mysql/column_type_support.cpp` — `src/mysql/ddl_schema_validator.cpp`

The types that pass are the ones both paths render identically: the integer widths, `DECIMAL`, `DOUBLE`, `DATE`, `DATETIME`, `TIMESTAMP`, `TIME`, `YEAR`, `BIT`, `CHAR`, `VARCHAR`, the `TEXT` family, `ENUM` and `SET` (`src/mysql/column_type_support.h`).

**Replication**

- `replication.enable: true` with `server_id` of 0, including when the `replication` block is omitted and `enable` defaults to true — final-state validation in `src/config/config_validator.cpp`
- `replication.enable: true` with a `start_from` that is not `snapshot`, `latest`, or `gtid=…` — `src/config/config.cpp`
- `replication.enable: true` with a `gtid=` value that neither the MySQL GTID-set grammar nor the MariaDB GTID-list grammar accepts, including `gtid=,` — `src/config/config.cpp`
- `replication.enable: true` and `auto_initial_snapshot: true` with a `start_from` other than `snapshot` — `src/config/config.cpp`
- `dump.load_on_startup: true` with replication enabled and `start_from` other than `snapshot` — `src/config/config.cpp`

**Network and API**

- `api.http.enable_cors: true` with an empty `api.http.cors_allow_origin` (when HTTP is enabled) — `src/config/config_network.cpp`
- Non-loopback `api.tcp.bind` with an empty `api.admin_token` and no Unix socket — `src/config/config_network.cpp`
- `api.http.enable: true` with a non-loopback `api.http.bind` and an empty `api.admin_token`, independently of how the TCP listener is configured: a Unix socket or a loopback `api.tcp.bind` does not exempt the HTTP listener, and the message names `api.http.bind` — `src/config/config_network.cpp`
- `network.allow_cidrs` containing a universal CIDR while `api.tcp.bind` or an enabled `api.http.bind` is non-loopback — `src/config/config_network.cpp`
- `network.allow_cidrs` entry that is not a valid CIDR — `src/config/config.cpp`
- `api.http.trusted_proxies` entry that is not a numeric IP address — `src/config/config.cpp`
- Bind address containing `/`, `..`, whitespace, or NUL, or that is neither a valid IP literal nor a valid hostname — `src/config/config_validator.cpp`
- `..` component or NUL in `api.unix_socket.path` — `src/config/config.cpp`

**Cache, dump, logging**

- Negative `cache.max_memory_mb` — `src/config/config.cpp`
- `cache.max_memory_mb` above 1048576 — `src/config/config.cpp`
- `cache.max_memory_mb` above 50% of detected physical memory, checked only when `cache.enabled` is true — final-state validation in `src/config/config_validator.cpp`
- `..` component or NUL in `dump.dir` — `src/config/config.cpp`
- `dump.default_filename` that is empty, contains a separator or NUL, or is `..` — `src/config/config.cpp`
- `..` component or NUL in `logging.file` — `src/config/config.cpp`
- Log file or log directory that cannot be created — `src/app/configuration_manager.cpp`
- Running as root — `src/app/application.cpp`

**Referenced files**

`--config-test` additionally opens files the configuration points at and fails if they are missing, irregular, or empty (`src/app/configuration_manager.cpp`): `mysql.ssl_ca`, `mysql.ssl_cert`, `mysql.ssl_key` when `mysql.ssl_enable` is true, and every enabled `tables[].synonyms.file`. A normal startup performs the equivalent synonym check while building table contexts and fails there instead (`src/app/server_orchestrator.cpp`). A normal startup that connects to MySQL performs the same TLS file check before the first connection attempt and exits 78 (`src/app/application.cpp`).

### Warning and continue

- `network.allow_cidrs` empty or omitted — every connection will be denied, health probes included; logged as `network_acl_empty` and startup proceeds (`src/app/server_orchestrator.cpp`).
- Physical memory size cannot be detected — the `cache.max_memory_mb` ratio check is skipped; logged as `config_warning` with reason `system_memory_info_unavailable` (`src/config/config.cpp`).
- `dump.load_on_startup: true` and the dump resolves outside `dump.dir` (a symlink, for example), cannot be read, fails an integrity or identity check, or the MySQL source UUID is unavailable — logged as `startup_dump_load_failed` with `action: fallback_to_mysql_snapshot`. The server then loads uninitialized tables from MySQL in the background (`src/app/server_orchestrator.cpp`).
- `logging.level` outside the enum — logged as "Unknown log level, keeping current level" and startup continues (`src/app/configuration_manager.cpp`). Unreachable through a schema-validated configuration, because the schema enum rejects the value first.
- A synonym term too short to produce an n-gram, which therefore never matches — logged as `synonym_variant_unreachable` (`src/app/server_orchestrator.cpp`).
- `replication.enable: true` and `replication.start_from: snapshot` with neither `replication.auto_initial_snapshot` nor `dump.load_on_startup` — logged as `snapshot_gtid_unavailable`; replication starts at the latest source position and the tables stay uninitialized until `SYNC` or `DUMP LOAD` (`src/app/server_orchestrator.cpp`).
- A failed MySQL connection during startup other than an authentication failure — logged as `mysql_connection_retry` before each further attempt, up to 10 attempts in total (`src/app/server_orchestrator.cpp`).
- The soft limit on open files (`RLIMIT_NOFILE`) is below `api.tcp.max_connections` + 256, or below `api.http.max_connections` + 256 when HTTP is enabled — logged as `open_file_limit_too_low` with `setting`, `max_connections`, `required` and `open_file_limit`, and startup proceeds (`src/server/socket_utils.cpp`). Once the limit is reached, further connections wait without an answer until a descriptor is free on Linux; on macOS the kernel closes them. The shipped systemd unit sets this limit to 65536 (`LimitNOFILE`) and allows the service user 4096 processes and threads (`LimitNPROC`) (`support/systemd/mygramdb.service`).

## Known divergences

There are no known differences between descriptions and behavior.

Neither `README.md` nor anything under `docs/` states a configuration default, so there are no README/docs default divergences to report. `examples/config.yaml`, `examples/config.json`, `examples/config-minimal.yaml`, and `examples/config-minimal.json` are sample configurations rather than statements of default values.
