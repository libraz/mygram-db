# Filter Comparison Semantics

This file is normative. It describes the comparison rule that each filter-evaluating code
path in MygramDB applies today, per value type, and records where two paths that decide the
same question reach different answers. Every claim names the file that implements it, so the
document can be re-verified against the source; see `spec/README.md` for the citation rules
and the check that enforces them.

---

## 1. Two features, two contracts

MygramDB has two independent filtering features. They share a type vocabulary and a
configuration file, and nothing else. Neither one constrains the other.

| | Query filters | `required_filters` |
|---|---|---|
| Surface | `FILTER` clause on TCP, the `filters` object on HTTP | `tables[].required_filters` in the configuration file |
| Question answered | Which of the already-indexed documents does this query return? | Which rows are in the index at all? |
| Evaluated | Per request, in memory | Twice: once as SQL in the initial-load `SELECT`, once in C++ per binlog row event |
| Value comparison sites | `ApplyFilters`, `ApplyFiltersWithBitmap`, `FilterBitmapCandidates` (`src/server/search_pipeline.cpp`), `FilterIndex` (`src/storage/filter_index.cpp`) | Both sites render one `RequiredFilterPredicate` (`src/mysql/required_filter_predicate.h`): `BuildInitialLoadSelectQuery` calls `SqlPredicate` (`src/loader/initial_loader.cpp`), `BinlogFilterEvaluator::CompareFilterValue` calls `Matches` (`src/mysql/binlog_filter_evaluator.cpp`) |
| Operator set | `=` `!=` `>` `>=` `<` `<=` `IS NULL` `IS NOT NULL` (`src/query/query_parser.h`) | `=` `!=` `<` `>` `<=` `>=` `IS NULL` `IS NOT NULL` (`src/config/config-schema.json`) |
| Type declaration | Not declared per filter; the comparison is dispatched on the type the value was stored as | Declared per filter as `type` (`src/config/config-schema.json`) |

A document excluded by `required_filters` is not in the index, so no query filter can
return it. A document admitted by `required_filters` is subject to query filters
independently — the same column may be used by both, with different results, because the
comparison rules differ (sections 2 and 3).

Both features conjoin their conditions. Query filters are ANDed
(`src/server/search_pipeline.cpp`);
required filters are ANDed both in the emitted SQL (`src/loader/initial_loader.cpp`)
and in the evaluator (`src/mysql/binlog_filter_evaluator.cpp`).

---

## 2. Query filter comparison, per value type

### 2.1 The two paths and how one is chosen

Every call site routes through `ApplyFiltersWithBitmap` or, for a query without search text,
`FilterBitmapCandidates` (`src/server/search_pipeline.cpp`). Both evaluate each condition by
one of two strategies that decide every row by the same rule:

| Path | Mechanism |
|---|---|
| **Bitmap** | Each condition selects a bitmap from the filter index, which is then intersected with the candidate set (`=`, `>`, `>=`, `<`, `<=`, `IS NOT NULL`) or subtracted from it (`!=`, `IS NULL`). `=`/`!=` OR the per-value bitmaps of every type interpretation of the value; the ordering operators OR the bitmaps of the stored values satisfying the operator, solved per stored type (`FilterIndex::OrRangeBitmapInto`, `src/storage/filter_index_range.cpp`); the presence operators use the column's presence bitmap (`FilterIndex::OrPresentBitmapInto`) |
| **Per document** | Fetches each candidate's stored values and compares them with the filter value, dispatching on the stored type (`ApplyFilters`, `src/server/search_pipeline.cpp`). Ordering operators go through `FilterValueMatchesRange` (`src/storage/filter_index_range.cpp`), the rule the bitmap path's range solver applies |

Both functions choose the same way. Every `=`, `!=`, `IS NULL` and `IS NOT NULL` condition
takes the bitmap path first. The ordering operators follow on the candidates that survive: per
document when fewer than `kRangeBitmapMinCandidates` (4096) remain
(`src/server/search_pipeline.h`), on the bitmap path otherwise, since a range bitmap costs the
stored values in the range rather than the candidates. Either function falls back to the
per-document path for every condition when a bitmap cannot be allocated, which changes no row.

A null filter index also selects the per-document path, but is not reachable: `DocumentStore`
constructs a `FilterIndex` eagerly (`src/storage/document_store.cpp`) and replaces it
rather than clearing it (`src/storage/document_store_persistence.cpp`), so `GetFilterIndex()`
(`src/storage/document_store_retrieval.cpp`) never returns null.

### 2.2 Filter-value conversion

The filter value arrives as an unstructured string on both surfaces. It is converted once per
request, before the candidate loop, into every interpretation it admits
(`src/server/search_pipeline.cpp`). Each interpretation is produced by `ConvertFilterValue`
(`src/storage/filter_value_conversion.cpp`), the same function that converts column values at initial load
and in replication, called with the type named below:

| Interpretation | Converter type | Rule |
|---|---|---|
| `bool` | `boolean` | lowercased, then `1`/`true` is true and `0`/`false` is false; so `TRUE` and `True` are recognized |
| `double` | `double` | `std::from_chars`, whole string must be consumed; `nan` and `inf` are accepted |
| `int64_t` | `bigint` | `std::from_chars`, whole string must be consumed |
| `uint64_t` | `bigint_unsigned` | `std::from_chars`, whole string must be consumed |

An interpretation the converter refuses is absent. Because `std::from_chars` accepts neither a
leading `+` nor leading whitespace, a filter value written as `+5` has no numeric
interpretation.

**A value no interpretation of the stored type admits matches nothing under `=` and keeps
every candidate under `!=`, on both paths.** The ordering operators match nothing. This is the
rule for `FILTER flag = yes`, `FILTER flag != maybe` and `FILTER n != abc`, on either path.

An integer column is compared by numeric value, so the ordering operators accept a value that has
either integer interpretation: `FILTER n > -1` keeps every non-NULL row of an unsigned column and
`FILTER n < 9223372036854775808` every non-NULL row of a signed one. Under `=` such a value still
matches nothing, because no stored value of the column can equal it. `-0` is the number zero, so
`FILTER n = -0` keeps the rows holding 0 and `FILTER n != -0` drops them, whether the column is signed
or unsigned.

### 2.3 Comparison rule per stored type

The stored value's type is fixed by the column's configured `type` at ingest
(`src/mysql/rows_parser_filter.cpp`); the query does not declare one. Both paths
therefore behave as a dispatch on the stored type. The bitmap column describes `=`/`!=`; the
ordering operators follow `FilterValueMatchesRange` (`src/storage/filter_index_range.cpp`) on both
paths, and the presence operators are described in 2.5. Every citation in this table is
`src/server/search_pipeline.cpp` unless the cell names another file.

| Stored type | Configured `type` that produces it | Operators | Per-document rule | Bitmap rule (`=`/`!=`) | Agree? |
|---|---|---|---|---|---|
| `std::string` | `string`, `varchar`, `text` | all six | Byte-exact compare of the stored bytes against the raw filter value, ordered by unsigned byte; no collation, no case folding (`src/utils/comparison_utils.h`, `src/storage/filter_index_range.cpp`) | Key is `\x0B` + the raw bytes; equality is byte-exact (`src/storage/filter_index_value_key.cpp`, `src/server/search_pipeline.cpp`) | Yes |
| `bool` | `boolean` | all six (`<`/`>` order `false` before `true`) | Compares the stored bool against the bool interpretation; with none, the rule in 2.2 | A bool key is emitted only for a value with a bool interpretation (`1`, `true`, `0`, `false`, any case) | Yes |
| `double` | `double` | all six | `=`/`!=` compare the 64-bit object representation; `<` `>` `<=` `>=` compare numerically, and a NaN on either side never matches; requires the `double` interpretation | Key is `\x0C` + the little-endian object representation; equality is bit-exact (`src/storage/filter_index_value_key.cpp`) | Yes — by construction, see 2.4 |
| `TimeValue` | `time` | all six | `=`/`!=` compare `seconds` against the `int64_t` interpretation; `<` `>` `<=` `>=` compare numerically against either integer interpretation. With neither, as for `01:00:00`, the rule in 2.2 | A `TimeValue` key is emitted only when the value parses as `int64_t` | Yes |
| `int8_t`, `int16_t`, `int32_t`, `int64_t` | `tinyint`, `smallint`, `int`/`mediumint`, `bigint`, and also `datetime`, `date`, `timestamp` (stored as an epoch-second `int64_t`) | all six | `=`/`!=` widen the stored value to `int64_t` and compare against the `int64_t` interpretation; `<` `>` `<=` `>=` compare numerically against either integer interpretation | Keys for `int64_t` and every narrower signed width the value fits are all ORed in | Yes |
| `uint8_t`, `uint16_t`, `uint32_t`, `uint64_t` | `tinyint_unsigned`, `smallint_unsigned`, `int_unsigned`/`mediumint_unsigned`, `bigint_unsigned` | all six | `=`/`!=` widen the stored value to `uint64_t` and compare against the `uint64_t` interpretation, so a negative filter value never matches `=`; `<` `>` `<=` `>=` compare numerically against either integer interpretation, so every stored value is greater than a negative one | Keys for `uint64_t` and every narrower unsigned width the value fits are all ORed in | Yes |
| `std::monostate` (SQL NULL) | any | all eight | Matches `!=` and `IS NULL`, nothing else | NULLs are never inserted into the index (`src/storage/filter_index.cpp`), so `=` cannot select them and `!=` cannot subtract them | Yes |

Consequences worth stating explicitly, because they follow from the table rather than from
any per-type special case:

- **Temporal query filters take epoch seconds only.** `datetime`, `date` and `timestamp`
  columns are stored as `int64_t` epoch seconds (`src/mysql/rows_parser_filter.cpp`),
  so a query filter value must parse as an integer. `FILTER created_at >= 2024-01-01` has no
  integer interpretation and matches nothing. This is the opposite of `required_filters`,
  which accepts ISO 8601 (section 3.2).
- **`time` query filters take seconds only**, for the same reason
  (`src/server/search_pipeline.cpp`) — again the opposite of `required_filters`,
  which additionally accepts `HH:MM:SS` (`src/mysql/required_filter_predicate.cpp`).
- **A filter naming an unindexed column returns no rows for `=`, the ordering operators and
  `IS NOT NULL`, and all rows for `!=` and `IS NULL`.** On the per-document path the value
  reads back as absent and is treated as NULL (`src/server/search_pipeline.cpp`); on the
  bitmap path the column lookup fails and the selected bitmap stays empty (`src/storage/filter_index.cpp`, `src/storage/filter_index_range.cpp`).
- **No query filter comparison uses a tolerance.** `=`/`!=` on a `double` compare object
  representations (2.4); the ordering operators compare exactly in the stored type's class
  (`FilterValueMatchesRange`, `src/storage/filter_index_range.cpp`).

### 2.4 DOUBLE equality

`DOUBLE` equality is decided on the **stored object representation**, identically on both
paths, and this is a deliberate consequence of the bitmap index shape.

**Bitmap path.** The index is a map from a serialized value key to a Roaring bitmap
(`src/storage/filter_index.cpp`). A `double` serializes to the tag byte `\x0C`
followed by the little-endian byte image of the `double`
(`src/storage/filter_index_value_key.cpp`). Equality is a hash-map lookup on that key
(`src/storage/filter_index.cpp`), so it can only ever select values whose 64 bits are
identical to the filter value's 64 bits.

**Per-document path.** `DoubleValuesIdentical` `memcpy`s both operands into `uint64_t` and
compares the integers (`src/server/search_pipeline.cpp`). It is used for `EQ` and,
negated, for `NE` (`src/server/search_pipeline.cpp`). The ordering operators do
not go through it and compare numerically
(`src/storage/filter_index_range.cpp`).

The two paths therefore agree, and both differ from IEEE 754 `==` in two places:

| Case | IEEE 754 `==` | Both query-filter paths |
|---|---|---|
| stored `-0.0`, filter value `0` or `0.0` | true | **false** — the sign bit differs, so the object representations differ, so the bitmap key differs and `DoubleValuesIdentical` returns false |
| stored `-0.0`, filter value `-0.0` | true | true — `std::from_chars` produces `-0.0` (`src/server/search_pipeline.cpp`) and the representations match |
| stored NaN, filter value NaN with the same payload | false | true — the comparison is on bits, not on IEEE equality |

The NaN row is unreachable through normal ingest. Stored `double` values come from a MySQL
`DOUBLE`, which cannot hold NaN or an infinity, so neither can ever become a stored filter
value. A query filter value of `nan` or `inf` does parse — `std::from_chars` accepts those
spellings (`src/storage/filter_value_conversion.cpp`) — so `FILTER x = nan` is a well-formed request that
matches nothing and `FILTER x != nan` is one that matches every non-NULL row.

Ordinary decimal values are affected by the exactness rule whenever the decimal is not
representable: a column storing the result of `0.1 + 0.2` is not matched by the filter value
`0.3`, on either path.

### 2.5 Presence conditions

`IS NULL` matches a document with no stored value for the column; `IS NOT NULL` matches one
with a stored value. The bitmap path subtracts or intersects the column's presence bitmap
(`FilterIndex::OrPresentBitmapInto`, `src/storage/filter_index.cpp`); the per-document path
tests whether the fetched value is absent or `std::monostate`
(`src/server/search_pipeline.cpp`). Both decide the same rows.

A document has no stored value when the MySQL value is NULL and when the value could not be
converted to the configured type at ingest, because that value is omitted from the filter
map (3.4). The second case differs from MySQL and from `required_filters`, which judge such a
value `IS NOT NULL` (3.4): a zero `DATE` row admitted by `required_filters` with `IS NOT NULL`
on that column matches `FILTER col IS NULL`. The `!=` operator already treats those rows as
NULL (2.3), so the query-time rule is one rule for every operator.

A column that is not a configured filter column has no stored value in any document:
`IS NULL` matches every candidate and `IS NOT NULL` none.

---

## 3. `required_filters` membership, per value type

### 3.1 One declaration, two renderings

The two evaluations are not two implementations. Each `required_filters` entry is resolved
once into a `RequiredFilterPredicate` (`src/mysql/required_filter_predicate.h`), which
holds one **comparison domain** and a target value already expressed in that domain. The SQL conjunct and the C++ verdict are
the only two things that can be obtained from it:

| Obtained by | Produces | Used at |
|---|---|---|
| `SqlPredicate(quoted_column)` (`src/mysql/required_filter_predicate.cpp`) | one `WHERE` conjunct | `BuildInitialLoadSelectQuery` (`src/loader/initial_loader.cpp`) |
| `Matches(value)` (`src/mysql/required_filter_predicate.cpp`) | membership for one decoded row value | `BinlogFilterEvaluator::CompareFilterValue` (`src/mysql/binlog_filter_evaluator.cpp`) |

Both dispatch over the same variant, each through an overload set with one function per
domain and no generic fallback (`src/mysql/required_filter_predicate.cpp`). A domain that can be rendered as SQL but
cannot decide membership, or the reverse, does not compile. Nothing else in the tree renders
a required-filter comparison or evaluates one.

`RequiredFilterPredicate::Resolve` validates the operator, bounds the configured value at 1 MiB, and parses it into the comparison domain (`src/mysql/required_filter_predicate.cpp`, `src/mysql/required_filter_predicate.h`). MySQL-enabled builds perform this check when reading the config for normal startup, `-t`, or `CONFIG VERIFY`. An invalid configured threshold is rejected with 1004 (`kConfigInvalidValue`) before a snapshot or replication can use it.

The ingest paths also handle resolution errors defensively. If an initial-load predicate cannot be rendered, the load fails with `kStorageSnapshotBuildFailed` (5009). If a required predicate cannot be resolved during replication, the row is rejected. A missing decoded filter value is evaluated under the rules in §3.4 when the raw value is available. A required-filter column absent from the row altogether rejects the row. (`src/loader/initial_loader.cpp`, `src/mysql/binlog_filter_evaluator.cpp`.)

The schema constrains the JSON shape of `value` to a string, a number, or a boolean. `ParseRequiredFilterConfig` checks whether the operator requires or forbids a value and whether an empty value is accepted (`src/config/config.cpp`). `ValidateRequiredFilterValues` in `src/mysql/required_filter_predicate.cpp` applies the declared comparison domain after parsing. For example, it rejects `value: "abc"` for `type: int` with 1004. This check concerns the configured threshold. Values found in source rows follow §3.4.

Two literal encoders build the right-hand side. `EncodeMySQLStringLiteral` renders bytes as
`_utf8mb4 X'<hex>'`, a byte-exact character literal that keeps the column's implicit
collation (`src/utils/sql_utils.cpp`). `FormatMySQLDoubleLiteral` renders a double in
exponent form with enough digits to round-trip it, which also makes MySQL read it as an
approximate value rather than an exact `DECIMAL` (`src/utils/sql_utils.cpp`).
Numbers are always re-rendered from the parsed target, never copied from the configured
text, so no configured string reaches the server outside a literal encoder.

`IS NULL` and `IS NOT NULL` resolve to a domain that never reads the configured value at all
(`src/mysql/required_filter_predicate.cpp`): the SQL is the bare column followed by
the operator, and the verdict is the column's NULL state. They agree for every type.

### 3.2 Per-type table

`type` accepts the nineteen values in the two filter enums in `src/config/config-schema.json`. `SupportedFilterTypes` in `src/config/config.cpp` lists the same names in schema order for validation and diagnostics. The schema accepts eight operators. Config loading restricts `boolean` to `=`, `!=`, `IS NULL`, and `IS NOT NULL`.

**`float`, `enum` and `set` are not filter types.** None of the three appears in the schema
enum, so a configuration naming one fails to load with `kConfigValidationError` (1002) and
the message `instance not found in required enum`. `ValidateFilterType`
(`src/config/config.cpp`) refuses them a second time with `kConfigInvalidValue`
(1004) and states the reason: a `FLOAT` column is rendered to six significant digits in a
result set while a binlog row image carries the whole stored value, and `ENUM`/`SET` labels
are not available from binlog row events without extra metadata, so in either case the
initial load and replication would filter the same row differently. A `DOUBLE` column with
`type: double` is the supported approximate-numeric filter. Both gates apply to the optional
`filters` list as well as to `required_filters` (`src/config/config.cpp`).

Each accepted type maps to one domain, and the domain fixes both renderings. Below, `V` is
the configured value and `` `c` `` the quoted column. Every citation in this table is
`src/mysql/required_filter_predicate.cpp` unless the cell names another file.

| Type | Domain | Initial-load SQL predicate emitted | Binlog evaluator rule |
|---|---|---|---|
| `string`, `varchar`, `text` | bytes | `` CAST(`c` AS BINARY) op _utf8mb4 X'<hex V>' `` | byte-exact lexicographic compare against `V` |
| `tinyint`…`bigint`, and every `_unsigned` width below `bigint_unsigned` | signed 64-bit | `` `c` op <decimal> ``, re-rendered from the parsed target | stored value widened to `int64_t`, `V` parsed as `int64_t` |
| `bigint_unsigned` | unsigned 64-bit | `` `c` op <decimal> `` | `uint64_t` compare, `V` parsed as `uint64_t` |
| `float` | single-precision — unreachable | **Rejected at configuration load** with `kConfigValidationError` (1002) from the schema enum and `kConfigInvalidValue` (1004) from `ValidateFilterType` (`src/config/config.cpp`); the domain is implemented in `Resolve`, `SqlRenderer` and `MembershipTest` and would emit `` `c` op CAST(<double literal> AS FLOAT) ``, but no configuration reaches it | not reached |
| `double` | IEEE double | `` `c` op <double literal> `` | exact `double` compare |
| `boolean` | 1/0 | `` `c` op 1 `` or `` `c` op 0 `` | `V` lowercased, then `1`/`true` → true and `0`/`false` → false |
| `datetime`, `date` | wall clock | bare-column bounds (below) against whole-second literals `_utf8mb4 X'<YYYY-MM-DD HH:MM:SS>'`, `V` resolved to an instant and written back in `mysql.datetime_timezone` | epoch compare against the epoch the column's wall clock was read as |
| `timestamp` | UTC epoch | bare-column bounds against whole-second literals written in UTC | epoch compare |
| `time` | seconds since midnight | bare-column bounds against clock literals `_utf8mb4 X'<[-]HH:MM:SS>'`, `V` resolved to seconds and written back as a clock | seconds compare against the decoded `TimeValue.seconds` |
| any type, `IS NULL` / `IS NOT NULL` | NULL state | `` `c` IS NULL `` / `` `c` IS NOT NULL `` | tests for `std::monostate` |

Two of the domains deliberately do extra work so that the server decides membership the way
the evaluator does:

- **Text is cast to `BINARY`** because the default `utf8mb4_0900_ai_ci` is case-insensitive
  and would admit rows the byte comparison rejects.
- **Temporal comparisons are bounds on the bare column.** The binlog decode keeps whole
  seconds, so with `x` the target in whole seconds the SQL is, from one builder
  (`RenderTruncatedRange`, `src/mysql/required_filter_predicate.cpp`):

  | Operator | SQL |
  |---|---|
  | `=` | `c >= L(x) AND c < L(x+1)` |
  | `!=` | `c < L(x) OR c >= L(x+1)` |
  | `<` / `<=` | `c < L(x)` / `c < L(x+1)` |
  | `>` / `>=` | `c >= L(x+1)` / `c >= L(x)` |

  `L` is the literal for an instant (`datetime`, `date`: wall clock in `mysql.datetime_timezone`;
  `timestamp`: wall clock in UTC, which is how the connection reads a `TIMESTAMP`). A `DATE`
  column compared against a datetime-shaped literal is promoted to midnight rather than the
  literal being truncated to a date. For `time`, whose decode truncates toward zero, a
  non-positive `x` uses `c > L(x-1)` for "at least `x`" and `c <= L(x-1)` for "below `x`", so
  `-10:00:00.500` is seen as `-10:00:00` exactly as the decode sees it. A bound past the end of
  the column's range is the constant it implies (`c IS NOT NULL` or `1 = 0`), and a NULL
  column satisfies no bound.

**The same threshold string means different instants on `datetime` and on `timestamp`.**
This is not a disagreement between the two evaluation sites — they agree with each other for
both types — but between the two types. A `TIMESTAMP` column's value is converted to an epoch
with a fixed `+00:00`, because the connection renders it in UTC; a `DATETIME` column's value
is converted with `mysql.datetime_timezone` (`src/mysql/rows_parser_filter.cpp`). The
configured threshold, however, is resolved with `mysql.datetime_timezone` in both cases
(`src/mysql/required_filter_predicate.cpp`). An ISO 8601 threshold on a `DATETIME` column
is therefore compared wall-clock against wall-clock — the offsets cancel and the setting has
no effect — while the same string on a `TIMESTAMP` column is shifted by
`mysql.datetime_timezone` before being compared against a true UTC epoch. The two coincide
only when `mysql.datetime_timezone` is `+00:00`.

The DDL validator independently requires the configured `type` to match the column's actual
declared type before any of this runs (`src/mysql/ddl_schema_validator.cpp`), so a `double`
filter cannot be pointed at a
`VARCHAR` column. `boolean` is accepted only against `tinyint(1)`
(`src/mysql/ddl_schema_validator.cpp`); `string`/`varchar`/`text` are accepted
against `char`, `varchar` and every `text` width (`IsFilterTypeCompatible`,
`src/mysql/ddl_schema_validator.cpp`). A string filter cannot be placed on a `BINARY`,
`VARBINARY` or `BLOB` column: every configured column, filters included, is refused with
one of those types before the type match runs, because the snapshot and binlog paths do not
share a lossless representation for binary strings (`ValidateConfiguredColumnEncoding`,
`src/mysql/ddl_schema_validator.cpp`).

### 3.3 What neither side can observe

**Trailing spaces on a `CHAR(N)` column are invisible to both.** MySQL strips them when
retrieving a `CHAR` value, so `` CAST(`c` AS BINARY) `` sees the stripped bytes; the binlog
row image is written unpadded for the same reason, so the decoder sees the stripped bytes
too. Measured on MySQL 8.4 for `CHAR(6)` in both `ascii` and `utf8mb4`, holding `'xy '`:
`HEX(c)` and `HEX(CAST(c AS BINARY))` are both `7879`, and the row image decodes to `'xy'`.
The two sides therefore agree, and the shared consequence is that a configured value ending
in a space never matches a `CHAR(N)` row on either surface. `CHAR` columns are reachable: the
DDL validator accepts `char` for the `string`/`varchar`/`text` filter types
(`src/mysql/ddl_schema_validator.cpp`).

### 3.4 A value that fails conversion

When a column's text cannot be converted to the configured type — a `TINYINT(1)` holding `2`,
a zero `TIMESTAMP`, a zero `DATE` or `DATETIME` — both ingest paths log a warning and omit
that filter from the document's filter map (`src/loader/initial_loader.cpp`,
`src/mysql/rows_parser_filter.cpp`). Membership is still decided by the same verdict on both
routes. The initial load's `WHERE` clause has already judged the row; replication reaches that
verdict with `RequiredFilterPredicate::MatchesUndecodedValue`
(`src/mysql/required_filter_predicate.cpp`), called when a required column is absent from a
row's filter map (`src/mysql/binlog_filter_evaluator.cpp`; row images are always `FULL`, so
absence means the value did not decode), given the column's raw text:

| Domain | Verdict for a non-NULL value that did not decode |
|---|---|
| `IS NULL` / `IS NOT NULL` | `IS NOT NULL` holds, `IS NULL` does not |
| `boolean` | the value is neither 0 nor 1, so `!=` holds and `=` does not |
| `timestamp` | the zero timestamp orders before every instant: `!=`, `<` and `<=` hold, the rest do not (its raw text is ordered like a `datetime`) |
| `datetime`, `date` | the server compares a zero or partly zero date as a datetime ordered by its components (`0000-00-00` before every real instant, `2024-00-00` before `2024-01-01`). The verdict applies the same half-open bounds the `WHERE` clause renders for target `x`: `<` is `< L(x)`, `<=` is `< L(x+1)`, `>` is `>= L(x+1)`, `>=` is `>= L(x)`, `=` is both `>= L(x)` and `< L(x+1)`, `!=` is either `< L(x)` or `>= L(x+1)`, where `L` is the whole-second literal. A value ordered between `L(x)` and `L(x+1)` therefore satisfies `<=`, `>=` and `!=` but not `<`, `>` or `=` (`2024-00-00 00:00:00` satisfies `<= 2023-12-31 23:59:59`) |
| every other type | no stored value fails to decode; the row is rejected |

The same row content is therefore in the index after a cold start and after the next update to
that row.

---

## 4. Known divergences

Each entry states both sides with citations. These are descriptions of what the code does,
not a list of intentions.

### 4.1 The initial-load text predicate is not sargable

`` CAST(`c` AS BINARY) `` wraps the column in a function, which prevents MySQL from using an
index on that column (`src/mysql/required_filter_predicate.cpp`). The wrap exists to make the
SQL agree with the evaluator, and it costs the index. See section 5.

### 4.2 A value that fails conversion is NULL to query filters only

A non-NULL value that could not be converted at ingest is judged `IS NOT NULL` by
`required_filters` and by MySQL, and `IS NULL` by query filters, because no value is stored
for it. See sections 2.5 and 3.4.

---

## 5. Sargability and cost

Each initial-load attempt that reaches the snapshot query sends one streaming `SELECT` for one table (`src/loader/initial_loader.cpp`). An automatic retry that reaches the query reads the table again. The shape of the WHERE predicate determines whether MySQL can use an index. `src/mysql/required_filter_predicate.cpp` emits the predicates below.

| Type | Left-hand side emitted | Right-hand side emitted | Index usable |
|---|---|---|---|
| any type, `IS NULL` / `IS NOT NULL` | bare column | — | Yes |
| `string`, `varchar`, `text` | `` CAST(`c` AS BINARY) `` | character literal | **No** — the column is wrapped in a function |
| `date`, `datetime`, `timestamp` | bare column | character literals, as range bounds | Yes — MySQL folds each constant to the column's temporal type |
| `time` | bare column | clock literals `_utf8mb4 X'<hex [-]HH:MM:SS>'`, as range bounds | Yes — same constant folding |
| all integer types, `double`, `boolean` | bare column | bare numeric literal | Yes |
| `float` | bare column | `CAST(<double literal> AS FLOAT)` | n/a — the domain is implemented but unreachable, because the type is refused at configuration load, so no predicate is ever emitted (§3.2) |

Three further properties bear on the cost of an initial load:

- **The one non-sargable case is the common one.** A `required_filters` entry on a status
  or category `VARCHAR` — the most common shape — forces a full scan of the table. Every
  temporal cutoff is sargable, so the choice of MySQL column type for a load-narrowing filter
  can decide whether the load scans or seeks.
- **The `SELECT` is always ordered by the primary key**
  (`src/loader/initial_loader.cpp`). With a non-sargable `WHERE` this is a scan plus
  either a primary-key-ordered traversal or a filesort of the surviving rows.
- **Only the columns actually needed are selected** — primary key, text source columns,
  required-filter columns and optional-filter columns, deduplicated in that order
  (`src/loader/initial_loader.cpp`) — so a covering index on those columns can serve
  the query where the predicate permits an index at all.

The evaluator has no comparable cost story: it runs per row event over values already
decoded from the event, in configuration order, short-circuiting on the first false
(`src/mysql/binlog_filter_evaluator.cpp`).
