# Persistence Formats

This file is normative. It describes the on-disk artifacts MygramDB writes and the exact set of format versions the current code accepts when reading them. The version-acceptance policy in this document is a hard compatibility contract: narrowing it — refusing a version that is accepted today, or adding a load-time check that rejects an artifact an earlier release wrote — is an externally visible surface change, not an internal refactor.

A dump file is a nested artifact. The outer container (`.dmp`) carries its own version; inside it, every table contributes an independently versioned index payload and an independently versioned document-store payload. The three version numbers advance independently and are documented separately below.

## 1. Dump (snapshot) container format

### 1.1 Fixed file header

Every dump, regardless of container version, begins with the same 8 bytes (`src/storage/dump_format.h`).

| File offset | Width | Field | Meaning |
|---|---|---|---|
| 0 | 4 | `magic` | ASCII `MGDB`, byte-for-byte, not endian-converted (`src/storage/dump_format_v2_writer.cpp`) |
| 4 | 4 | `version` | Container format version, little-endian `uint32` (`src/storage/dump_format_v2_writer.cpp`) |

All multi-byte integers in every dump section are written little-endian and converted on both ends (`src/utils/binary_io.h`, `src/utils/endian_utils.h`). Strings are length-prefixed with a little-endian `uint32` and are not NUL-terminated (`src/storage/dump_format_v1_internal.h`). The writer rejects a string longer than `UINT32_MAX` before narrowing its length. Config strings are checked before serialization against the same per-field limits the reader uses: identifiers 1 KiB, values 4 KiB, and paths 8 KiB (`src/storage/dump_format_limits.h`, `src/storage/dump_format_v1_config.cpp`). Compatibility metadata applies the identifier limit to `memory.verify_text` and the value limit to the source server UUID (`src/storage/dump_format_v1_config.cpp`). Document-store normalized and original text are capped at 16 MiB; the general fallback string read limit is 1 MiB (`src/storage/dump_format_limits.h`, `src/storage/dump_format_v1_internal.h`). Config vector counts are capped at 10,000 tables, 1,000 concatenated columns per table, 1,000 required filters and 1,000 optional filters per table, and 10,000 CIDRs (`src/storage/dump_format_limits.h`). GTIDs are bounded at 64 KiB in both container versions, and both writers reject a longer one before emitting any byte (`src/storage/dump_format_v1.h`, `src/storage/dump_format_v1_writer.cpp`, `src/storage/dump_format_v2_writer.cpp`).

Container versions that exist: `V1 = 1` and `V2 = 2` (`src/storage/dump_format.h`).

### 1.2 Container V1 layout

`WriteDumpV1` emits, after the fixed header (`src/storage/dump_format_v1_writer.cpp`):

| File offset | Width | Field | Meaning |
|---|---|---|---|
| 8 | 4 | `header_size` | `32 + gtid.size()`. A literal `0` is accepted as well and means the writing release never recorded the field (`src/storage/dump_format_v1.h`) |
| 12 | 4 | `flags` | See below |
| 16 | 8 | `dump_timestamp` | Unix seconds at write time |
| 24 | 8 | `total_file_size` | Patched in place after the body is written (offset constant `src/storage/dump_format_v1.h`) |
| 32 | 4 | `file_crc32` | Patched in place last (offset constant `src/storage/dump_format_v1.h`) |
| 36 | 4 | `gtid_length` | |
| 40 | N | `gtid` | UTF-8 replication position |

Every citation in this table is `src/storage/dump_format_v1.cpp` unless the cell names another file.

The header struct's own doc comment (`src/storage/dump_format_v1.h`) tabulates the same fields relative to the start of the V1 header; add 8 to convert those to file offsets.

The body follows immediately:

```
config_len      : uint32          # SerializeConfig + SerializeCompatibilityMetadata, concatenated
config_data     : config_len bytes
stats_len       : uint32          # 0 when no DumpStatistics was supplied
stats_data      : stats_len bytes
table_count     : uint32
  per table:
    table_name        : uint32 length + bytes
    table_stats_len   : uint32          # 0 when absent
    table_stats_data  : table_stats_len bytes
    index_len         : uint64
    index_data        : index_len bytes   # section 2
    docstore_len      : uint64
    docstore_data     : docstore_len bytes # section 3
```

The statistics length field is always present even with no statistics (`src/storage/dump_format_v1_writer.cpp`). Compatibility metadata is appended *inside* the config section rather than getting its own section (`src/storage/dump_format_v1_writer.cpp`), and the reader only decodes it when `flags_v1::kHasCompatibilityMetadata` is set.

V1 flags (`src/storage/dump_format.h`): `kCompressed = 0x1`, `kEncrypted = 0x2`, `kIncremental = 0x4`, `kWithStatistics = 0x8`, `kWithCRC = 0x10`, `kHasCompatibilityMetadata = 0x20`. `WriteDumpV1` sets `kWithCRC | kHasCompatibilityMetadata`, plus `kWithStatistics` when statistics are supplied (`src/storage/dump_format_v1_writer.cpp`). The first three are declared but never set and never read anywhere in the tree.

### 1.3 Container V2 layout

`WriteDumpV2` emits, after the fixed header (`src/storage/dump_format_v2_writer.cpp`):

| File offset | Width | Field | Meaning |
|---|---|---|---|
| 8 | 4 | `header_size` | `36 + gtid.size()` |
| 12 | 4 | `flags` | See below |
| 16 | 8 | `dump_timestamp` | Unix seconds at write time |
| 24 | 8 | `total_file_size` | Patched in place (offset constant `src/storage/dump_format_v2.h`) |
| 32 | 4 | `file_crc32` | Patched in place last (offset constant `src/storage/dump_format_v2.h`) |
| 36 | 4 | `section_count` | Patched in place (offset constant `src/storage/dump_format_v2.h`) |
| 40 | 4 | `gtid_length` | |
| 44 | N | `gtid` | UTF-8 replication position |

Every citation in this table is `src/storage/dump_format_v2.cpp` unless the cell names another file.

The body is a flat run of exactly `section_count` sections. Each section is a 16-byte envelope followed by its data (`src/storage/dump_format.h`, written at `src/storage/dump_format_v2.cpp`):

| Envelope offset | Width | Field |
|---|---|---|
| 0 | 4 | `type` (`SectionType`, little-endian `uint32`) |
| 4 | 4 | `crc32` of the section data only |
| 8 | 8 | `data_length` of the section data |

Section types (`src/storage/dump_format.h`): `kConfig = 1`, `kStatistics = 2`, `kTableData = 3`, `kTableBM25 = 5`, `kTableSynonyms = 7`, `kCompatibilityMetadata = 8`.

`WriteDumpV2` emits, in this order: one `kConfig` section, one `kCompatibilityMetadata` section, an optional `kStatistics` section, then one `kTableData` section per table (`src/storage/dump_format_v2_writer.cpp`). `kTableBM25` and `kTableSynonyms` are never written.

A `kTableData` section's payload has the same shape as one V1 table entry — name, table-stats length + data, `uint64` index length + data, `uint64` docstore length + data (`src/storage/dump_format_v2_writer.cpp`). There is no `table_count` field in V2; the table count is the number of `kTableData` sections.

V2 flags (`src/storage/dump_format.h`): `kWithStatistics = 0x8`, `kWithCRC = 0x10`, `kHasBM25Data = 0x20`, `kHasSynonymData = 0x80`. `WriteDumpV2` sets `kWithCRC`, plus `kWithStatistics` when statistics are supplied (`src/storage/dump_format_v2_writer.cpp`). `kHasBM25Data` and `kHasSynonymData` are never set and never read.

Table sections are streamed straight to the file descriptor, and their envelope CRC and length are patched back afterwards (`src/storage/dump_format_v2_writer.cpp`).

### 1.4 What changed between V1 and V2

- V1 is a flat sequence of implicitly ordered sections; V2 wraps each section in a self-describing envelope, so a reader that meets an unrecognized `SectionType` skips `data_length` bytes and continues (`src/storage/dump_format_v2_reader.cpp`).
- V1 has one file-level CRC32 and nothing else; V2 adds a per-section CRC32 in every envelope, verified as the section is decoded (`src/storage/dump_format_v2_reader.cpp`).
- V1 folds compatibility metadata into the tail of the config section behind a header flag; V2 gives it a dedicated `kCompatibilityMetadata` section (`src/storage/dump_format_v2_writer.cpp`).
- V2's compatibility metadata carries the MySQL source server UUID; V1's, as written, carries an empty UUID and the V1 reader never reports it, so a V1 dump's source is unknown (see §4.3).
- V2 adds `section_count` to the header, and rejects `section_count == 0` (`src/storage/dump_format_v2.cpp`).

### 1.5 Compression

**No dump section is compressed, in either container version.** There is no compression framing to document. The `flags_v1::kCompressed` bit (`src/storage/dump_format.h`) is declared and never set or tested by any code path. lz4 is linked into the build, but only for query-result caching (`src/cache/result_compressor.cpp`, `src/cache/query_cache.cpp`); no storage or index translation unit references it.

### 1.6 Integrity

Checksums are CRC32 as implemented by zlib, polynomial `0xEDB88320` (`src/utils/crc32.h`, `src/storage/dump_format_v2.cpp`).

**File-level CRC32.** Covers the entire file from byte 0 to `total_file_size`, with the 4 bytes of the `file_crc32` field itself substituted with zeros (`src/storage/dump_format_internal.cpp`, and the `pread`-based variant `src/storage/dump_format_internal.cpp`). The seed is 0.

Before the CRC is checked, both readers compare the actual file size against `total_file_size` and refuse a mismatch — this is the truncation and append detector (`src/storage/dump_format_internal.cpp`). On CRC mismatch, or on a V2 header with `kWithCRC` clear, load fails with `kStorageDumpReadError` (5011) and sets `IntegrityError::type = FileCRC` (`src/storage/dump_format_internal.cpp`, `src/storage/dump_format_v2_reader.cpp`). No partial state is applied: table state is staged into fresh objects and swapped in only after every section has decoded and the caller's validator has passed (`src/storage/dump_format_internal.cpp`, `src/storage/dump_load_access.h`).

The V1 reader verifies the file CRC unconditionally (`src/storage/dump_format_v1_reader.cpp`). V2 requires `flags_v2::kWithCRC`; both `ReadDumpV2` and `VerifyDumpIntegrity` reject a header with that bit clear, and otherwise compare the file CRC unconditionally (`src/storage/dump_format_v2_reader.cpp`, `src/storage/dump_format_v2_integrity.cpp`). A checksum value of zero is legitimate and is compared normally, not treated as "absent".

**Section-level CRC32 (V2 only).** Each envelope's `crc32` covers exactly the section's `data_length` bytes. The reader hashes the bytes while the decoder consumes them and compares after the section is fully read (`src/storage/dump_format_v2_reader.cpp`), failing with `kStorageDumpReadError` and `IntegrityError::type = SectionCRC`.

**Structural checks applied on load.** V2 rejects: a duplicate `kConfig`, `kCompatibilityMetadata` or `kStatistics` section (`src/storage/dump_format_v2_reader.cpp`); a `kCompatibilityMetadata` section that precedes `kConfig`; a duplicate table section; a section whose declared length runs past end of file; an envelope `data_length` above the fixed 4 GiB limit (`src/storage/dump_format_limits.h`); a decoder that leaves bytes unconsumed inside its bounded payload; and a missing `kConfig` section. The reader consumes exactly `section_count` envelopes and requires the file position to equal the declared file size afterwards, so uncounted trailing bytes or sections are rejected; a valid unknown section is still skipped when it is included in `section_count` (`src/storage/dump_format_v2_reader.cpp`). Both versions reject a dump whose table set does not exactly match the configured tables (`src/storage/dump_format_internal.cpp`), and a zero-length index or docstore payload (`src/storage/dump_format_v1_reader.cpp`, `src/storage/dump_format_v2_reader.cpp`).

V1 caps its combined config and compatibility-metadata payload at 16 MiB, and caps both global and per-table statistics payloads at 16 MiB (`src/storage/dump_format_limits.h`, `src/storage/dump_format_v1_writer.cpp`, `src/storage/dump_format_v1_reader.cpp`). V2 uses a fixed 4 GiB maximum for every section payload, together with `RestoreLimits`; it does not apply V1's combined 16 MiB config ceiling. Table-statistics data nested inside a table section remains capped at 16 MiB in both versions (`src/storage/dump_format_v2_writer.cpp`, `src/storage/dump_format_v2_reader.cpp`). `WriteDumpV2` applies the fixed ceiling to buffered sections before writing their envelopes and to streamed table data before patching its envelope and committing the file (`src/storage/dump_format_v2_writer.cpp`).

Both readers additionally enforce `RestoreLimits` — a memory budget and a per-section byte ceiling, defaulting to 4 GiB and 2 GiB (`src/storage/dump_format.h`) and supplied from `dump.restore_memory_budget_mb` / `dump.restore_max_section_mb` at the call sites (`src/server/handlers/dump_handler.cpp`, `src/app/server_orchestrator.cpp`). An index payload is additionally pre-screened at three times its encoded length before materialization (`src/storage/dump_format_internal.cpp`). The index decoder then adds the memory of each term as it reads it, and stops at the term where the sum exceeds what the budget has left (`src/index/index_serialization.cpp`). A document payload is pre-screened against the smallest store its documents could occupy whatever they hold, computed from the document count read out of the payload header (`src/storage/dump_format_internal.cpp`). The decoder then adds the primary keys, filter values, distinct filter-column names and texts as it reads them, and stops at the document where the sum exceeds what the budget has left (`src/storage/document_store_persistence.cpp`). The sum never exceeds the size of the decoded store, which is checked once more at the end. The encoded length of a table is held to the per-section ceiling only: it repeats each filter-column name for every document, and the store holds the name once. A table that cannot fit fails with `kStorageDumpReadError` and leaves the live index and document store untouched. `WriteDumpV2` refuses to *write* an artifact that could not be restored under the same limits (`src/storage/dump_format_v2_writer.cpp`).

`VerifyDumpIntegrity` checks magic, version, header consistency, file size and file CRC for both versions, and additionally every section envelope CRC for V2 (`src/storage/dump_format_v2_integrity.cpp`, `src/storage/dump_format_v1_integrity.cpp`). It does not deserialize payloads. The V1 branch is dispatched without the caller's `RestoreLimits`, which the V1 verifier does not accept (`src/storage/dump_format_v2_integrity.cpp`).

### 1.7 Provenance and metadata recorded in a dump

| Recorded value | Where | Enforced on load? |
|---|---|---|
| `dump_timestamp` | header (`src/storage/dump_format_v2_writer.cpp`) | No. Surfaced through `DUMP INFO` only (`src/storage/dump_format_v2_integrity.cpp`) |
| `gtid` | header (`src/storage/dump_format_v2.cpp`) | By the caller's validator, not the format: startup restore refuses an empty GTID when replication is enabled (`src/app/server_orchestrator.cpp`); `DUMP LOAD` refuses to replace a non-empty running GTID with an empty one (`src/server/handlers/dump_handler.cpp`) |
| `total_file_size`, `file_crc32` | header | Yes, always (§1.6) |
| `section_count` | header (V2) | Yes (`src/storage/dump_format_v2.cpp`) |
| MySQL `host` / `port` / `database` | config section (`src/storage/dump_format_v1_config.cpp`) | Yes, by both load paths (`src/server/handlers/dump_handler.cpp`, `src/app/server_orchestrator.cpp`) |
| MySQL `user` / `password` | **Not recorded.** Empty strings are written in their place by design (`src/storage/dump_format_v1_config.cpp`) | n/a |
| `memory.verify_text` | compatibility metadata (`src/storage/dump_format_v1_config.cpp`) | Yes (§4) |
| MySQL source server UUID | compatibility metadata v2 and v3 (`src/storage/dump_format_v1_config.cpp`) | Yes, when the dump records one (§4.3) |
| Text normalization form | compatibility metadata v3 (`src/storage/dump_format_v1_config.cpp`) | Yes. An older form is converted or refused (§4.4) |
| Tokenizer and normalization settings | config section, per table (`src/storage/dump_format_v1_config.cpp`) | Yes (§4) |
| `DumpStatistics`, `TableStatistics` | optional sections (`src/storage/dump_format.h`) | No. Descriptive only |

## 2. Index serialization format

One index payload is embedded per table inside a dump, and the same bytes are produced by `Index::SaveToFile` (`src/index/index_serialization.cpp`). The payload is self-delimiting only in the sense that the dump gives it an explicit byte length; the index decoder itself consumes a whole buffer (`src/index/index_serialization.cpp`).

Magic is ASCII `MGIX` (`src/index/index_serialization.cpp`). Version is a little-endian `uint32` at offset 4. Versions declared: V1 through V4 (`src/index/index_format.h`).

### 2.1 Layout by version

All four versions share this prefix:

| Offset | Width | Field |
|---|---|---|
| 0 | 4 | magic `MGIX` |
| 4 | 4 | `version` |
| 8 | 4 | `ngram_size` |

**V1** continues directly with the term table and has no trailer:

```
term_count : uint64
  per term:
    term_len     : uint32     # rejected above 10000 (kMaxTermLength, src/index/index_serialization.cpp)
    term_bytes   : term_len
    posting_size : uint64     # rejected above 100_000_000 (kMaxPostingSize, src/index/index_serialization.cpp)
    posting_data : posting_size
```

Minimum V1 payload is 20 bytes (`src/index/index_serialization.cpp`).

**V2** is V1 plus a 4-byte CRC32 trailer appended after the last posting list, computed over everything that precedes it with seed 0 (`src/index/index_serialization.cpp`).

**V3** inserts two tokenizer fields after `ngram_size`, before `term_count`, and keeps the V2 trailer:

| Offset | Width | Field |
|---|---|---|
| 12 | 4 | `kanji_ngram_size` |
| 16 | 1 | `cross_boundary_ngrams` (0 or 1) |

Minimum V3 payload is 25 bytes plus the 4-byte trailer (`src/index/index_serialization.cpp`).

**V4** — the version the current code writes — adds the normalization settings after `cross_boundary_ngrams` and keeps the trailer (`src/index/index_serialization.cpp`):

| Offset | Width | Field |
|---|---|---|
| 17 | 1 | `normalize_nfkc` (0 or 1) |
| 18 | 4 | `normalize_width_len` |
| 22 | `normalize_width_len` | `normalize_width` (UTF-8) |
| 22 + len | 1 | `normalize_lower` (0 or 1) |

Minimum V4 payload is 31 bytes plus the trailer (`src/index/index_serialization.cpp`).

### 2.2 Configuration agreement enforced by the index decoder

The index decoder is not a pure deserializer: it refuses payloads whose recorded tokenizer settings disagree with the live `Index` object it is loading into. `ngram_size` must match for every version (`src/index/index_serialization.cpp`). For V3 and V4, `kanji_ngram_size` and `cross_boundary_ngrams` must match (`src/index/index_serialization.cpp`). For V4, `normalize_nfkc`, `normalize_width` and `normalize_lower` must all match (`src/index/index_serialization.cpp`). Every one of these fails with `kStorageVersionMismatch` (5005).

Because a dump load constructs the staging `Index` from the *live* index's settings (`src/storage/dump_format_internal.cpp`), these checks compare the dump against the running configuration, duplicating part of the config-level check in §4 at a lower layer.

### 2.3 Write and read support

The writer always emits `kCurrentFormatVersion`, which is V4 (`src/index/index_format.h`, written at `src/index/index_serialization.cpp`). V1, V2, V3 and V4 are all accepted on read, matching the published range `index.serialization_version_accepted_min` / `_max` (`src/index/index_format.h`, rendered at `src/app/surface_descriptor.cpp`); the reader tests the four values explicitly and rejects anything else at `src/index/index_serialization.cpp` with `kStorageVersionMismatch` and the version number in the error context.

Acceptance does not imply the payload carries its own checksum: V1 has no CRC32 trailer at all, and the trailer is verified only for V2, V3 and V4 (`src/index/index_serialization.cpp`). A V1 index payload's only integrity check is the enclosing dump's file-level, and for a V2 container section-level, CRC.

## 3. Document store serialization format

One document-store payload is embedded per table inside a dump, and the same bytes are produced by `DocumentStore::SaveToFile` (`src/storage/document_store_persistence.cpp`).

Magic is ASCII `MGDS` (`src/storage/document_store_persistence.cpp`). Version is a little-endian `uint32` at offset 4. There is no checksum in this payload; integrity is provided by the enclosing dump's file-level and (V2) section-level CRC.

```
magic        : 4 bytes "MGDS"
version      : uint32
next_doc_id  : uint32
gtid_len     : uint32          # rejected above 1024 (docstore::kMaxGtidLength, src/storage/dump_format_limits.h)
gtid         : gtid_len bytes
doc_count    : uint64          # rejected above 1_000_000_000 (docstore::kMaxDocumentCount, src/storage/dump_format_limits.h)
  per document:
    doc_id       : uint32
    pk_len       : uint32
    pk           : pk_len bytes
    filter_count : uint32
      per filter:
        name_len : uint32
        name     : name_len bytes
        type_idx : uint8       # std::variant index into FilterValue (src/storage/document_store.h)
        value    : type-dependent; monostate writes nothing, string writes uint32 len + bytes
    v2+: norm_text_len : uint32 ; norm_text : bytes
    v3+: orig_text_len : uint32 ; orig_text : bytes
```

Version differences: V2 adds the normalized text field per document (`src/storage/document_store_persistence.cpp`), V3 adds the original text field. Nothing else changed.

The document-store writer validates every serialized value against the reader's bounds before it emits the payload: GTID 1 KiB, primary key 1 MiB, at most 1 billion documents, at most 1,000 filters per document, filter name 1 KiB, filter string value 64 KiB, and normalized and original text 16 MiB each (`src/storage/dump_format_limits.h`, `src/storage/document_store_persistence.cpp`). The 1 KiB document-store GTID cap is separate from the 64 KiB container-header GTID cap.

The filter index is **not** serialized. It is rebuilt from the decoded per-document filter values after the document loop (`src/storage/document_store_persistence.cpp`); none of `src/storage/filter_index.cpp`, `src/storage/filter_index_range.cpp`, `src/storage/filter_index_value_key.cpp` contains a persistence entry point.

Post-decode invariants that reject a structurally valid but semantically impossible payload: when `next_doc_id` is nonzero, it must exceed every loaded document ID; zero is the exhausted-counter sentinel and is valid for both empty and nonempty stores (`src/storage/document_store_persistence.cpp`). DocID 0 is reserved and never assigned, so a document carrying it is rejected with `kStorageCorrupted`. The doc-id and primary-key maps must be bijective and their size must equal `doc_count`; a duplicate filter name within one document is rejected; an unrecognized `type_idx` is rejected.

Only version 3 is written (`src/storage/document_store_persistence.cpp`). Versions 1, 2 and 3 are accepted on read; `version < 1 || version > 3` fails with `kStorageCorrupted` (5003) at `src/storage/document_store_persistence.cpp`. The V1 and V2 read paths are exercised by hand-built payloads in `tests/storage/document_store_test.cpp`.

## 4. Version-acceptance policy

### 4.1 Dump container

| Format | Version | Written by current code? | Read by current code? | Read path rejects because |
|---|---|---|---|---|
| Dump container | 0, or any value below 1 | No | **No** | `src/storage/dump_format_v2.cpp` — `version < kMinSupportedVersion` (1) → `kStorageDumpReadError` "Unsupported dump version". Direct V1 API: `src/storage/dump_format_v1_reader.cpp` → `kStorageVersionMismatch` "Dump file version too old" |
| Dump container | 1 | Not by any server path. `dump_v2::WriteDump` always writes V2 (`src/storage/dump_format_v2.cpp`), and both server callers go through it (`src/server/handlers/dump_handler.cpp`, `src/server/snapshot_scheduler.cpp`). `dump_v1::WriteDumpV1` remains a public library entry point (`src/storage/dump_format_v1.h`) and is used only by tests | **Yes** — accepted and dispatched at `src/storage/dump_format_v2.cpp`. See §4.3 for load-time refusals that apply on top of this | — |
| Dump container | 2 | **Yes**, always (`src/storage/dump_format_v2.cpp`) | **Yes** (`src/storage/dump_format_v2.cpp`) | — |
| Dump container | 3 or higher | No | **No** | `src/storage/dump_format_v2.cpp` — `version > kMaxSupportedVersion` (2) → `kStorageDumpReadError` "Unsupported dump version". `VerifyDumpIntegrity`: `src/storage/dump_format_v2_integrity.cpp`. `GetDumpInfo`: `src/storage/dump_format_v2_integrity.cpp`. Direct V1 API: `src/storage/dump_format_v1_reader.cpp` → `kStorageVersionMismatch` "Dump file version too new" |
| Dump container | any valid but wrong version handed to a version-specific API | n/a | n/a | `dump_v1::ReadDumpV1` on a V2 file: `src/storage/dump_format_v1_reader.cpp` → `kStorageVersionMismatch` "Dump file version not implemented". `dump_v2::ReadDumpV2` on a V1 file: `src/storage/dump_format_v2_reader.cpp` → `kStorageDumpReadError` "Not a V2 dump file". `dump_v1::VerifyDumpIntegrity` on a V2 file: `src/storage/dump_format_v1_integrity.cpp`. `dump_v1::GetDumpInfo` on a V2 file: `src/storage/dump_format_v1_integrity.cpp` |
| Dump container | any version, wrong magic | n/a | **No** | `src/storage/dump_format_v2.cpp` → `kStorageDumpReadError` "Invalid magic number" |

### 4.2 Embedded payloads

| Format | Version | Written by current code? | Read by current code? | Read path rejects because |
|---|---|---|---|---|
| Index payload | 1 | No | **Yes** | — |
| Index payload | 2 | No | **Yes** | — |
| Index payload | 3 | No | **Yes** | — |
| Index payload | 4 | **Yes** (`src/index/index_format.h`) | **Yes** | — |
| Index payload | 0, or 5 and above | No | **No** | `src/index/index_serialization.cpp` → `kStorageVersionMismatch` "Unsupported index format version" |
| Index payload | any version, wrong magic | n/a | **No** | `src/index/index_serialization.cpp` → `kStorageInvalidFormat` "Invalid magic number in index data" |
| Index payload | V2/V3/V4 with a missing or wrong CRC32 trailer | n/a | **No** | Missing trailer: `src/index/index_serialization.cpp` → `kStorageInvalidFormat`. Mismatch: `src/index/index_serialization.cpp` → `kStorageCRCMismatch` (5004) |
| Document store payload | 1 | No | **Yes** | — |
| Document store payload | 2 | No | **Yes** | — |
| Document store payload | 3 | **Yes** (`src/storage/document_store_persistence.cpp`) | **Yes** | — |
| Document store payload | 0, or 4 and above | No | **No** | `src/storage/document_store_persistence.cpp` → `kStorageCorrupted` "Unsupported document store file version" |
| Document store payload | any version, wrong magic | n/a | **No** | `src/storage/document_store_persistence.cpp` → `kStorageCorrupted` "Invalid document store file format (bad magic number)" |
| Compatibility metadata | 1 | No | **Yes**. Records no source server UUID, which §4.3 treats as an unknown source | — |
| Compatibility metadata | 2 | No | **Yes**. Records no text normalization form, which §4.4 treats as form 1 | — |
| Compatibility metadata | 3 | **Yes** (`src/storage/dump_format_v1_config.cpp`) | **Yes** | — |
| Compatibility metadata | 3 with a text normalization form of 0, or above the one this build produces | No | **No** | `src/storage/dump_format_v1_config.cpp` → `kStorageVersionMismatch` "Unsupported text normalization form" |
| Compatibility metadata | anything else | No | **No** | `src/storage/dump_format_v1_config.cpp` → `kStorageVersionMismatch` "Unsupported compatibility metadata version" |

Compatibility metadata version 1 carries only `memory.verify_text`; version 2 appends the MySQL source server UUID, and version 3 appends the text normalization form as a `uint32` (`src/storage/dump_format_v1_config.cpp`).

### 4.3 Load-time refusals that apply on top of container acceptance

Container acceptance is necessary but not sufficient. Both server load paths install a validator that runs after the whole dump has decoded and before any live table state is replaced (`src/storage/dump_format_v1_reader.cpp`, `src/storage/dump_format_v2_reader.cpp`). A refusal there is non-destructive: no table state has been swapped in and no replication state has changed.

**The source-identity rule is expressed once.** `FindDumpSourceIdentityMismatch` (`src/storage/dump_source_identity.h`) holds it, and both paths call it and nothing else: startup restore at `src/app/server_orchestrator.cpp` and `DUMP LOAD` at `src/server/handlers/dump_handler.cpp`. What a dump records is carried as `DumpSourceIdentity` (`src/storage/dump_source_identity.h`), which distinguishes an artifact that has no field for the UUID from one that recorded an empty value.

Which dumps carry the field at all:

- Compatibility metadata versions 2 and 3 record it (`src/storage/dump_format_v1_config.cpp`); version 1 leaves the source unrecorded.
- A V1 container never carries one whatever its metadata version says, because `ReadDumpV1` has no output parameter for it (`src/storage/dump_format_v1.h`) and the dispatcher leaves the field unrecorded before dispatching (`src/storage/dump_format_v2.cpp`).

The rule those two paths then apply:

- **A dump that records no source server UUID is accepted.** It makes no claim about where it came from, so there is nothing for the running server to disagree with (`src/storage/dump_source_identity.h`). Every other check — host, port, database, GTID, and the configuration comparison of §5 — still applies unchanged.
- **A dump that recorded an empty UUID is refused** whenever the running server has one (`src/storage/dump_source_identity.h`), with the message `dump does not record its MySQL source server UUID`. The UUID passed to `WriteDump` comes from the binlog reader (`src/server/handlers/dump_handler.cpp`, `src/server/snapshot_scheduler.cpp`), so this is a dump taken with no binlog reader attached, or by a build without `USE_MYSQL`.
- **A dump whose recorded UUID differs from the running server's is refused** (`src/storage/dump_source_identity.h`), with the message `dump MySQL source server UUID does not match the running MySQL source`.
- **When the running server's own UUID is unknown the check is skipped** (`src/storage/dump_source_identity.h`). For `DUMP LOAD` that is the case with no binlog reader attached (`src/server/handlers/dump_handler.cpp`); startup restore reaches the validator only once `GetServerUUID` has succeeded (`src/app/server_orchestrator.cpp`).

### 4.4 Text normalization form

The text an index holds depends on the normalization settings and on the normalizer itself. `kTextNormalizationForm` (`src/utils/string_utils.h`) numbers what the normalizer produces, and a dump records it whatever its settings are. A dump that records none has form 1. The current form is 2: under `memory.normalize.width = narrow` it keeps katakana and Japanese punctuation (among others, standalone Hangul jamo and a few symbols) as ordinary characters, where form 1 made them halfwidth and split a voiced or semi-voiced katakana in two. The two forms are identical under `keep` and `wide`.

A dump with an older form is converted while it loads, for every table whose width is `narrow` (`src/storage/dump_text_conversion.cpp`). The conversion runs after the validation of §4.3 and before any live table is replaced, so a dump refused there does not pay for it. The text of each document comes from the first of these that applies:

1. the stored original text, normalized again;
2. the stored normalized text, normalized again, when `memory.normalize.nfkc` is on;
3. empty, when the dump stores no text for the document and the index holds no posting for it, which is how an empty or NULL value is stored.

What happens to the table follows from that:

- Every text is determined and none changes: the table is used as it was read.
- Every text is determined and at least one changes: the stored normalized texts are replaced and the index is built again from them.
- A text is not determined, `memory.normalize.nfkc` is on, and no n-gram of the index changes under the current form: the postings stay, and the stored normalized texts that are determined are replaced.
- Otherwise the load is refused with `kStorageVersionMismatch` (5005) and the message `dump was written with an older text normalization and does not hold the text needed to convert it; rebuild from the source database`.

The converted tables must fit `dump.restore_memory_budget_mb` together, or the load is refused with `kStorageDumpReadError` (5011). Either refusal, and a shutdown during the conversion, leaves live table state and the dump file untouched.

A load never rewrites the dump file, so every load converts it again, including each start that restores `dump.default_filename`, until a `DUMP SAVE` to the same path replaces it. Automatic snapshots do not: they write their own `auto_<timestamp>.dmp` files (`src/server/snapshot_scheduler.cpp`). Each conversion that changes a table logs `dump_text_normalization_converted`. A release that predates compatibility metadata version 3 refuses a dump that records a form.

## 5. Configuration compatibility on load

The config section records the full server configuration minus credentials (`src/storage/dump_format_v1_config.cpp`). The subset that must agree with the running configuration is decided by `FindDumpConfigMismatch` (`src/server/dump_config_validator.h`), which both load paths call first (`src/app/server_orchestrator.cpp`, `src/server/handlers/dump_handler.cpp`). Any mismatch aborts the load with `kStorageVersionMismatch` (5005) and leaves live table state untouched.

| Value | Rejection condition |
|---|---|
| `memory.verify_text` | Dump records no value **and** the running config is not `off` |
| `memory.verify_text` | Dump records a value that differs from the running config |
| `memory.normalize.nfkc` | Differs |
| `memory.normalize.width` | Differs |
| `memory.normalize.lower` | Differs |
| `tables[*].ngram_size` | Differs, for any table whose qualified `database.table` name appears in both the dump and the running config |
| `tables[*].kanji_ngram_size` | Differs |
| `tables[*].cross_boundary_ngrams` | Differs |

Every row in this table is enforced in `src/server/dump_config_validator.h`.

A table entry written before the config section carried a database decodes with that field empty, and `DeserializeConfig` (`src/storage/dump_format_v1_config.cpp`) fills it from the dump's own `mysql.database` before the comparison runs. Such an artifact therefore resolves by qualified name like any other; the bare-name fallback in `FindDumpTableConfig` (`src/server/dump_config_validator.h`) is a backstop the load path does not reach.

A table present in the dump but absent from the running config is skipped by this comparison (`src/server/dump_config_validator.h`), but the table-set check in the format layer rejects the dump anyway (`src/storage/dump_format_internal.cpp`).

Beyond `FindDumpConfigMismatch`, both load paths independently require `mysql.host`, `mysql.port` and `mysql.database` to match (`src/app/server_orchestrator.cpp`, `src/server/handlers/dump_handler.cpp`), plus the source-UUID and GTID rules in §4.3.

### 5.1 Table entries written before `cross_boundary_ngrams` existed

The config section carries no version of its own, and one field was added to each table entry after the first releases: `cross_boundary_ngrams`, a single byte written between `kanji_ngram_size` and `posting.block_size` (`src/storage/dump_format_v1_config.cpp`). A table entry from a release that predates it is one byte shorter.

The decoder tells the two layouts apart by that byte's value (`src/storage/dump_format_v1_config.cpp`). It is a serialized bool, so `0` and `1` mean the field is present; any other value is the least significant octet of the `posting.block_size` that follows it in the older layout, and the four-byte value is reassembled from it (`src/storage/dump_format_v1_config.cpp`). Where the field is absent, the running default stands rather than a decoded value (`src/config/config.h`).

The two layouts are therefore distinguishable exactly when the older entry's `posting.block_size` is not congruent to 0 or 1 modulo 256. An older entry that does record such a block size decodes misaligned, and the table entry is refused as it is today; nothing decodes into the wrong field silently, because every later field in the entry — including the length-prefixed `posting.use_roaring` — is then read from shifted bytes and fails its bound. Pinned by `DumpFormatV1Test.ConfigWithoutCrossBoundaryNgramsDecodes`.

The "records no value" case in §5's first row is reachable in two ways. `DeserializeConfig` clears `memory.verify_text` before decoding, as an explicit unknown sentinel (`src/storage/dump_format_v1_config.cpp`); it is then filled in only if a V1 dump sets `flags_v1::kHasCompatibilityMetadata` (`src/storage/dump_format_v1_reader.cpp`) or a V2 dump carries a `kCompatibilityMetadata` section (`src/storage/dump_format_v2_reader.cpp`). A dump from a release that predates either mechanism therefore loads only into a server running `memory.verify_text = off` — which is the default (`src/config/config.h`).

Every other value in the config section round-trips into `config::Config` and is returned to the caller (`src/storage/dump_format_v1_reader.cpp`, `src/storage/dump_format_v2_reader.cpp`), but is not compared against the running configuration.

## 6. Known divergences

Each item states what a shipped document asserts and what the code does, with citations for both. No remedies are proposed.

**6.1 "Old V1 dumps still loadable" does not reach v1.3.2.** `docs/releases/v1.6.0.md` states that V1 dumps remain loadable after the V2 format was introduced. That holds from v1.5.4 onwards, at the container layer (`src/storage/dump_format_v2.cpp`) and at the server layer (§4.3). It does not hold for v1.3.2, which wrote every posting list's strategy byte, element count and delta values with their octets in the reverse order to `PostingList::Serialize` (`src/index/posting_list_serialization.cpp`). Nothing in the artifact records which order was used, so `PostingList::Deserialize` (`src/index/posting_list_serialization.cpp`) cannot tell the two apart, and such a dump fails with `kStorageDumpReadError` and the message `LoadFromStream failed for index` (`src/storage/dump_format_internal.cpp`) after its header and its config section have decoded. Pinned by `ReleaseDumpCorpusRejectionTest.DumpWrittenByV132IsRefusedForItsPostingListByteOrder`. The header and config concessions that get such a dump that far are described in §1.2 and §5.1.

**6.2 Forward compatibility of the version ceiling.** `src/storage/dump_format.h` states that `kMaxSupportedVersion` "can support newer versions for forward compatibility". It is set equal to `kCurrentVersion` (`src/storage/dump_format.h`), so no version above 2 is accepted by any reader (`src/storage/dump_format_v2.cpp`). Forward compatibility in V2 is provided at section granularity — unknown `SectionType` values are skipped (`src/storage/dump_format_v2_reader.cpp`) — not at container-version granularity.

**6.3 Compression and encryption flags.** `src/storage/dump_format.h` documents `kCompressed`, `kEncrypted` and `kIncremental` as reserved for future use. No write path sets them and no read path tests them, in either container version (`src/storage/dump_format_v1_writer.cpp`, `src/storage/dump_format_v2_writer.cpp`). No dump section is compressed or encrypted; lz4 is present in the build only for query-result caching (`src/cache/result_compressor.cpp`).

**6.4 `kWithCRC` is required for V2 integrity.** `WriteDumpV1` and `WriteDumpV2` both set the flag (`src/storage/dump_format_v1_writer.cpp`, `src/storage/dump_format_v2_writer.cpp`). The V1 reader verifies the file CRC unconditionally, regardless of the flag (`src/storage/dump_format_v1_reader.cpp`). V2 rejects a header with `kWithCRC` clear and otherwise verifies the file CRC in both load and verify paths (`src/storage/dump_format_v2_reader.cpp`, `src/storage/dump_format_v2_integrity.cpp`); the bit cannot disable integrity validation.

**6.5 BM25 and synonym sections.** `src/storage/dump_format.h` declares the section types `kTableBM25 = 5` and `kTableSynonyms = 7` and the flags `kHasBM25Data` and `kHasSynonymData`, so the V2 format has a place to carry BM25 and synonym data. Nothing puts anything there: `WriteDumpV2` emits neither section and sets neither flag (`src/storage/dump_format_v2_writer.cpp`), and `ReadDumpV2`'s dispatch has no case for either type, so either one would take the unknown-section skip path (`src/storage/dump_format_v2_reader.cpp`). The meaning of such a section is therefore undefined — nothing writes it and nothing would read it. BM25 corpus statistics are recomputed from the restored document store after a load instead (`src/app/server_orchestrator.cpp`).
