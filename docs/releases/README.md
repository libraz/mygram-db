# Release Notes

This directory contains detailed release notes for each version of MygramDB.

## Available Versions

- [v1.15.0](v1.15.0.md) - Latest release (2026-12-25) - Correctness Fixes, Shutdown & Recovery, Faster Replication Apply (SYNC recovers from purged positions and events that fail on every retry, more statements that change rows without row events stop replication, listeners open before the startup dump is restored, shutdown cancels running dumps and OPTIMIZE, groups in any position, older dumps converted on load, a waiting row change gets its turn after 5 ms of searches, JSON Lines logging) ⚠️ REQUIRES UPGRADE ACTIONS
- [v1.14.0](v1.14.0.md) - 2026-11-30 - Queries Without Search Text, IS NULL Filters & Bitmap Filter Evaluation (SEARCH and COUNT list or count every row passing the filters, HTTP `q` optional, IS NULL / IS NOT NULL on both surfaces, every filter operator evaluated on bitmaps, primary-key order pages without a full sort, client library 2.1.0 with match-all mode)
- [v1.13.0](v1.13.0.md) - 2026-11-29 - Listen-First Startup, Load Readiness & Configuration Exit Status (listeners bind before the initial load, tables load in the background with bounded retry, reads of unloaded tables return 6029, readiness reasons on INFO and health endpoints, one read-check order on both surfaces, configuration errors exit 78 and are not restarted by systemd, --check-source, required-filter values validated at load) ⚠️ REQUIRES UPGRADE ACTIONS
- [v1.12.0](v1.12.0.md) - 2026-11-04 - Tagged GTIDs, MySQL 26.x & Shared Binlog Decoding (sources with tagged GTIDs replicate, MySQL 26.x Innovation supported, binlog decoded by libmybinlog with malformed rows refused, log_bin=ON checked at startup) ⚠️ REQUIRES UPGRADE ACTIONS
- [v1.11.1](v1.11.1.md) - 2026-10-22 - Lifecycle Safety, HTTP/TCP Agreement & Replication Resilience (no crash on SIGUSR1 rotation or slow shutdown, boolean search and awkward table names agree across surfaces, transient source errors retried, index DDL and replayed ALTERs re-validated, DUMP SAVE refused while loading, 0.0.0.0/0 admits IPv6) ⚠️ REQUIRES UPGRADE ACTIONS
- [v1.11.0](v1.11.0.md) - 2026-10-17 - Replication from TABLE_MAP Metadata, Client ABI 2 & Stricter Source Checks (source requires binlog_row_metadata=FULL, startup refusals for cascading foreign keys, non-logging intermediate replicas and undecodable column formats, byte-exact names under lower_case_table_names=0, libmygramclient.so.2, destructive DDL detected, replication data withheld before AUTH, HTTP statuses from the error code) ⚠️ BREAKING CHANGES
- [v1.10.2](v1.10.2.md) - 2026-09-28 - Replication Decoding, Client/Server Quoting & Surface Agreement (TABLE_MAP metadata decoded per column type, MariaDB COMPRESSED columns, clients quoting by the server's rule, dumps that save also restore, HTTP/TCP agreement on filters, whitespace and client identity, e2e matrix over every supported LTS) ⚠️ REQUIRES UPGRADE ACTIONS
- [v1.10.1](v1.10.1.md) - 2026-08-27 - Correctness, Fail-Closed Replication & Cross-Surface Consistency (an unclassified binlog event stops the stream instead of diverging the index, one search answer across four execution paths and both surfaces, dumps from v1.5.4 onward restore, bounded highlighting and boolean exclusion, credentialed HTTP admin routes, an external surface pinned by `spec/` and a golden test) ⚠️ REQUIRES UPGRADE ACTIONS
- [v1.10.0](v1.10.0.md) - 2026-08-09 - Access Control, Replication Recovery & Search Memory Bounds (admin token on both surfaces, localhost-only Docker defaults, protocol error codes, recovery past an undecodable binlog event, query cache wiring, chunked candidate text, interned filter columns, installable client SDK) ⚠️ BREAKING CHANGES
- [v1.9.0](v1.9.0.md) - 2026-07-27 - Search Surface Parity, Replication Fidelity & Correctness Hardening (HTTP/TCP shared parser, typed C/C++ search options, binlog value decoding, replication position state, in-place posting mutation, shared dump internals) ⚠️ BREAKING CHANGES
- [v1.8.1](v1.8.1.md) - 2026-07-16 - Correctness & Reliability Hardening (snapshot/binlog position gap, SYNC integrity, MariaDB compressed events, DDL schema enforcement, fail-closed HTTP ACL, operation coordinator, process-wide reactor memory admission, ABI-safe C client/config additions)
- [v1.8.0](v1.8.0.md) - 2026-07-03 - Correctness & Reliability Hardening (binlog UPDATE/reindex fixes, reverse search ordering, table-key resolution, HTTP query rebuild parity, boolean query AST fixes)
- [v1.7.0](v1.7.0.md) - 2026-06-15 - Multi-Database Support (database-qualified identity, single-DB backward compatible), Boolean Search, HTTP/TCP Parity, Consistent Snapshots, Critical Binlog Fix
- [v1.6.1](v1.6.1.md) - 2026-05-07 - Lifecycle & Concurrency Hardening, HTTP Search Extensions (sort/fuzzy/highlight), CLI Rewrite
- [v1.6.0](v1.6.0.md) - 2026-04-15 - BM25 Scoring, Synonyms, Highlighting, Fuzzy Search, FACET, V2 Dump, MariaDB Support
- [v1.5.4](v1.5.4.md) - 2026-04-13 - CRC32 Binlog Checksum, Correctness & Security Hardening, Module Split
- [v1.5.3](v1.5.3.md) - 2026-04-12 - Reactor I/O Model (epoll/kqueue), Half-close Fix, Rate Limit & UDS Hardening
- [v1.5.2](v1.5.2.md) - 2026-04-09 - MySQL 9.x compatibility, VECTOR type support, Auth fix
- [v1.5.1](v1.5.1.md) - 2026-04-01 - Multi-distro packaging (EL10, Ubuntu DEB), Package verification, Build fixes
- [v1.5.0](v1.5.0.md) - 2026-03-23 - verify_text Post-Filter, Docker Benchmark, Namespace Cleanup
- [v1.4.0](v1.4.0.md) - 2026-03-16 - Unix Socket, Prometheus Metrics, Benchmark Suite & Bug Fixes
- [v1.3.9](v1.3.9.md) - 2026-01-10 - Critical Bug Fixes, Performance & MySQL Compatibility
- [v1.3.8](v1.3.8.md) - 2025-12-21 - TCP Protocol CRLF Fix & C API Enhancement
- [v1.3.7](v1.3.7.md) - 2025-12-02 - Async DUMP SAVE & DUMP STATUS
- [v1.3.6](v1.3.6.md) - 2025-11-26 - Cache Optimization & Log Cleanup
- [v1.3.5](v1.3.5.md) - 2025-11-26 - Parallel Query Performance (QPS 372)
- [v1.3.4](v1.3.4.md) - 2025-11-25 - Log Rotation & Testing Improvements
- [v1.3.3](v1.3.3.md) - 2025-11-25 - DATETIME2/server_id Bug Fixes
- [v1.3.2](v1.3.2.md) - 2025-11-25 - Critical Binlog Parsing Fixes
- [v1.3.1](v1.3.1.md) - 2025-11-24 - Critical Bug Fixes
- [v1.3.0](v1.3.0.md) - 2025-11-22 - Temporal Data Types & Timezone Support ⚠️ BREAKING CHANGES
- [v1.2.5](v1.2.5.md) - 2025-11-22 - Log Noise Reduction
- [v1.2.4](v1.2.4.md) - 2025-11-21 - Critical Bug Fix
- [v1.2.3](v1.2.3.md) - 2025-11-20
- [v1.2.2](v1.2.2.md) - 2025-11-20
- [v1.2.1](v1.2.1.md) - 2025-11-19
- [v1.2.0](v1.2.0.md) - 2025-11-19
- [v1.1.0](v1.1.0.md) - Production-ready release (2025-11-17)
- v1.0.0 - Initial release (2025-11-13)

## Quick Links

- [CHANGELOG.md](../../CHANGELOG.md) - Concise version history (Keep a Changelog format)
- [GitHub Releases](https://github.com/libraz/mygram-db/releases) - Download binaries and RPM packages
- [Latest Release](https://github.com/libraz/mygram-db/releases/latest) - Most recent version

## Format

Each release note file includes:

- **Overview**: Major features and improvements
- **Breaking Changes**: Migration steps for incompatible changes
- **New Features**: Detailed feature descriptions
- **Bug Fixes**: Issue resolutions
- **Performance Improvements**: Optimization details
- **Documentation Updates**: New or updated guides
- **Migration Guide**: Step-by-step upgrade instructions

## Versioning

MygramDB follows [Semantic Versioning](https://semver.org/):

- **MAJOR** (X.0.0): Incompatible API changes
- **MINOR** (0.X.0): New features (backward compatible)
- **PATCH** (0.0.X): Bug fixes (backward compatible)

## Contributing

When creating a new release:

1. Create detailed release notes in `docs/releases/vX.Y.Z.md`
2. Update `CHANGELOG.md` in project root with concise summary
3. Tag the release: `git tag -a vX.Y.Z -m "Release vX.Y.Z"`
4. Push the tag: `git push origin vX.Y.Z`

The CI/CD pipeline will automatically:
- Build RPM packages for x86_64 and aarch64
- Create GitHub Release with installation instructions
- Attach RPM packages and release notes as assets
