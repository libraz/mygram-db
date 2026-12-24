# MygramDB

[![CI](https://img.shields.io/github/actions/workflow/status/libraz/mygram-db/ci.yml?branch=main&label=CI)](https://github.com/libraz/mygram-db/actions)
[![Version](https://img.shields.io/github/v/release/libraz/mygram-db?label=version)](https://github.com/libraz/mygram-db/releases)
[![codecov](https://codecov.io/gh/libraz/mygram-db/branch/main/graph/badge.svg)](https://codecov.io/gh/libraz/mygram-db)
[![License](https://img.shields.io/badge/license-MIT-blue)](https://github.com/libraz/mygram-db/blob/main/LICENSE)
[![C++17](https://img.shields.io/badge/C%2B%2B-17-blue?logo=c%2B%2B)](https://en.cppreference.com/w/cpp/17)
[![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-lightgrey)](https://github.com/libraz/mygram-db)
[![Docs](https://img.shields.io/badge/docs-mygramdb.libraz.net-2563eb)](https://mygramdb.libraz.net)
[![Docker](https://img.shields.io/badge/docker-ghcr.io-blue?logo=docker)](https://github.com/libraz/mygram-db/pkgs/container/mygram-db)
[![MySQL](https://img.shields.io/badge/MySQL-8.4%20%7C%209.7%20%7C%2026.x-blue?logo=mysql)](https://dev.mysql.com/)
[![MariaDB](https://img.shields.io/badge/MariaDB-10.11%20%7C%2011.x%20%7C%2012.x-blue?logo=mariadb)](https://mariadb.org/)

**MygramDB is an in-memory full-text search engine kept in sync with MySQL or MariaDB through GTID binlog replication.** MySQL/MariaDB stays the source of truth and keeps every write; search traffic goes to MygramDB over TCP or HTTP, with no change to the application's write path.

📖 **[Documentation](https://mygramdb.libraz.net)** &nbsp;·&nbsp; **[Getting started](https://mygramdb.libraz.net/docs/getting-started)** &nbsp;·&nbsp; **[Docker deployment](https://mygramdb.libraz.net/docs/docker-deployment)**

## What it does

- **N-gram full-text search** — boolean and phrase queries, filters, sorting, BM25 ranking, highlighting, fuzzy matching, FACET and synonyms, all from memory. [Query syntax](https://mygramdb.libraz.net/docs/query-syntax) · [Queries](https://mygramdb.libraz.net/docs/queries)
- **GTID binlog replication** — follows INSERT, UPDATE, DELETE and supported DDL from MySQL 8.4/9.7/26.x (tagged GTIDs included) and MariaDB 10.11+/11.x/12.x. [MySQL replication](https://mygramdb.libraz.net/docs/replication)
- **Snapshot and resume** — `SYNC` builds the initial index from the table; `DUMP SAVE`/`DUMP LOAD` restart from a saved state and resume at the recorded GTID. [Snapshot](https://mygramdb.libraz.net/docs/snapshot)
- **TCP and HTTP surfaces** — a text protocol with search and administrative commands, and an HTTP API for search, documents, health and metrics. [Protocol](https://mygramdb.libraz.net/docs/protocol) · [HTTP API](https://mygramdb.libraz.net/docs/http-api)
- **Multilingual text** — ICU NFKC normalization, so CJK and other scripts index and match consistently. [How it works](https://mygramdb.libraz.net/docs/how-it-works)
- **Client libraries** — C/C++ ships in this repository; Go, Node.js and Python live alongside it. [go-mygram-client](https://github.com/libraz/go-mygram-client) · [node-mygramdb-client](https://github.com/libraz/node-mygramdb-client) · [python-mygramdb-client](https://github.com/libraz/python-mygramdb-client)
- **Shared binlog libraries** — the binlog wire format is decoded by libmybinlog, which refuses malformed input instead of guessing; mysql-event-stream is a standalone CDC engine for MySQL/MariaDB with Node.js and Python bindings, built on the same decoding. [libmybinlog](https://github.com/libraz/libmybinlog) · [mysql-event-stream](https://github.com/libraz/mysql-event-stream)

The source server needs `log_bin=ON`, `binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_metadata=FULL` and `binlog_checksum=CRC32`. MySQL also needs `gtid_mode=ON`, `binlog_transaction_compression=OFF` and no `PARTIAL_JSON` in `binlog_row_value_options`; MariaDB also needs `log_bin_compress=OFF` and `binlog_storage_engine` unset. A source that is itself a replica needs `log_replica_updates=ON` (MariaDB: `log_slave_updates=ON`). MygramDB checks all of this at startup and refuses to start when a requirement is not met.

## Installation

RPM (EL9/EL10) and DEB (Ubuntu 22.04/24.04) packages for x86_64 and arm64 are attached to each [GitHub release](https://github.com/libraz/mygram-db/releases/latest):

```bash
# RHEL / AlmaLinux / Rocky Linux 9 (the MySQL repository provides the client library)
sudo dnf install https://dev.mysql.com/get/mysql84-community-release-el9-1.noarch.rpm
sudo dnf module disable -y mysql
sudo dnf install ./mygramdb-*.el9.x86_64.rpm

# RHEL / AlmaLinux / Rocky Linux 10 (AppStream provides the client library)
sudo dnf install ./mygramdb-*.el10.x86_64.rpm

# Ubuntu
sudo apt install ./mygramdb_*_amd64.deb
```

The container image is `ghcr.io/libraz/mygram-db` (`linux/amd64` and `linux/arm64`):

```bash
docker pull ghcr.io/libraz/mygram-db:latest
```

## Getting started

Copy the example configuration, set the MySQL connection, the tables to index and `network.allow_cidrs`, then start the service and load the existing rows:

```bash
sudo cp /etc/mygramdb/config.yaml.example /etc/mygramdb/config.yaml
sudoedit /etc/mygramdb/config.yaml
sudo systemctl enable --now mygramdb
mygram-cli -h 127.0.0.1 -p 11016
```

```text
127.0.0.1:11016> SYNC articles
SYNC STARTED table=mydb.articles
127.0.0.1:11016> SEARCH articles hello world
(3 results, showing 3)
1) 387
2) 205
3) 101
```

Once `SYNC STATUS` reports `COMPLETED`, binlog replication keeps the index current. The [Getting started](https://mygramdb.libraz.net/docs/getting-started) guide walks through the full configuration; for a Docker Compose setup with a bundled MySQL, see [Docker deployment](https://mygramdb.libraz.net/docs/docker-deployment).

## Credentials from the environment

MygramDB reads these variables itself, and they take precedence over the corresponding configuration keys:

| Variable | Key it overrides |
| --- | --- |
| `MYGRAM_MYSQL_HOST` / `MYGRAM_MYSQL_PORT` | `mysql.host` / `mysql.port` |
| `MYGRAM_MYSQL_USER` / `MYGRAM_MYSQL_PASSWORD` | `mysql.user` / `mysql.password` |
| `MYGRAM_MYSQL_DATABASE` | `mysql.database` |
| `MYGRAM_API_ADMIN_TOKEN` | `api.admin_token` |

A variable set to the empty string counts as unset. `API_ADMIN_TOKEN` in `.env` is a different thing: the Docker entrypoint writes it into the generated `config.yaml`, so use it with the shipped compose files and `MYGRAM_API_ADMIN_TOKEN` when running the binary yourself. `CONFIG VERIFY` checks the file on its own without these overrides, so a configuration that relies on them is reported as incomplete there even though the server starts from it.

The MySQL connection is fixed at startup. Changing `mysql.host` or `mysql.port` takes a restart, automatic reconnection never moves to another endpoint, and a change of source server UUID is rejected.

## Network safety

The shipped Docker environment publishes its ports on localhost only; inside the container the server listens on every interface. A non-loopback bind, whether TCP or an enabled HTTP API, requires `api.admin_token`, and the configuration is rejected without one. Use a high-entropy value. When `api.admin_token` is set, as it is in this environment, a TCP connection must send `AUTH <token>` before any administrative command (`SET`, `SHOW VARIABLES`, `DUMP`, `SYNC`, `REPLICATION`, `OPTIMIZE`, `CACHE`, `CONFIG`, `DEBUG`); HTTP `POST /optimize`, `GET /config` and `GET /replication/status` take the same token as `Authorization: Bearer <token>`. Without a token, all of these are open to every client the network settings admit. `GET /info`, `/health/ready`, `/health/detail` and `/metrics` answer without the token but then leave out the replication fields. While `.env` still holds a placeholder password or token, the MygramDB container exits with an error that names it.

Keep the TCP port behind a restrictive `NETWORK_ALLOW_CIDRS` list on a private or encrypted network: the protocol does not encrypt the `AUTH` token, and an allow-all IPv4 or IPv6 list combined with a public bind is rejected. Under Docker the address the server sees is the bridge gateway, not the client host, so the shipped compose files allow the bridge range and limit exposure through loopback port mappings. [Network security](https://mygramdb.libraz.net/docs/configuration#network-security)

## Build from source

```bash
make build        # configure and build into build/
make test         # fast tier, excluding SLOW and LOAD tests
make e2e-test     # end-to-end suite against MySQL in Docker
make install      # install binaries and files
```

Build prerequisites and CMake options are listed in the [development guide](https://mygramdb.libraz.net/docs/development).

## Documentation

The documentation lives at [mygramdb.libraz.net](https://mygramdb.libraz.net), in English and Japanese.

- **Learn** — [Getting started](https://mygramdb.libraz.net/docs/getting-started) · [How it works](https://mygramdb.libraz.net/docs/how-it-works) · [Architecture](https://mygramdb.libraz.net/docs/architecture)
- **Guides** — [Installation](https://mygramdb.libraz.net/docs/installation) · [Docker deployment](https://mygramdb.libraz.net/docs/docker-deployment) · [Operations](https://mygramdb.libraz.net/docs/operations) · [Upgrading to v1.12](https://mygramdb.libraz.net/docs/upgrade-v1.12)
- **Reference** — [Configuration](https://mygramdb.libraz.net/docs/configuration) · [Protocol](https://mygramdb.libraz.net/docs/protocol) · [HTTP API](https://mygramdb.libraz.net/docs/http-api) · [Client library](https://mygramdb.libraz.net/docs/client-library) · [Release notes](docs/releases/README.md)

## License

[MIT](LICENSE)
