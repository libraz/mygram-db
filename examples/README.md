# Configuration Examples

This directory contains example configuration files for MygramDB.

MygramDB supports both **YAML** and **JSON** configuration formats. All configurations are automatically validated against a built-in JSON Schema at startup, ensuring that invalid settings (typos, wrong types, unknown keys) are caught immediately.

## Available Examples

### YAML Format

#### config.yaml

Complete configuration example with all available options and detailed comments. Only the legacy `index` and `server` blocks are left out.

**Use this when:**
- You want to see all available configuration options
- You need detailed explanations for each setting
- You're setting up a production environment

#### config-minimal.yaml

Minimal configuration example with only required settings.

**Use this when:**
- You want to get started quickly
- You're setting up a development environment
- You prefer to use default values

### JSON Format

#### config.json

Configuration example in JSON format with the commonly used options. `config.yaml` covers the rest.

**Use this when:**
- You prefer JSON over YAML
- You're integrating with JSON-based tooling
- You want strict syntax validation

#### config-minimal.json

Minimal configuration example in JSON format.

**Use this when:**
- You want to get started quickly with JSON
- You prefer JSON's strict syntax
- You're programmatically generating configurations

## Getting Started

1. Copy an example configuration file:

```bash
# YAML format - Full options
cp examples/config.yaml config.yaml

# YAML format - Minimal setup
cp examples/config-minimal.yaml config.yaml

# JSON format - Commonly used options
cp examples/config.json config.json

# JSON format - Minimal setup
cp examples/config-minimal.json config.json
```

2. Edit the configuration file and update:
   - MySQL connection settings (host, user, password, database)
   - Table name and primary key
   - Text source column(s)
   - API server bind address and port
   - `network.allow_cidrs` — the copies allow loopback only, so widen it to the
     network the clients connect from
   - `api.admin_token` — required once the TCP or HTTP listener binds a
     non-loopback address; the server refuses to start without it. A Unix socket
     replaces the TCP listener, so `api.tcp.bind` does not count then

3. Test the configuration:

```bash
./build/bin/mygramdb -t config.yaml
```

4. Start the server:

```bash
# With YAML
./build/bin/mygramdb config.yaml

# With JSON
./build/bin/mygramdb config.json
```

## Automatic Validation

All configuration files (both YAML and JSON) are automatically validated at startup using a built-in JSON Schema. The validation checks for:

- **Required fields**: Ensures all mandatory settings are present
- **Type checking**: Validates data types (strings, numbers, booleans, etc.)
- **Value constraints**: Checks ranges, enums, and patterns
- **Unknown keys**: Detects typos and unsupported options

If validation fails, MygramDB will display a detailed error message pointing to the exact problem in your configuration file.

**Custom Schema (Advanced):**

Use `--schema` to add deployment-specific validation constraints on top of the
built-in schema. It cannot make unsupported configuration keys valid:

```bash
./build/bin/mygramdb config.yaml --schema custom-schema.json
```

## Grafana Dashboard

### grafana-dashboard.json

Prometheus + Grafana dashboard for monitoring MygramDB instances.

**Panels:**

| Row | Left | Right |
|-----|------|-------|
| Header | Uptime / Clients / Documents | Memory % / Replication / Memory Health |
| 1 | Commands / sec | Memory Usage (index / documents / RSS) |
| 2 | Command Calls by Type (stacked) | Connected Clients |
| 3 | Replication Events / sec | Index Size (documents / terms) |
| 4 | Replication Status | System Memory % |

**Prerequisites:**

- MygramDB with HTTP API enabled (`api.http.enable: true`)
- Prometheus scraping the `/metrics` endpoint
- When `api.admin_token` is set, that token as the bearer credential of the scrape job (`authorization.credentials_file`). Without it `/metrics` leaves out the replication metrics, and the replication panels show no data

**Import:**

1. Open Grafana → Dashboards → Import
2. Upload `grafana-dashboard.json` or paste its contents
3. Select your Prometheus datasource
4. Click Import

## Configuration Documentation

For detailed documentation on all configuration options, see:

- [English Documentation](https://mygramdb.libraz.net/docs/configuration)
- [Japanese Documentation](https://mygramdb.libraz.net/ja/docs/configuration)

## MySQL Prerequisites

Before starting MygramDB, ensure your MySQL or MariaDB server meets the following. MygramDB checks the settings in 1 to 3 at startup and refuses to start when one is not met.

1. **Binary log enabled, in ROW format, with full row images, full row metadata and checksums:**

```sql
SHOW VARIABLES LIKE 'log_bin';
-- Should show: log_bin = ON
SHOW VARIABLES LIKE 'binlog_format';
-- Should show: binlog_format = ROW
SHOW VARIABLES LIKE 'binlog_row_image';
-- Should show: binlog_row_image = FULL
SHOW VARIABLES LIKE 'binlog_row_metadata';
-- Should show: binlog_row_metadata = FULL
SHOW VARIABLES LIKE 'binlog_checksum';
-- Should show: binlog_checksum = CRC32
```

2. **Settings that differ by server:**

MySQL only:

```sql
SHOW VARIABLES LIKE 'gtid_mode';
-- Should show: gtid_mode = ON
SHOW VARIABLES LIKE 'binlog_transaction_compression';
-- Should show: binlog_transaction_compression = OFF
SHOW VARIABLES LIKE 'binlog_row_value_options';
-- Should not contain PARTIAL_JSON
```

MariaDB only (GTID is always on):

```sql
SHOW VARIABLES LIKE 'log_bin_compress';
-- Should show: log_bin_compress = OFF
SHOW VARIABLES LIKE 'binlog_storage_engine';
-- Should be empty, or not exist
```

3. **If the source server is itself a replica**, `log_replica_updates` (MariaDB: `log_slave_updates`) must also be ON; otherwise replicated writes never reach its binary log.

4. **Replication user created, with SELECT on the source database:**

```sql
CREATE USER 'repl_user'@'%' IDENTIFIED BY 'your_password';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'repl_user'@'%';
GRANT SELECT ON your_database.* TO 'repl_user'@'%';
FLUSH PRIVILEGES;
```

SELECT is required for the initial table snapshot and schema checks, not just for replication; REPLICATION SLAVE/CLIENT alone is not enough.

See the [Replication Guide](https://mygramdb.libraz.net/docs/replication) for more details.
