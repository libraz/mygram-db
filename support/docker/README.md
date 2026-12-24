# MygramDB Docker Files

This directory contains Docker-related files for MygramDB.

## Directory Structure

```
support/docker/
├── README.md              # This file
├── entrypoint.sh          # Entrypoint script for configuration generation
├── healthcheck.sh         # Container health probe
├── bench-entrypoint.sh    # Entrypoint wrapper used by docker-compose.bench.yml
└── mysql/
    ├── init/              # MySQL initialization scripts
    │   ├── 01-create-tables.sql      # Sample table creation
    │   └── 02-grant-replication.sh   # Privileges of the replication account
    └── bench-init/
        └── 02-load-seed.sh           # Benchmark data, used by docker-compose.bench.yml
```

## Files

### entrypoint.sh

Entrypoint script that:
- Reads environment variables
- Generates MygramDB configuration file (`/etc/mygramdb/config.yaml`)
- Validates the configuration
- Starts MygramDB

An existing configuration file wins over the environment variables, which are used only to generate the file when none exists.

When the server starts, the entrypoint prints nothing, so `docker logs` holds the server's own lines in the configured `logging.format`. The one exception is a warning on stderr when the endpoint for the health check cannot be recorded. When the configuration is refused, it prints the path of the file and the output of the check; `test-config` prints them on request.

**Environment Variables Supported:**
- `MYSQL_*` - MySQL connection settings
- `TABLE_*` - Table configuration
- `REPLICATION_*` - Replication settings
- `MEMORY_*` - Memory management
- `BUILD_*` - Index build settings
- `DUMP_*` - Dump persistence
- `CACHE_*`, `BM25_*` - Query cache and relevance scoring
- `API_*` - API server settings
- `NETWORK_ALLOW_CIDRS` - Allowed client CIDRs
- `LOG_*` - Logging configuration

See `.env.example` for these variables. Under the shipped compose file the listener addresses come from `API_CONTAINER_BIND` and `API_HTTP_CONTAINER_BIND` instead of `API_BIND` and `API_HTTP_BIND`.

Two more variables steer the entrypoint itself:
- `CONFIG_FILE` - Path of the configuration file (default `/etc/mygramdb/config.yaml`)
- `SKIP_CONFIG_GEN` - `true` runs the given command directly, without generating a configuration or refusing an invalid one. When the command is `mygramdb`, its configuration is read once beforehand to tell the health check where the server listens; after any other command, when that reading fails, or when the file is a named pipe, the check asks `127.0.0.1:11016`

### mysql/init/

MySQL initialization scripts that run when the MySQL container starts for the first time.

**01-create-tables.sql:**
- Creates sample `articles` table
- Inserts sample data for testing

**02-grant-replication.sh:**
- Grants the replication account `REPLICATION SLAVE`, `REPLICATION CLIENT` and `SELECT` on the database

To add custom initialization scripts, create new `.sql` or `.sh` files in this directory.
They will be executed in alphabetical order.

## Usage

### Development

```bash
# From project root
docker compose up -d
```

### Custom Configuration

If you need more advanced configuration, mount your own config file:

```yaml
# docker-compose.override.yml
services:
  mygramdb:
    volumes:
      - ./my-custom-config.yaml:/etc/mygramdb/config.yaml:ro
```

## Documentation

See the [Docker Deployment Guide](https://mygramdb.libraz.net/docs/docker-deployment) ([日本語](https://mygramdb.libraz.net/ja/docs/docker-deployment)) for detailed documentation.
