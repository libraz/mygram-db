# MygramDB Docker Files

This directory contains Docker-related files for MygramDB.

## Directory Structure

```
support/docker/
├── README.md              # This file
├── entrypoint.sh          # Entrypoint script for configuration generation
└── mysql/
    └── init/              # MySQL initialization scripts
        └── 01-create-tables.sql  # Sample table creation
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

See `.env.example` for all available variables.

### mysql/init/

MySQL initialization scripts that run when the MySQL container starts for the first time.

**01-create-tables.sql:**
- Creates sample `articles` table
- Inserts sample data for testing

To add custom initialization scripts, create new `.sql` files in this directory.
They will be executed in alphabetical order.

## Usage

### Development

```bash
# From project root
docker-compose up -d
```

### Custom Configuration

If you need more advanced configuration, mount your own config file:

```yaml
# docker-compose.override.yml
version: '3.8'
services:
  mygramdb:
    volumes:
      - ./my-custom-config.yaml:/etc/mygramdb/config.yaml:ro
```

## Documentation

See the [Docker Deployment Guide](https://mygramdb.libraz.net/docs/docker-deployment) ([日本語](https://mygramdb.libraz.net/ja/docs/docker-deployment)) for detailed documentation.
