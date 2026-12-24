# RPM Testing Environment

This directory contains files for testing MygramDB RPM packages in a Docker environment.

## Files

- `Dockerfile.rpm-test` - Dockerfile for building RPM test container
- `docker-compose.rpm-test.yml` - Docker Compose configuration for RPM testing
- `config-rpm-test.yaml` - MygramDB configuration file for testing

## Usage

### Build and Start Test Environment

```bash
# From project root
cd /path/to/mygram-db

# Build the RPM test image
docker compose -f support/testing/docker-compose.rpm-test.yml build

# Start the test environment
docker compose -f support/testing/docker-compose.rpm-test.yml up -d

# Check logs
docker compose -f support/testing/docker-compose.rpm-test.yml logs -f
```

### Test Basic Functionality

```bash
# Re-run the table load by hand (the initial load already runs at startup).
# SYNC needs AUTH on the same connection; the token is api.admin_token in config-rpm-test.yaml.
printf 'AUTH rpm-test-admin-token\nSYNC articles\n' | \
  docker compose -f support/testing/docker-compose.rpm-test.yml exec -T mygramdb \
  mygram-cli -p 11016

# Test COUNT
docker compose -f support/testing/docker-compose.rpm-test.yml exec mygramdb \
  mygram-cli -p 11016 COUNT articles "MygramDB"

# Test SEARCH
docker compose -f support/testing/docker-compose.rpm-test.yml exec mygramdb \
  mygram-cli -p 11016 SEARCH articles "MygramDB" LIMIT 10

# Test INFO
docker compose -f support/testing/docker-compose.rpm-test.yml exec mygramdb \
  mygram-cli -p 11016 INFO
```

### Cleanup

```bash
# Stop and remove containers
docker compose -f support/testing/docker-compose.rpm-test.yml down

# Remove volumes (WARNING: deletes all data)
docker compose -f support/testing/docker-compose.rpm-test.yml down -v
```

## Test Environment Details

- **Base Image**: Rocky Linux 9
- **MySQL Version**: 8.4
- **MygramDB Port**: 11017 (mapped from container port 11016)
- **MySQL Port**: 3307 (mapped from container port 3306)

## Configuration

The test environment uses:
- MySQL 8.4 with GTID mode enabled
- Network ACL allowing loopback and Docker's default bridge pool (`127.0.0.1/32`, `172.16.0.0/12`)
- Sample table: `articles` with test data

## Notes

- This environment is for testing RPM packages only
- RPM packages are automatically downloaded from GitHub Releases
- The environment uses the latest released version by default
- To test a specific version, set the `MYGRAMDB_VERSION` environment variable when building, for example
  `MYGRAMDB_VERSION=1.14.0 docker compose -f support/testing/docker-compose.rpm-test.yml build`
