# Multi-stage build for MygramDB
# Stage 1: Builder - Build the application
FROM ubuntu:26.04 AS builder

# Build argument for version (pass with --build-arg MYGRAMDB_VERSION=x.y.z)
ARG MYGRAMDB_VERSION
# Parallel compile jobs (pass with --build-arg BUILD_JOBS=n); defaults to every CPU the build sees
ARG BUILD_JOBS

# Set version as environment variable for CMake
# If not provided, CMake will use git tag or default to 0.0.0
ENV MYGRAMDB_VERSION=${MYGRAMDB_VERSION}

# Prevent interactive prompts
ENV DEBIAN_FRONTEND=noninteractive

# Install build dependencies
RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    git \
    pkg-config \
    libmysqlclient-dev \
    liblz4-dev \
    libicu-dev \
    libreadline-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /build

# Copy source code
COPY . .

# Build the project
RUN mkdir -p build && cd build && \
    if [ -n "$MYGRAMDB_VERSION" ]; then \
      echo "Building with version: $MYGRAMDB_VERSION"; \
    else \
      echo "MYGRAMDB_VERSION not set, CMake will use git tag or default to 0.0.0"; \
    fi && \
    cmake -DCMAKE_BUILD_TYPE=Release \
          -DBUILD_TESTS=OFF \
          -DUSE_ICU=ON \
          -DUSE_MYSQL=ON \
          -DMYGRAMDB_PORTABLE_BUILD=ON \
          -DCMAKE_INSTALL_PREFIX=/usr/local \
          .. && \
    make -j${BUILD_JOBS:-$(nproc)} && \
    make install DESTDIR=/install

# Stage 2: Runtime - Minimal runtime image
FROM ubuntu:26.04

# Install runtime dependencies only
RUN apt-get update && apt-get install -y \
    libstdc++6 \
    libmysqlclient24 \
    liblz4-1 \
    libicu78 \
    libreadline8t64 \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user for running the application. The base image's default
# "ubuntu" account holds UID/GID 1000, which existing data volumes expect.
RUN userdel --remove ubuntu && \
    groupadd -g 1000 mygramdb && \
    useradd -r -u 1000 -g mygramdb -s /bin/bash mygramdb

# Copy binaries and files from builder
COPY --from=builder /install/usr/local /usr/local

# Create directories for data and configuration
RUN mkdir -p /var/lib/mygramdb /etc/mygramdb && \
    chown -R mygramdb:mygramdb /var/lib/mygramdb /etc/mygramdb

# Copy configuration example
COPY --from=builder /build/examples/config-minimal.yaml /etc/mygramdb/config.yaml.example

# Copy entrypoint and health check scripts
COPY support/docker/entrypoint.sh support/docker/healthcheck.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/entrypoint.sh /usr/local/bin/healthcheck.sh

# Switch to non-root user
USER mygramdb

# Set working directory
WORKDIR /var/lib/mygramdb

# Expose default ports (TCP API + HTTP API)
EXPOSE 11016 8080

# Asks the server for INFO on the endpoint it was configured with. The CIDR
# allow list applies to this probe too: NETWORK_ALLOW_CIDRS must contain its
# source address (127.0.0.1/32, or ::1/128 for an IPv6 bind; the bound address
# itself for a bind to one interface) or the container is reported unhealthy.
HEALTHCHECK --interval=30s --timeout=3s --start-period=30s --retries=3 \
    CMD ["/usr/local/bin/healthcheck.sh"]

# Entrypoint script handles configuration generation from env vars
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]

# Default command
CMD ["mygramdb"]
