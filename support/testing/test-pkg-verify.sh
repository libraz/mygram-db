#!/bin/bash
set -euo pipefail

# =============================================================================
# MygramDB Package Verification Test
# =============================================================================
# Tests package installation, binary functionality, and integration with MySQL.
#
# Usage:
#   test-pkg-verify.sh --type rpm --distro el9 [--arch x86_64] [--integration]
#   test-pkg-verify.sh --type deb --distro jammy [--arch x86_64] [--integration]
#
# Levels:
#   Basic (default):  install, file checks, --version, --help, -t config-test
#   Integration:      + MySQL, server start, health check, search, CLI, and the
#                     server running as the installed systemd unit
#   Upgrade:          --upgrade-from FILE, with --integration: replace the older
#                     package FILE by the tested one under a running service.
#                     The tested package needs the higher version; build and
#                     verify it with MYGRAMDB_VERSION set.
# =============================================================================

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Defaults
PKG_TYPE=""
DISTRO=""
# Normalize architecture (macOS returns arm64)
_DETECTED_ARCH="$(uname -m)"
if [ "$_DETECTED_ARCH" = "arm64" ]; then _DETECTED_ARCH="aarch64"; fi
ARCH="$_DETECTED_ARCH"
INTEGRATION=false
CLEANUP=true
UPGRADE_FROM=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --type)       PKG_TYPE="$2";   shift 2 ;;
        --distro)     DISTRO="$2";     shift 2 ;;
        --arch)       ARCH="$2";       shift 2 ;;
        --integration) INTEGRATION=true; shift ;;
        --upgrade-from) UPGRADE_FROM="$2"; shift 2 ;;
        --no-cleanup) CLEANUP=false;    shift ;;
        *)            echo "Unknown option: $1"; exit 1 ;;
    esac
done

if [ -z "$PKG_TYPE" ] || [ -z "$DISTRO" ]; then
    echo "Usage: $0 --type {rpm|deb} --distro {el9|el10|jammy|noble} [--arch ARCH] [--integration]"
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(git rev-parse --show-toplevel)"
VERSION="${MYGRAMDB_VERSION:-$(git describe --tags --abbrev=0 2>/dev/null | sed 's/^v//' || echo "0.0.0")}"

# Map distro to Docker image and package path
case "$DISTRO" in
    el9)
        BASE_IMAGE="almalinux:9"
        EL_VERSION="9"
        ;;
    el10)
        BASE_IMAGE="almalinux:10"
        EL_VERSION="10"
        ;;
    jammy)
        BASE_IMAGE="ubuntu:22.04"
        UBUNTU_VERSION="22.04"
        ;;
    noble)
        BASE_IMAGE="ubuntu:24.04"
        UBUNTU_VERSION="24.04"
        ;;
    *)
        echo -e "${RED}Unknown distro: $DISTRO${NC}"
        exit 1
        ;;
esac

# Map arch to Docker platform
case "$ARCH" in
    x86_64)  DOCKER_PLATFORM="linux/amd64"; DEB_ARCH="amd64" ;;
    aarch64) DOCKER_PLATFORM="linux/arm64"; DEB_ARCH="arm64" ;;
    *)       echo -e "${RED}Unsupported arch: $ARCH${NC}"; exit 1 ;;
esac

COMPOSE_PROJECT="mygramdb-pkg-test-${DISTRO}-${ARCH}"
NETWORK_NAME="${COMPOSE_PROJECT}_net"
MYSQL_CONTAINER="${COMPOSE_PROJECT}-mysql"
APP_CONTAINER="${COMPOSE_PROJECT}-app"
UNIT_CONTAINER="${COMPOSE_PROJECT}-unit"

PASS=0
FAIL=0
SKIP=0

pass() { echo -e "  ${GREEN}✓ $1${NC}"; PASS=$((PASS + 1)); }
fail() { echo -e "  ${RED}✗ $1${NC}"; FAIL=$((FAIL + 1)); }
skip() { echo -e "  ${YELLOW}⊘ $1 (skipped)${NC}"; SKIP=$((SKIP + 1)); }

cleanup() {
    if [ "$CLEANUP" = true ]; then
        echo -e "\n${YELLOW}Cleaning up...${NC}"
        # Started with --rm, so stopping it is enough.
        docker stop -t 5 "$UNIT_CONTAINER" > /dev/null 2>&1 || true
        docker rm -f "$APP_CONTAINER" "$MYSQL_CONTAINER" 2>/dev/null || true
        docker network rm "$NETWORK_NAME" 2>/dev/null || true
    fi
}

# Always cleanup on exit if integration mode
if [ "$INTEGRATION" = true ]; then
    trap cleanup EXIT
fi

echo -e "${BLUE}╔══════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║  MygramDB Package Verification               ║${NC}"
echo -e "${BLUE}║  Type: ${PKG_TYPE} | Distro: ${DISTRO} | Arch: ${ARCH}${NC}"
echo -e "${BLUE}║  Version: ${VERSION} | Integration: ${INTEGRATION}${NC}"
echo -e "${BLUE}╚══════════════════════════════════════════════╝${NC}\n"

# =============================================================================
# Phase 1: Build test container with package installed
# =============================================================================
echo -e "${BLUE}── Phase 1: Package Installation ──${NC}"

# Create a temporary Dockerfile for the test
TMPDIR=$(mktemp -d)
CONFIG_FILE="${TMPDIR}/config-test.yaml"
DOCKERFILE="${TMPDIR}/Dockerfile"

# Test config (for -t config-test and integration) is the shipped fixture
cp "${ROOT_DIR}/support/testing/config-rpm-test.yaml" "$CONFIG_FILE"

if [ "$PKG_TYPE" = "rpm" ]; then
    # The documented sequence, signatures checked; EL10 has the client library in AppStream.
    CLIENT_LIBRARY_SETUP=""
    if [ "$EL_VERSION" = 9 ]; then
        CLIENT_LIBRARY_SETUP="RUN dnf install -y https://dev.mysql.com/get/mysql84-community-release-el9-1.noarch.rpm && dnf module disable -y mysql"
    fi
    cat > "$DOCKERFILE" << DOCKERFILE
FROM ${BASE_IMAGE}
RUN dnf install -y --allowerasing procps-ng curl systemd
${CLIENT_LIBRARY_SETUP}
COPY dist/rpm/mygramdb-${VERSION}-1.el${EL_VERSION}.${ARCH}.rpm /tmp/mygramdb.rpm
RUN dnf install -y /tmp/mygramdb.rpm && rm -f /tmp/mygramdb.rpm
COPY config-test.yaml /etc/mygramdb/config.yaml
DOCKERFILE
else
    cat > "$DOCKERFILE" << DOCKERFILE
FROM ${BASE_IMAGE}
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y procps curl systemd systemd-sysv && rm -rf /var/lib/apt/lists/*
COPY dist/deb/mygramdb_${VERSION}-1~${DISTRO}_${DEB_ARCH}.deb /tmp/mygramdb.deb
RUN apt-get update && apt-get install -y /tmp/mygramdb.deb && rm -f /tmp/mygramdb.deb && rm -rf /var/lib/apt/lists/*
COPY config-test.yaml /etc/mygramdb/config.yaml
DOCKERFILE
fi

# Copy required files to temp dir
if [ "$PKG_TYPE" = "rpm" ]; then
    PKG_FILE="${ROOT_DIR}/dist/rpm/mygramdb-${VERSION}-1.el${EL_VERSION}.${ARCH}.rpm"
else
    PKG_FILE="${ROOT_DIR}/dist/deb/mygramdb_${VERSION}-1~${DISTRO}_${DEB_ARCH}.deb"
fi

if [ ! -f "$PKG_FILE" ]; then
    echo -e "${RED}Package not found: ${PKG_FILE}${NC}"
    echo -e "${YELLOW}Build the package first with: make pkg-${PKG_TYPE}-${DISTRO}${NC}"
    rm -rf "$TMPDIR"
    exit 1
fi

if [ "$PKG_TYPE" = "rpm" ]; then
    mkdir -p "${TMPDIR}/dist/rpm"
    cp "$PKG_FILE" "${TMPDIR}/dist/rpm/"
else
    mkdir -p "${TMPDIR}/dist/deb"
    cp "$PKG_FILE" "${TMPDIR}/dist/deb/"
fi

TEST_IMAGE="${COMPOSE_PROJECT}:test"

echo "  Building test image..."
docker buildx build \
    --platform "$DOCKER_PLATFORM" \
    --load \
    -t "$TEST_IMAGE" \
    "$TMPDIR" 2>&1 | tail -1

if [ $? -eq 0 ]; then
    pass "Package installed successfully"
else
    fail "Package installation failed"
    rm -rf "$TMPDIR"
    exit 1
fi

rm -rf "$TMPDIR"

# =============================================================================
# Phase 2: Basic Tests (no MySQL needed)
# =============================================================================
echo -e "\n${BLUE}── Phase 2: Basic Verification ──${NC}"

# Helper to run command in test container
run_test() {
    docker run --rm --platform "$DOCKER_PLATFORM" "$TEST_IMAGE" bash -c "$1" 2>&1
}

# Test: binary exists
if run_test "test -x /usr/bin/mygramdb" > /dev/null 2>&1; then
    pass "mygramdb binary exists and is executable"
else
    fail "mygramdb binary not found"
fi

if run_test "test -x /usr/bin/mygram-cli" > /dev/null 2>&1; then
    pass "mygram-cli binary exists and is executable"
else
    fail "mygram-cli binary not found"
fi

# Test: --version
if VERSION_OUTPUT=$(run_test "/usr/bin/mygramdb --version") && [ "$VERSION_OUTPUT" = "MygramDB v${VERSION}" ]; then
    pass "--version: ${VERSION_OUTPUT}"
else
    fail "--version returned unexpected output: ${VERSION_OUTPUT}"
fi

# Test: --help
HELP_OUTPUT=$(run_test "/usr/bin/mygramdb --help" 2>&1 || true)
if echo "$HELP_OUTPUT" | grep -qi "config\|usage\|options"; then
    pass "--help shows usage information"
else
    fail "--help returned unexpected output"
fi

# Test: -t config-test
if CONFIG_TEST_OUTPUT=$(run_test "/usr/bin/mygramdb -t -c /etc/mygramdb/config.yaml"); then
    pass "-t config-test: configuration is valid"
else
    fail "-t config-test failed: ${CONFIG_TEST_OUTPUT}"
fi

# Test: library dependencies
LDD_OUTPUT=$(run_test "ldd /usr/bin/mygramdb" 2>&1 || true)
if echo "$LDD_OUTPUT" | grep -q "not found"; then
    MISSING=$(echo "$LDD_OUTPUT" | grep "not found")
    fail "Missing library dependencies: ${MISSING}"
else
    pass "All library dependencies satisfied"
fi

# Test: file layout
if run_test "test -f /etc/mygramdb/config.yaml.example" > /dev/null 2>&1; then
    pass "Example config installed in /etc/mygramdb/"
else
    fail "Example config not found in /etc/mygramdb/"
fi

if run_test "test -d /var/lib/mygramdb" > /dev/null 2>&1; then
    pass "Data directory /var/lib/mygramdb exists"
else
    fail "Data directory /var/lib/mygramdb not found"
fi

if run_test "test -d /var/log/mygramdb" > /dev/null 2>&1; then
    pass "Log directory /var/log/mygramdb exists"
else
    fail "Log directory /var/log/mygramdb not found"
fi

# Test: systemd service file
if run_test "test -f /usr/lib/systemd/system/mygramdb.service || test -f /lib/systemd/system/mygramdb.service" > /dev/null 2>&1; then
    pass "Systemd service file installed"

    UNIT_PATH_SETUP='unit_file=/usr/lib/systemd/system/mygramdb.service
        if [ ! -f "$unit_file" ]; then
            unit_file=/lib/systemd/system/mygramdb.service
        fi'
    if run_test "$UNIT_PATH_SETUP
        grep -Fxq 'RestartPreventExitStatus=78' \"\$unit_file\"" > /dev/null 2>&1; then
        pass "Systemd service prevents restart on exit status 78"
    else
        fail "Systemd service is missing RestartPreventExitStatus=78"
    fi

    if run_test "$UNIT_PATH_SETUP
        grep -Fxq 'LimitNOFILE=65536' \"\$unit_file\"" > /dev/null 2>&1; then
        pass "Systemd service raises the open-file limit"
    else
        fail "Systemd service is missing LimitNOFILE=65536"
    fi

    if run_test "test ! -e /etc/systemd/system/multi-user.target.wants/mygramdb.service" > /dev/null 2>&1; then
        pass "Installation leaves the service disabled"
    else
        fail "Installation enabled the service"
    fi

    # An upgrade must not start or restart the service either.
    if SCRIPTLETS=$(run_test 'if command -v dpkg >/dev/null 2>&1; then
            cat /var/lib/dpkg/info/mygramdb.postinst /var/lib/dpkg/info/mygramdb.prerm
        else
            rpm -q --scripts mygramdb
        fi') && [ -n "$SCRIPTLETS" ]; then
        if STATE_CHANGE=$(echo "$SCRIPTLETS" | grep -v '^[[:space:]]*#' | grep -E '_dh_action|start |mark-restart'); then
            fail "Package scripts start or restart the service: $STATE_CHANGE"
        else
            pass "Package scripts do not start or restart the service"
        fi
    else
        fail "Could not read the package scripts"
    fi

    if VERIFY_OUTPUT=$(run_test "$UNIT_PATH_SETUP
        if command -v systemd-analyze >/dev/null 2>&1; then
            systemd-analyze verify \"\$unit_file\"
        else
            echo 'systemd-analyze unavailable'
        fi"); then
        if [ "$VERIFY_OUTPUT" = "systemd-analyze unavailable" ]; then
            skip "systemd-analyze verify (tool unavailable)"
        else
            pass "systemd-analyze verify"
        fi
    else
        fail "systemd-analyze verify failed: $VERIFY_OUTPUT"
    fi
else
    fail "Systemd service file not found"
fi

# Test: mygramdb user created
if run_test "id mygramdb" > /dev/null 2>&1; then
    pass "mygramdb user exists"
else
    fail "mygramdb user not found"
fi

# =============================================================================
# Phase 3: Integration Tests (with MySQL)
# =============================================================================
if [ "$INTEGRATION" = false ]; then
    skip "Integration tests (use --integration to enable)"
else
    echo -e "\n${BLUE}── Phase 3: Integration Tests (MySQL + Server) ──${NC}"

    # Create network
    docker network create "$NETWORK_NAME" 2>/dev/null || true

    # Start MySQL
    echo "  Starting MySQL..."
    docker run -d \
        --name "$MYSQL_CONTAINER" \
        --network "$NETWORK_NAME" \
        --network-alias mysql \
        --platform "$DOCKER_PLATFORM" \
        -e MYSQL_ROOT_PASSWORD=root_password \
        -e MYSQL_DATABASE=mydb \
        -e MYSQL_USER=repl_user \
        -e MYSQL_PASSWORD=test_password \
        mysql:8.4 \
        --server-id=1 \
        --log-bin=mysql-bin \
        --gtid-mode=ON \
        --enforce-gtid-consistency=ON \
        --binlog-format=ROW \
        --binlog-row-image=FULL \
        --binlog-row-metadata=FULL \
        --character-set-server=utf8mb4 \
        --collation-server=utf8mb4_unicode_ci \
        --mysql-native-password=ON \
        > /dev/null 2>&1

    # Over TCP: the image's temporary init server answers on the socket only.
    echo "  Waiting for MySQL to be ready..."
    MYSQL_READY=false
    for i in $(seq 1 60); do
        if docker exec "$MYSQL_CONTAINER" mysqladmin ping -h 127.0.0.1 -u root -proot_password 2>/dev/null | grep -q "alive"; then
            MYSQL_READY=true
            break
        fi
        sleep 2
    done

    if [ "$MYSQL_READY" = false ]; then
        fail "MySQL failed to start within 120s"
    else
        pass "MySQL is ready"

        # Create test table and insert data
        echo "  Creating test table..."
        # The container has no locale, so the client would default to latin1 and
        # store the Japanese row double-encoded.
        docker exec "$MYSQL_CONTAINER" mysql --default-character-set=utf8mb4 -u root -proot_password mydb -e "
            CREATE TABLE IF NOT EXISTS articles (
                id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
                title VARCHAR(255) NOT NULL,
                content TEXT NOT NULL,
                status INT NOT NULL DEFAULT 1,
                category VARCHAR(50),
                enabled TINYINT NOT NULL DEFAULT 1,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                deleted_at DATETIME NULL DEFAULT NULL,
                PRIMARY KEY (id)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
            INSERT INTO articles (title, content, status, category, enabled) VALUES
                ('Welcome to MygramDB', 'MygramDB is a high-performance in-memory full-text search engine.', 1, 'announcement', 1),
                ('日本語テスト', 'これは日本語の全文検索テストです。MygramDBは高速です。', 1, 'test', 1),
                ('Performance Guide', 'Optimize your search performance with proper n-gram configuration.', 1, 'guide', 1);
        " 2>/dev/null

        # Grant replication privileges and ensure mysql_native_password auth
        docker exec "$MYSQL_CONTAINER" mysql -u root -proot_password -e "
            ALTER USER 'repl_user'@'%' IDENTIFIED WITH mysql_native_password BY 'test_password';
            GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'repl_user'@'%';
            GRANT SELECT ON mydb.* TO 'repl_user'@'%';
            FLUSH PRIVILEGES;
        " 2>/dev/null

        pass "Test data loaded into MySQL"

        # Start MygramDB (must run as non-root; mygramdb user created by package)
        echo "  Starting MygramDB..."
        docker run -d \
            --name "$APP_CONTAINER" \
            --network "$NETWORK_NAME" \
            --platform "$DOCKER_PLATFORM" \
            --user mygramdb \
            "$TEST_IMAGE" \
            /usr/bin/mygramdb -c /etc/mygramdb/config.yaml \
            > /dev/null 2>&1

        # Wait for MygramDB to be ready
        echo "  Waiting for MygramDB to be ready..."
        APP_READY=false
        for i in $(seq 1 60); do
            HEALTH=$(docker exec "$APP_CONTAINER" curl -sf http://localhost:8080/health/live 2>/dev/null || true)
            if echo "$HEALTH" | grep -q "alive"; then
                APP_READY=true
                break
            fi
            # Check if container is still running
            if ! docker ps -q -f "name=$APP_CONTAINER" | grep -q .; then
                echo -e "  ${RED}Container stopped unexpectedly${NC}"
                docker logs "$APP_CONTAINER" 2>&1 | tail -20
                break
            fi
            sleep 2
        done

        if [ "$APP_READY" = false ]; then
            fail "MygramDB failed to start within 120s"
            echo -e "  ${YELLOW}Container logs:${NC}"
            docker logs "$APP_CONTAINER" 2>&1 | tail -20
        else
            pass "MygramDB is alive (HTTP /health/live)"

            # Test: readiness
            sleep 5  # Allow initial snapshot to load
            READY_WAIT=0
            READY_OK=false
            while [ $READY_WAIT -lt 60 ]; do
                READY=$(docker exec "$APP_CONTAINER" curl -sf http://localhost:8080/health/ready 2>/dev/null || true)
                if echo "$READY" | grep -q '"ready"'; then
                    READY_OK=true
                    break
                fi
                sleep 3
                READY_WAIT=$((READY_WAIT + 3))
            done

            if [ "$READY_OK" = true ]; then
                pass "MygramDB is ready (HTTP /health/ready)"
            else
                fail "MygramDB did not become ready within 60s"
                # Continue with other tests anyway
            fi

            # Test: health detail
            DETAIL=$(docker exec "$APP_CONTAINER" curl -sf http://localhost:8080/health/detail 2>/dev/null || true)
            if echo "$DETAIL" | grep -qE '"status"'; then
                pass "Health detail endpoint responds"
            else
                fail "Health detail endpoint failed"
            fi

            # Test: CLI search (via TCP)
            if [ "$READY_OK" = true ]; then
                # Test search via mygram-cli
                CLI_SEARCH=$(docker exec "$APP_CONTAINER" /usr/bin/mygram-cli -h 127.0.0.1 -p 11016 SEARCH articles MygramDB 2>&1 || true)
                if echo "$CLI_SEARCH" | grep -qE "\([1-9][0-9]* results"; then
                    pass "CLI SEARCH returned results"
                else
                    fail "CLI SEARCH failed: ${CLI_SEARCH}"
                fi

                # Test search with Japanese
                CLI_JP=$(docker exec "$APP_CONTAINER" /usr/bin/mygram-cli -h 127.0.0.1 -p 11016 SEARCH articles 日本語 2>&1 || true)
                if echo "$CLI_JP" | grep -qE "\([1-9][0-9]* results"; then
                    pass "CLI SEARCH with Japanese returned results"
                else
                    fail "CLI SEARCH with Japanese failed: ${CLI_JP}"
                fi

                # Test INFO command
                CLI_INFO=$(docker exec "$APP_CONTAINER" /usr/bin/mygram-cli -h 127.0.0.1 -p 11016 INFO 2>&1 || true)
                if echo "$CLI_INFO" | grep -qiE "version|uptime|index|table|articles"; then
                    pass "CLI INFO command works"
                else
                    fail "CLI INFO command failed: ${CLI_INFO}"
                fi
            else
                skip "CLI tests (server not ready)"
            fi
        fi
    fi
fi

# =============================================================================
# Phase 4: The server under the installed systemd unit
# =============================================================================
# Exercises every path the unit's sandbox can refuse: the configuration, log and
# dump directories, the socket listener, the descriptor limit and shutdown.
unit_exec() { docker exec "$UNIT_CONTAINER" "$@" 2>&1; }

# Send commands on one authenticated connection
unit_admin() {
    { echo "AUTH rpm-test-admin-token"; printf '%s\n' "$@"; } |
        docker exec -i "$UNIT_CONTAINER" /usr/bin/mygram-cli 2>&1 || true
}

# Retry a command until its output matches: wait_for <seconds> <pattern> <command...>
wait_for() {
    local deadline=$((SECONDS + $1)) pattern="$2"
    shift 2
    while [ $SECONDS -lt $deadline ]; do
        WAIT_OUTPUT=$("$@" || true)
        if echo "$WAIT_OUTPUT" | grep -qE "$pattern"; then
            return 0
        fi
        sleep 1
    done
    return 1
}

check_wait() {
    local label="$1"
    shift
    if wait_for "$@"; then
        pass "$label"
    else
        fail "$label: ${WAIT_OUTPUT}"
    fi
}

# Prints the server's process ID once it differs from $1.
new_server_pid() {
    unit_exec systemctl show -p MainPID --value mygramdb | grep -vx "$1"
}

check_stop() {
    local state
    unit_exec systemctl stop mygramdb || true
    state=$(unit_exec systemctl show -p ActiveState -p Result -p ExecMainStatus mygramdb | sort | tr '\n' ' ')
    if [ "$state" = "ActiveState=inactive ExecMainStatus=0 Result=success " ]; then
        pass "Unit stops cleanly ($1)"
    else
        fail "Unit did not stop cleanly ($1): ${state}"
    fi
}

start_unit_container() {
    docker run -d --rm \
        --name "$UNIT_CONTAINER" \
        --network "$NETWORK_NAME" \
        --platform "$DOCKER_PLATFORM" \
        --privileged --cgroupns=private --tmpfs /run --tmpfs /tmp \
        "$TEST_IMAGE" /sbin/init > /dev/null

    if ! wait_for 60 'running|degraded' unit_exec systemctl is-system-running; then
        fail "systemd did not start: ${WAIT_OUTPUT}"
        return 1
    fi
}

server_pid() { unit_exec systemctl show -p MainPID --value mygramdb; }
server_ready() { unit_exec curl -sf http://127.0.0.1:8080/health/ready; }

check_restart() {
    local before
    before=$(server_pid)
    if unit_exec systemctl restart mygramdb && wait_for 60 '^[1-9][0-9]*$' new_server_pid "$before"; then
        pass "systemctl restart replaces the server ($1)"
    else
        fail "systemctl restart did not replace the server ($1)"
    fi
    check_wait "Server becomes ready after systemctl restart ($1)" 120 '"ready"' server_ready
}

verify_unit() {
    echo -e "\n${BLUE}── Phase 4: Installed systemd unit ──${NC}"
    start_unit_container || return 0

    unit_exec sed -i 's|^logging:|logging:\n  file: "/var/log/mygramdb/mygramdb.log"|' /etc/mygramdb/config.yaml
    unit_exec systemctl start mygramdb || true
    if ! wait_for 120 '"ready"' server_ready; then
        fail "Server did not become ready under the unit"
        unit_exec systemctl status --no-pager mygramdb || true
        unit_exec journalctl --no-pager -n 30 -u mygramdb || true
        unit_exec tail -n 30 /var/log/mygramdb/mygramdb.log || true
        return
    fi
    pass "Server is ready under the unit"

    local pid limits connections owner privileges complaints
    pid=$(unit_exec systemctl show -p MainPID --value mygramdb)
    if unit_exec grep -Eq '^Seccomp:[[:space:]]+2$' "/proc/${pid}/status"; then
        pass "System call filter is active"
    else
        fail "System call filter is not active"
    fi
    owner=$(unit_exec stat -c %U "/proc/${pid}")
    privileges=$(unit_exec grep -E '^(NoNewPrivs|CapEff|CapBnd):' "/proc/${pid}/status" | tr -d '\t' | tr '\n' ' ')
    if [ "$owner $privileges" = "mygramdb CapEff:0000000000000000 CapBnd:0000000000000000 NoNewPrivs:1 " ]; then
        pass "Server runs as mygramdb without privileges"
    else
        fail "Unexpected user or privileges: ${owner} ${privileges}"
    fi
    # systemd ignores a directive it does not know and only reports it.
    complaints=$(unit_exec bash -c \
        'systemd-analyze verify "$(systemctl show -p FragmentPath --value mygramdb)" 2>&1' | grep 'mygramdb.service' || true)
    if [ -z "$complaints" ]; then
        pass "systemd accepts every directive"
    else
        fail "systemd reports the unit: ${complaints}"
    fi
    limits=$(unit_exec grep 'Max open files' "/proc/${pid}/limits" || true)
    if echo "$limits" | grep -Eq '65536 +65536'; then
        pass "Open-file limit reaches the server"
    else
        fail "Unexpected open-file limit: ${limits}"
    fi
    if unit_exec test -s /var/log/mygramdb/mygramdb.log; then
        pass "Configured log file is written"
    else
        fail "Configured log file is missing or empty"
    fi

    # More connections than the usual soft limit of 1024 allows. The last one
    # must be answered while the others are still open.
    connections=$(unit_exec bash -c 'ulimit -n 4096
        for i in $(seq 1 2000); do exec {fd}<>/dev/tcp/127.0.0.1/11016 || exit 1; done
        printf "INFO\r\n" >&"$fd"
        IFS= read -r -t 10 line <&"$fd"
        echo "$line; server descriptors: $(ls "/proc/$0/fd" | wc -l)"' "$pid" || true)
    if echo "$connections" | tr -d '\r' | grep -Eq '^OK INFO.*; server descriptors: 2[0-9]{3}$'; then
        pass "Server holds 2000 connections at once"
    else
        fail "Server did not hold 2000 connections: ${connections}"
    fi

    check_wait "SYNC is accepted" 30 'SYNC (STARTED|articles)|OK SYNC' unit_admin "SYNC articles"
    check_wait "SYNC completes" 60 'COMPLETED' unit_admin "SYNC STATUS"
    check_wait "DUMP SAVE is accepted" 30 'unit-test.dmp' unit_admin "DUMP SAVE unit-test.dmp"
    check_wait "DUMP SAVE completes" 60 'COMPLETED' unit_admin "DUMP STATUS"
    if unit_exec test -s /var/lib/mygramdb/dumps/unit-test.dmp; then
        pass "Dump file is written to dump.dir"
    else
        fail "Dump file is missing"
    fi
    check_wait "DUMP LOAD succeeds" 60 'LOADED|[Ll]oaded' unit_admin "DUMP LOAD unit-test.dmp"
    check_wait "SEARCH answers after DUMP LOAD" 30 '\([1-9][0-9]* results' \
        unit_exec /usr/bin/mygram-cli SEARCH articles MygramDB
    unit_exec kill -KILL "$pid"
    if wait_for 60 '^[1-9][0-9]*$' new_server_pid "$pid"; then
        pass "systemd restarts a killed server"
    else
        fail "systemd did not restart a killed server"
    fi
    check_wait "Restarted server becomes ready" 120 '"ready"' server_ready
    check_restart "unit"
    # The unit defines no reload, so systemd must refuse it and leave the server alone.
    pid=$(server_pid)
    if unit_exec systemctl reload mygramdb > /dev/null; then
        fail "systemctl reload succeeded although the unit defines none"
    elif [ "$(server_pid)" = "$pid" ] && server_ready > /dev/null; then
        pass "systemctl reload is refused and the server keeps running"
    else
        fail "systemctl reload disturbed the server"
    fi
    check_stop "TCP listener"

    local socket=/var/lib/mygramdb/mygramdb.sock
    unit_exec sed -i "s|^api:|api:\n  unix_socket:\n    path: \"${socket}\"|" /etc/mygramdb/config.yaml
    unit_exec systemctl start mygramdb || true
    check_wait "Server answers on a Unix socket" 120 'version' unit_exec /usr/bin/mygram-cli -s "$socket" INFO
    check_stop "Unix socket listener"
}

# Phase 5: the package scripts must leave a running service, its enablement and
# its configuration alone, and make systemd read the new unit.
verify_upgrade() {
    echo -e "\n${BLUE}── Phase 5: Upgrade from $(basename "$UPGRADE_FROM") ──${NC}"
    local new_file="$PKG_FILE" pid enabled config units
    docker stop -t 5 "$UNIT_CONTAINER" > /dev/null
    for _ in $(seq 30); do
        docker inspect "$UNIT_CONTAINER" > /dev/null 2>&1 || break
        sleep 1
    done
    start_unit_container || return 0

    # Not under /tmp, which is a tmpfs here and hides copied files.
    docker cp "$UPGRADE_FROM" "$UNIT_CONTAINER:/root/old.pkg" > /dev/null
    docker cp "$new_file" "$UNIT_CONTAINER:/root/new.pkg" > /dev/null
    local install remove
    if [ "$PKG_TYPE" = "rpm" ]; then
        remove="rpm -e mygramdb"
        install="rpm -Uvh"
    else
        remove="dpkg -r mygramdb"
        install="dpkg --force-confold -i"
    fi
    if ! unit_exec bash -c "$remove && $install /root/old.pkg && systemctl enable --now mygramdb" ||
        ! wait_for 120 '"ready"' server_ready; then
        fail "The older package did not start: ${WAIT_OUTPUT:-}"
        return
    fi
    pass "The older package is running"

    pid=$(server_pid)
    enabled=$(unit_exec systemctl is-enabled mygramdb || true)
    config=$(unit_exec sha256sum /etc/mygramdb/config.yaml)
    if unit_exec bash -c "$install /root/new.pkg"; then
        pass "Package upgrade succeeds"
    else
        fail "Package upgrade failed"
        return
    fi

    if [ "$(unit_exec systemctl is-active mygramdb)" = active ] && [ "$(server_pid)" = "$pid" ]; then
        pass "Upgrade leaves the running server alone"
    else
        fail "Upgrade stopped or restarted the server"
        unit_exec systemctl status --no-pager mygramdb || true
    fi
    if [ "$(unit_exec systemctl is-enabled mygramdb || true)" = "$enabled" ]; then
        pass "Upgrade keeps the service ${enabled}"
    else
        fail "Upgrade changed the enablement from ${enabled}"
    fi
    if [ "$(unit_exec sha256sum /etc/mygramdb/config.yaml)" = "$config" ]; then
        pass "Upgrade keeps the configuration"
    else
        fail "Upgrade changed the configuration"
    fi
    if [ "$(unit_exec systemctl show -p NeedDaemonReload --value mygramdb)" = no ] &&
        unit_exec systemctl cat mygramdb | grep '^SystemCallFilter=' > /dev/null; then
        pass "systemd has read the new unit"
    else
        fail "systemd still uses the old unit"
    fi
    # /lib may be a link to /usr/lib, so resolve before counting.
    units=$(unit_exec bash -c 'for d in /etc /run /lib /usr/lib /usr/local/lib; do
        f=$d/systemd/system/mygramdb.service; [ ! -f "$f" ] || readlink -f "$f"; done | sort -u')
    if [ "$(echo "$units" | wc -l)" -eq 1 ] &&
        [ "$(unit_exec systemctl show -p FragmentPath --value mygramdb | xargs docker exec "$UNIT_CONTAINER" readlink -f)" = "$units" ]; then
        pass "Exactly one unit file is installed, and it is the one in use"
    else
        fail "Unexpected unit files: ${units}"
    fi
    check_restart "after the upgrade"
    check_wait "The upgraded version answers" 30 "$VERSION" unit_exec /usr/bin/mygram-cli INFO
    check_stop "after the upgrade"
}

if [ "$INTEGRATION" = true ] && [ "$MYSQL_READY" = true ]; then
    verify_unit
    if [ -n "$UPGRADE_FROM" ]; then
        verify_upgrade
    fi
fi

# =============================================================================
# Summary
# =============================================================================
echo -e "\n${BLUE}══════════════════════════════════════════════${NC}"
TOTAL=$((PASS + FAIL + SKIP))
echo -e "  Results: ${GREEN}${PASS} passed${NC}, ${RED}${FAIL} failed${NC}, ${YELLOW}${SKIP} skipped${NC} (${TOTAL} total)"

if [ "$FAIL" -gt 0 ]; then
    echo -e "  ${RED}VERIFICATION FAILED${NC}"
    echo -e "${BLUE}══════════════════════════════════════════════${NC}"
    exit 1
else
    echo -e "  ${GREEN}VERIFICATION PASSED${NC}"
    echo -e "${BLUE}══════════════════════════════════════════════${NC}"
    exit 0
fi
