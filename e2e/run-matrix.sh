#!/bin/bash
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$SCRIPT_DIR"

# Pinned so the throwaway matrix databases stay separate from any long-lived
# stack that also defines a "mysql" service.
COMPOSE_PROJECT="mygramdb-e2e"

# When to pull the database images: always, missing or never. "missing" keeps
# the local tags that other projects' containers were created from.
IMAGE_PULL="${E2E_IMAGE_PULL:-always}"
case "$IMAGE_PULL" in
    always | missing | never) ;;
    *)
        echo "ERROR: E2E_IMAGE_PULL must be always, missing or never, not '$IMAGE_PULL'"
        exit 1
        ;;
esac

# Parse options
PYTEST_ARGS=()
TARGETS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --only)
            IFS=',' read -ra TARGETS <<< "$2"
            shift 2
            ;;
        *)
            PYTEST_ARGS+=("$1")
            shift
            ;;
    esac
done

# Default: all targets
if [[ ${#TARGETS[@]} -eq 0 ]]; then
    # Every supported LTS series of both flavors, plus the current MySQL
    # Innovation release through the floating "innovation" tag, which always
    # names the current one and so never goes out of support between runs.
    TARGETS=(
        "mysql:8.4" "mysql:9.7" "mysql:innovation"
        "mariadb:10.11" "mariadb:11.4" "mariadb:11.8" "mariadb:12.3"
    )
fi

# Per-flavor MygramDB endpoints. Defaults match the committed configs; the MySQL
# legs take the same overrides as run-all.sh, the MariaDB legs a MARIADB_ prefixed
# set. Captured once, because each leg re-exports the unprefixed names.
# shellcheck source=api-port-config.sh
source "$SCRIPT_DIR/api-port-config.sh"
MYSQL_BASE_CONFIG="$SCRIPT_DIR/docker/mygramdb-test.yaml"
MARIADB_BASE_CONFIG="$SCRIPT_DIR/docker/mygramdb-test-mariadb.yaml"
MYSQL_TCP_PORT_SETTING="${MYGRAMDB_TCP_PORT:-$(_e2e_api_port "$MYSQL_BASE_CONFIG" tcp)}"
MYSQL_HTTP_PORT_SETTING="${MYGRAMDB_HTTP_PORT:-$(_e2e_api_port "$MYSQL_BASE_CONFIG" http)}"
MYSQL_CONFIG_SETTING="${MYGRAMDB_CONFIG:-}"
MYSQL_DB_PORT_SETTING="${MYSQL_HOST_PORT:-23306}"
MARIADB_TCP_PORT_SETTING="${MARIADB_MYGRAMDB_TCP_PORT:-$(_e2e_api_port "$MARIADB_BASE_CONFIG" tcp)}"
MARIADB_HTTP_PORT_SETTING="${MARIADB_MYGRAMDB_HTTP_PORT:-$(_e2e_api_port "$MARIADB_BASE_CONFIG" http)}"
MARIADB_CONFIG_SETTING="${MARIADB_MYGRAMDB_CONFIG:-}"
MARIADB_DB_PORT_SETTING="${MARIADB_PORT:-13306}"

# Fail before any container starts when a chosen port is already taken: a leg
# must reach its own build/bin/mygramdb and its own database, never a server
# another stack left listening there.
if command -v lsof >/dev/null 2>&1; then
    busy=0
    port_specs=()
    if [[ " ${TARGETS[*]} " == *" mysql:"* ]]; then
        port_specs+=("MYGRAMDB_TCP_PORT=$MYSQL_TCP_PORT_SETTING" "MYGRAMDB_HTTP_PORT=$MYSQL_HTTP_PORT_SETTING"
            "MYSQL_HOST_PORT=$MYSQL_DB_PORT_SETTING")
    fi
    if [[ " ${TARGETS[*]} " == *" mariadb:"* ]]; then
        port_specs+=("MARIADB_MYGRAMDB_TCP_PORT=$MARIADB_TCP_PORT_SETTING"
            "MARIADB_MYGRAMDB_HTTP_PORT=$MARIADB_HTTP_PORT_SETTING" "MARIADB_PORT=$MARIADB_DB_PORT_SETTING")
    fi
    for port_spec in ${port_specs[@]+"${port_specs[@]}"}; do
        holder=$(lsof -nP -iTCP:"${port_spec#*=}" -sTCP:LISTEN 2>/dev/null | tail -n +2)
        if [[ -n "$holder" ]]; then
            echo "ERROR: port ${port_spec#*=} (${port_spec%%=*}) is already listening:"
            echo "$holder"
            busy=1
        fi
    done
    if [[ $busy -ne 0 ]]; then
        echo "Set the variables above to free ports (see e2e/README.md)."
        exit 1
    fi
fi

# Check binary
BINARY="$PROJECT_ROOT/build/bin/mygramdb"
if [[ ! -x "$BINARY" ]]; then
    echo "ERROR: MygramDB binary not found at $BINARY"
    exit 1
fi

# shellcheck source=python-env.sh
source "$SCRIPT_DIR/python-env.sh"
e2e_python_setup "$SCRIPT_DIR" || exit 1

mkdir -p results/reports

echo "============================================="
echo " MygramDB E2E Matrix Test"
echo " Targets: ${TARGETS[*]}"
echo "============================================="
echo ""

overall_pass=0
overall_fail=0
declare -a summary_lines

for target in "${TARGETS[@]}"; do
    flavor="${target%%:*}"
    version="${target##*:}"

    echo "============================================="
    echo " $flavor $version"
    echo "============================================="

    # Select compose file and env vars
    if [[ "$flavor" == "mariadb" ]]; then
        compose_file="docker/docker-compose.mariadb.yml"
        export MARIADB_VERSION="$version"
        export DB_FLAVOR="mariadb"
        export MYSQL_VERSION="$version"
        export MYSQL_PORT="$MARIADB_DB_PORT_SETTING"
        export MYGRAM_MYSQL_PORT="$MYSQL_PORT"
        export MYGRAMDB_TCP_PORT="$MARIADB_TCP_PORT_SETTING"
        export MYGRAMDB_HTTP_PORT="$MARIADB_HTTP_PORT_SETTING"
        MYGRAMDB_CONFIG=$(e2e_api_port_config matrix-mariadb "$MARIADB_BASE_CONFIG" \
            "$MARIADB_CONFIG_SETTING" "$MYGRAMDB_TCP_PORT" "$MYGRAMDB_HTTP_PORT")
        export MYGRAMDB_CONFIG
        export MYGRAMDB_DUMP_DIR="$SCRIPT_DIR/results/dumps-mariadb"
    else
        compose_file="docker/docker-compose.yml"
        export MYSQL_VERSION="$version"
        export DB_FLAVOR="mysql"
        export MYSQL_PORT="$MYSQL_DB_PORT_SETTING"
        export MYGRAM_MYSQL_PORT="$MYSQL_PORT"
        export MYGRAMDB_TCP_PORT="$MYSQL_TCP_PORT_SETTING"
        export MYGRAMDB_HTTP_PORT="$MYSQL_HTTP_PORT_SETTING"
        MYGRAMDB_CONFIG=$(e2e_api_port_config matrix-mysql "$MYSQL_BASE_CONFIG" \
            "$MYSQL_CONFIG_SETTING" "$MYGRAMDB_TCP_PORT" "$MYGRAMDB_HTTP_PORT")
        export MYGRAMDB_CONFIG
        export MYGRAMDB_DUMP_DIR="$SCRIPT_DIR/results/dumps"
        unset MARIADB_VERSION 2>/dev/null || true
    fi

    # Stop any previous containers
    docker compose -p "$COMPOSE_PROJECT" -f "docker/docker-compose.yml" down -v 2>/dev/null || true
    docker compose -p "$COMPOSE_PROJECT" -f "docker/docker-compose.mariadb.yml" down -v 2>/dev/null || true

    # Start database. Tags are series names, so the default pulls to test the
    # series' latest patch release rather than whatever the local cache holds.
    echo "Starting $flavor $version..."
    docker compose -p "$COMPOSE_PROJECT" -f "$compose_file" up -d --pull "$IMAGE_PULL" --wait --wait-timeout 120 2>&1

    if [[ $? -ne 0 ]]; then
        echo "FAIL: Could not start $flavor $version"
        summary_lines+=("FAIL  $flavor $version  (container start failed)")
        ((overall_fail++))
        docker compose -p "$COMPOSE_PROJECT" -f "$compose_file" down -v 2>/dev/null || true
        continue
    fi

    # The tag names a series; record the exact server release under test.
    if [[ "$flavor" == "mariadb" ]]; then
        server_version=$(docker compose -p "$COMPOSE_PROJECT" -f "$compose_file" exec -T mariadb \
            sh -c 'MYSQL_PWD="$MARIADB_ROOT_PASSWORD" mariadb -uroot -N -e "SELECT VERSION()"' 2>/dev/null)
    else
        server_version=$(docker compose -p "$COMPOSE_PROJECT" -f "$compose_file" exec -T mysql \
            sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -N -e "SELECT VERSION()"' 2>/dev/null)
    fi
    server_version="${server_version:-unknown}"
    echo "Server version: $server_version"
    echo "MygramDB under test: $BINARY ($("$BINARY" --version 2>&1 | head -n 1)), TCP $MYGRAMDB_TCP_PORT, HTTP $MYGRAMDB_HTTP_PORT, config $MYGRAMDB_CONFIG"

    # Run pytest
    echo "Running tests..."
    report_file="results/reports/${flavor}-${version}.xml"
    "$E2E_PYTHON_BIN" -m pytest \
        --tb=short -q \
        --junitxml="$report_file" \
        ${PYTEST_ARGS[@]+"${PYTEST_ARGS[@]}"} \
        2>&1
    rc=$?

    # Collect summary
    if [[ $rc -eq 0 ]]; then
        summary_lines+=("PASS  $flavor $version  ($server_version)")
        ((overall_pass++))
    else
        summary_lines+=("FAIL  $flavor $version  ($server_version, exit code $rc)")
        ((overall_fail++))
    fi

    # Cleanup
    docker compose -p "$COMPOSE_PROJECT" -f "$compose_file" down -v 2>/dev/null || true
    echo ""
done

# Final summary
echo "============================================="
echo " Matrix Summary"
echo "============================================="
for line in "${summary_lines[@]}"; do
    echo "  $line"
done
echo ""
echo "  Pass: $overall_pass / $((overall_pass + overall_fail))"

if [[ $overall_fail -gt 0 ]]; then
    echo ""
    echo "FAILED: $overall_fail target(s) had failures."
    exit 1
fi

echo ""
echo "All targets passed!"
exit 0
