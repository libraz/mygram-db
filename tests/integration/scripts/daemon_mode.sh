#!/usr/bin/env bash
# Verify that the real server reaches the post-fork daemon process and that its
# log holds one JSON object per line from the first line to the last.

set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 /path/to/mygramdb" >&2
  exit 2
fi

MYGRAMDB_BIN=$1
if [[ ! -x "$MYGRAMDB_BIN" ]]; then
  echo "mygramdb binary is not executable: $MYGRAMDB_BIN" >&2
  exit 1
fi

TEST_DIR=$(mktemp -d "${TMPDIR:-/tmp}/mygramdb-daemon-test.XXXXXX")
TEST_CONFIG="$TEST_DIR/config.yaml"
TEST_LOG="$TEST_DIR/mygramdb.log"
TEST_DUMP_DIR="$TEST_DIR/dumps"
TEST_PORT=$((20000 + $$ % 20000))

cleanup() {
  local pids
  pids=$(pgrep -f "$MYGRAMDB_BIN.*$TEST_CONFIG" 2>/dev/null || true)
  if [[ -n "$pids" ]]; then
    # shellcheck disable=SC2086 # pgrep intentionally returns a whitespace-separated PID list.
    kill $pids 2>/dev/null || true
  fi
  rm -rf "$TEST_DIR"
}
trap cleanup EXIT HUP INT TERM

cat >"$TEST_CONFIG" <<EOF
mysql:
  host: "127.0.0.1"
  port: 1
  user: "daemon_test"
  password: "daemon_test"
  database: "daemon_test"
  connect_timeout_ms: 100
tables:
  - name: "daemon_test"
    primary_key: "id"
    text_source:
      column: "content"
replication:
  enable: false
  auto_initial_snapshot: false
  server_id: 99999
api:
  tcp:
    bind: "127.0.0.1"
    port: $TEST_PORT
dump:
  dir: "$TEST_DUMP_DIR"
logging:
  level: "info"
  format: "jsonl"
  file: "$TEST_LOG"
EOF

"$MYGRAMDB_BIN" --daemon --config "$TEST_CONFIG"

fail() {
  echo "$1" >&2
  if [[ -f "$TEST_LOG" ]]; then
    sed -n '1,120p' "$TEST_LOG" >&2
  fi
  exit 1
}

wait_for() {
  for _ in {1..100}; do
    if "$@"; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

daemon_pids() { pgrep -f "$MYGRAMDB_BIN.*$TEST_CONFIG"; }
logged() { grep -qs "\"event\":\"$1\"" "$TEST_LOG"; }
stopped() { ! daemon_pids >/dev/null; }

wait_for daemon_pids || fail "daemon grandchild was not observed after the launcher exited"
wait_for logged "server_listening" || fail "the daemon did not log that it is listening"
# shellcheck disable=SC2046 # pgrep intentionally returns a whitespace-separated PID list.
kill $(daemon_pids)
wait_for stopped || fail "the daemon did not stop on SIGTERM"

logged "config_loaded" || fail "lines logged before the configuration was applied are missing"
if grep -vE '^\{"time":"[^"]+","level":"[a-z]+",.+\}$' "$TEST_LOG" >&2; then
  fail "the lines above are not JSON objects with a time and a level"
fi
