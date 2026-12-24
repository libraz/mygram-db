#!/bin/sh
set -eu

entrypoint=$1
mygramdb_binary=$2
test_dir=$3
generated_config=$test_dir/generated.yaml
existing_config=$test_dir/existing.yaml
# Every entrypoint run below records its endpoint here, not in /tmp.
export MYGRAMDB_ENDPOINT_FILE="$test_dir/healthcheck_endpoint"

mkdir -p "$test_dir"
rm -f "$generated_config" "$existing_config"

# help/version are the bare words a container caller naturally reaches for;
# the entrypoint must translate them to --help/--version rather than passing
# the literal word through as a positional argument (which mygramdb would
# otherwise try to open as a config file and fail).
for word in help version; do
  if ! MYGRAMDB_BINARY=$mygramdb_binary sh "$entrypoint" "$word" > "$test_dir/$word.log" 2>&1; then
    echo "entrypoint '$word' exited non-zero; see $test_dir/$word.log" >&2
    exit 1
  fi
done
grep -Fq 'Usage:' "$test_dir/help.log"
grep -Eq '[0-9]+\.[0-9]+\.[0-9]+' "$test_dir/version.log"

CONFIG_FILE=$generated_config \
MYGRAMDB_BINARY=$mygramdb_binary \
DUMP_DIR=$test_dir/dumps \
MYSQL_PASSWORD='numeric "12345" \ password
with-newline' \
MYSQL_USER=12345 \
MYSQL_DATABASE=testdb \
TABLE_NAME=docs \
TABLE_TEXT_COLUMN=body \
NETWORK_ALLOW_CIDRS=127.0.0.1/32 \
API_ADMIN_TOKEN='test-admin-token' \
sh "$entrypoint" test-config > "$test_dir/startup.log"

test -s "$generated_config"
grep -Fq "Dump: dir=$test_dir/dumps, interval_sec=0, retain=3" "$test_dir/startup.log"
grep -Fq '  password: "numeric \"12345\" \\ password\nwith-newline"' "$generated_config"
grep -q '^[[:space:]]*kanji_ngram_size: 0$' "$generated_config"
grep -q '^bm25:$' "$generated_config"
grep -q '^cache:$' "$generated_config"
grep -q '^  rate_limiting:$' "$generated_config"
grep -Fq '  admin_token: "test-admin-token"' "$generated_config"

> "$test_dir/placeholder.log"
if CONFIG_FILE=$test_dir/placeholder.yaml \
  MYGRAMDB_BINARY=$mygramdb_binary \
  DUMP_DIR=$test_dir/dumps \
  MYSQL_PASSWORD=your_secure_password_here \
  NETWORK_ALLOW_CIDRS=127.0.0.1/32 \
  sh "$entrypoint" test-config > "$test_dir/placeholder.log" 2>&1; then
  echo "entrypoint started with the .env.example placeholder MYSQL_PASSWORD" >&2
  exit 1
fi
grep -Fq 'MYSQL_PASSWORD still holds the .env.example placeholder' "$test_dir/placeholder.log"
test ! -e "$test_dir/placeholder.yaml"

> "$test_dir/root_placeholder.log"
if CONFIG_FILE=$test_dir/root_placeholder.yaml \
  MYGRAMDB_BINARY=$mygramdb_binary \
  DUMP_DIR=$test_dir/dumps \
  MYSQL_PASSWORD=a_real_password \
  MYSQL_ROOT_PASSWORD=root_secure_password_here \
  NETWORK_ALLOW_CIDRS=127.0.0.1/32 \
  sh "$entrypoint" test-config > "$test_dir/root_placeholder.log" 2>&1; then
  echo "entrypoint started with the .env.example placeholder MYSQL_ROOT_PASSWORD" >&2
  exit 1
fi
grep -Fq 'MYSQL_ROOT_PASSWORD still holds the .env.example placeholder' "$test_dir/root_placeholder.log"
test ! -e "$test_dir/root_placeholder.yaml"

printf '%s\n' '# operator-owned sentinel' > "$existing_config"
CONFIG_FILE=$existing_config \
MYGRAMDB_BINARY=$(command -v true) \
DUMP_DIR=$test_dir/dumps \
NETWORK_ALLOW_CIDRS=127.0.0.1/32 \
sh "$entrypoint" mygramdb > "$test_dir/started.log" 2>&1
test "$(cat "$existing_config")" = '# operator-owned sentinel'
if [ -s "$test_dir/started.log" ]; then
  echo "the entrypoint wrote to the log of a started server; see $test_dir/started.log" >&2
  exit 1
fi

fake_binary=$test_dir/config-test-failure
cat > "$fake_binary" <<'EOF'
#!/bin/sh
if [ "$1" = "-t" ]; then
  exit 78
fi
exit 99
EOF
chmod +x "$fake_binary"

status=0
CONFIG_FILE=$existing_config \
MYGRAMDB_BINARY=$fake_binary \
DUMP_DIR=$test_dir/dumps \
NETWORK_ALLOW_CIDRS=127.0.0.1/32 \
sh "$entrypoint" mygramdb > "$test_dir/config-test-failure.log" 2>&1 || status=$?
if [ "$status" -ne 78 ]; then
  echo "config-test exit status 78: got $status; see $test_dir/config-test-failure.log" >&2
  exit 1
fi
grep -Fxq "Using existing configuration file: $existing_config" "$test_dir/config-test-failure.log"

grep -q 'DUMP_INTERVAL_SEC' "$4"
if grep -q 'SNAPSHOT_INTERVAL_SEC' "$4"; then
  echo "legacy SNAPSHOT_INTERVAL_SEC remains in Docker compose" >&2
  exit 1
fi
# A compose health check would replace the image's own.
if grep -q 'health/live' "$4"; then
  echo "Docker compose overrides the image's HEALTHCHECK" >&2
  exit 1
fi

# entrypoint.sh's placeholder check for MYSQL_ROOT_PASSWORD only fires if the
# variable actually reaches the mygramdb container; the mysql service's own
# assignment (plus its healthcheck's shell reference, which is a different
# pattern) must not be the only place it appears.
root_password_assignments=$(grep -c 'MYSQL_ROOT_PASSWORD:' "$4")
if [ "$root_password_assignments" -lt 2 ]; then
  echo "MYSQL_ROOT_PASSWORD is not wired into the mygramdb service; entrypoint.sh's placeholder check is unreachable there" >&2
  exit 1
fi

repo_root=$(dirname "$4")
env_example=$repo_root/.env.example
for variable in API_HTTP_ENABLE API_HTTP_BIND API_HTTP_PORT DUMP_DIR DUMP_INTERVAL_SEC \
  DUMP_RETAIN MEMORY_VERIFY_TEXT BM25_ENABLE REPLICATION_AUTO_INITIAL_SNAPSHOT; do
  grep -q "^${variable}=" "$env_example"
done
grep -q '^API_ADMIN_TOKEN=CHANGE_ME_GENERATE_RANDOM_SECRET$' "$env_example"
# The placeholders the entrypoint refuses to start on have to keep matching the
# values the sample environment ships.
grep -q '^MYSQL_PASSWORD=your_secure_password_here$' "$env_example"
grep -q '^MYSQL_ROOT_PASSWORD=root_secure_password_here$' "$env_example"
grep -q '^API_BIND=127\.0\.0\.1$' "$env_example"
grep -q '^API_HTTP_BIND=127\.0\.0\.1$' "$env_example"
grep -q '^NETWORK_ALLOW_CIDRS=127\.0\.0\.1/32,172\.16\.0\.0/12$' "$env_example"
grep -Fq 'API_BIND: ${API_CONTAINER_BIND:-0.0.0.0}' "$4"
grep -Fq 'API_HTTP_BIND: ${API_HTTP_CONTAINER_BIND:-0.0.0.0}' "$4"
grep -Fq '127.0.0.1:${API_PORT:-11016}:${API_PORT:-11016}' "$4"
grep -Fq '127.0.0.1:${API_HTTP_PORT:-8080}:${API_HTTP_PORT:-8080}' "$4"

# A sample stack that cannot serve a query is worse than one that fails to
# start, so the pieces that make it usable are asserted rather than assumed.
grep -Fq 'REPLICATION_AUTO_INITIAL_SNAPSHOT: ${REPLICATION_AUTO_INITIAL_SNAPSHOT:-true}' "$4"
grep -q '^SET NAMES utf8mb4;$' "$repo_root/support/docker/mysql/init/01-create-tables.sql"
grep -q 'REPLICATION CLIENT' "$repo_root/support/docker/mysql/init/02-grant-replication.sh"

grep -q '^bm25:$' "$repo_root/examples/config.yaml"

# The image's health check must probe the endpoint the entrypoint recorded. The
# Dockerfile names the script by its installed path, so check that wiring as
# text and run the script from the source tree with a stand-in CLI.
healthcheck_cmd=$(awk '/^HEALTHCHECK /{getline; sub(/^[[:space:]]*CMD[[:space:]]+/, ""); print; exit}' "$repo_root/Dockerfile")
if [ "$healthcheck_cmd" != '["/usr/local/bin/healthcheck.sh"]' ] ||
  ! grep -Eq '^COPY .*support/docker/healthcheck\.sh .*/usr/local/bin/$' "$repo_root/Dockerfile"; then
  echo "Dockerfile does not install healthcheck.sh and run it as HEALTHCHECK" >&2
  exit 1
fi

endpoint=$MYGRAMDB_ENDPOINT_FILE
probe=$test_dir/healthcheck_probe
healthcheck_log=$test_dir/healthcheck.log
fake_cli=$test_dir/healthcheck_cli
cat > "$fake_cli" <<'EOF'
#!/bin/sh
echo "$*" > "$PROBE_FILE"
exit "$CLI_STATUS"
EOF
chmod +x "$fake_cli"

# run_healthcheck <endpoint file> <CLI exit status>
run_healthcheck() {
  : > "$probe"
  PROBE_FILE=$probe CLI_STATUS=$2 MYGRAM_CLI=$fake_cli MYGRAMDB_ENDPOINT_FILE=$1 \
    sh "$repo_root/support/docker/healthcheck.sh" > "$healthcheck_log" 2>&1
}

# expect_probe <endpoint file> <CLI arguments>
expect_probe() {
  if ! run_healthcheck "$1" 0 || [ "$(cat "$probe")" != "$2" ]; then
    echo "HEALTHCHECK did not probe with '$2'; see $healthcheck_log" >&2
    exit 1
  fi
}

expect_probe "$test_dir/no_endpoint_record" "-h 127.0.0.1 -p 11016 INFO"
echo "tcp 172.20.0.5 9999" > "$endpoint"
expect_probe "$endpoint" "-h 172.20.0.5 -p 9999 INFO"
if run_healthcheck "$endpoint" 1; then
  echo "HEALTHCHECK must fail when the server does not answer" >&2
  exit 1
fi
echo "unix /run/mygramdb.sock" > "$endpoint"
expect_probe "$endpoint" "-s /run/mygramdb.sock INFO"

for record in "unknown" "" "tcp 127.0.0.1" "tcp 127.0.0.1 port"; do
  echo "$record" > "$endpoint"
  if run_healthcheck "$endpoint" 0 || [ -s "$probe" ] ||
    ! grep -q 'does not name an endpoint' "$healthcheck_log"; then
    echo "HEALTHCHECK must reject the endpoint record '$record'" >&2
    exit 1
  fi
done

# The record is parsed from the summary of the real configuration test, so only
# the server start is replaced here.
config_test_only=$test_dir/config_test_only
cat > "$config_test_only" <<'EOF'
#!/bin/sh
[ "$1" = "-t" ] || exit 0
exec "$REAL_BINARY" "$@"
EOF
chmod +x "$config_test_only"

# expect_record <config file> <record>
expect_record() {
  if ! REAL_BINARY=$mygramdb_binary MYGRAMDB_BINARY=$config_test_only CONFIG_FILE=$1 \
    DUMP_DIR=$test_dir/dumps \
    sh "$entrypoint" mygramdb > "$healthcheck_log" 2>&1 || [ "$(cat "$endpoint")" != "$2" ]; then
    echo "entrypoint did not record '$2'; see $healthcheck_log" >&2
    exit 1
  fi
}

tcp_config=$test_dir/tcp.yaml
sed 's/^    port: 11016$/    port: 12016/' "$generated_config" > "$tcp_config"
expect_record "$tcp_config" "tcp 127.0.0.1 12016"
socket_config=$test_dir/socket.yaml
awk '{ print } /^api:$/ { print "  unix_socket:\n    path: \"/run/mygramdb.sock\"" }' \
  "$generated_config" > "$socket_config"
expect_record "$socket_config" "unix /run/mygramdb.sock"

# With SKIP_CONFIG_GEN=true the given command runs as it is, and the endpoint is
# still recorded when that command is the server.
skip_bin=$test_dir/skip_bin
started=$test_dir/skip_started
mkdir -p "$skip_bin"
cat > "$skip_bin/mygramdb" <<'EOF'
#!/bin/sh
for last; do :; done
[ "$last" != "-t" ] || exec "$REAL_BINARY" "$@"
echo "$*" > "$STARTED_FILE"
[ ! -p "$2" ] || cat "$2" > "$STARTED_FILE.config"
exit 7
EOF
chmod +x "$skip_bin/mygramdb"

# run_skipped <command...>, in a container that holds the record of an earlier start
run_skipped() {
  echo "unix /run/earlier.sock" > "$endpoint"
  : > "$started"
  skip_status=0
  REAL_BINARY=$mygramdb_binary STARTED_FILE=$started PATH="$skip_bin:$PATH" SKIP_CONFIG_GEN=true \
    sh "$entrypoint" "$@" > "$healthcheck_log" 2>&1 || skip_status=$?
}

# expect_skip_record <record> <mygramdb arguments...>
expect_skip_record() {
  want=$1
  shift
  run_skipped mygramdb "$@"
  if [ "$skip_status" -ne 7 ] || [ "$(cat "$started")" != "$*" ] || [ -s "$healthcheck_log" ]; then
    echo "SKIP_CONFIG_GEN must run 'mygramdb $*' unchanged; see $healthcheck_log" >&2
    exit 1
  fi
  if [ "$(cat "$endpoint")" != "$want" ]; then
    echo "SKIP_CONFIG_GEN did not record '$want' for 'mygramdb $*'" >&2
    exit 1
  fi
}

address_config=$test_dir/address.yaml
awk '/^  tcp:$/ { tcp = 1 } tcp && /^    bind:/ { print "    bind: \"172.20.0.5\""; tcp = 0; next } { print }' \
  "$generated_config" > "$address_config"
spaced_config="$test_dir/with space.yaml"
cp "$tcp_config" "$spaced_config"
wildcard_config=$test_dir/wildcard.yaml
sed -e 's/172\.20\.0\.5/::/' -e 's/^    port: 11016$/    port: 12017/' "$address_config" > "$wildcard_config"
refused_config=$test_dir/refused.yaml
echo "unknown_section: {}" > "$refused_config"

expect_skip_record "tcp 127.0.0.1 12016" -c "$tcp_config"
expect_skip_record "tcp 127.0.0.1 12016" "$spaced_config"
expect_skip_record "unix /run/mygramdb.sock" -c "$socket_config"
expect_skip_record "tcp 172.20.0.5 11016" -c "$address_config"
expect_skip_record "tcp 127.0.0.1 12017" -c "$wildcard_config"
expect_skip_record "tcp 127.0.0.1 11016" -c "$refused_config"

# The configuration can be read from the pipe once. A second reader gets an empty
# one instead of blocking.
piped_config=$test_dir/piped
[ -p "$piped_config" ] || mkfifo "$piped_config"
{
  cat "$tcp_config" > "$piped_config"
  while sleep 1; do : > "$piped_config"; done
} > /dev/null 2>&1 &
pipe_writer=$!
# Opening the pipe releases a writer that never got a reader.
trap 'kill "$pipe_writer"; : <> "$piped_config"' EXIT
expect_skip_record "tcp 127.0.0.1 11016" -c "$piped_config"
if ! cmp -s "$tcp_config" "$started.config"; then
  echo "SKIP_CONFIG_GEN must leave a configuration in a named pipe to the server" >&2
  exit 1
fi

run_skipped sh -c "echo wrapped >> '$started'; exit 7"
if [ "$skip_status" -ne 7 ] || [ "$(cat "$started")" != "wrapped" ] ||
  [ "$(cat "$endpoint")" != "unix /run/earlier.sock" ]; then
  echo "SKIP_CONFIG_GEN must run another command unchanged and record nothing" >&2
  exit 1
fi
