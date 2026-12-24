#!/bin/sh
# MygramDB container health check: healthy when the server answers INFO.
#
# entrypoint.sh writes the endpoint file, one line in one of two forms:
#   tcp <host> <port>
#   unix <path>
# Without the file (SKIP_CONFIG_GEN=true with a command other than mygramdb) the
# default endpoint is probed. A file in any other form is an error, never a
# reason to probe the default.
set -eu

MYGRAM_CLI=${MYGRAM_CLI:-/usr/local/bin/mygram-cli}
MYGRAMDB_ENDPOINT_FILE=${MYGRAMDB_ENDPOINT_FILE:-/tmp/mygramdb-endpoint}

endpoint="tcp 127.0.0.1 11016"
if [ -e "$MYGRAMDB_ENDPOINT_FILE" ]; then
    endpoint=$(cat "$MYGRAMDB_ENDPOINT_FILE")
fi

malformed() {
    echo "healthcheck: $MYGRAMDB_ENDPOINT_FILE does not name an endpoint: '$endpoint'" >&2
    exit 1
}

case "$endpoint" in
    "unix "?*)
        set -- -s "${endpoint#unix }"
        ;;
    "tcp "?*" "?*)
        address=${endpoint#tcp }
        host=${address%% *}
        port=${address#* }
        case "$port" in
            *[!0-9]*) malformed ;;
        esac
        set -- -h "$host" -p "$port"
        ;;
    *)
        malformed
        ;;
esac

if ! reply=$("$MYGRAM_CLI" "$@" INFO 2>&1); then
    echo "healthcheck: no answer on $endpoint: $reply" >&2
    exit 1
fi
