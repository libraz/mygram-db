#!/bin/bash
# Shared MygramDB config selection for the e2e entry-point scripts.
# Source this file, then call
#   e2e_api_port_config <name> <base-config> <supplied-config> <tcp-port> <http-port>
# and use the path it prints as MYGRAMDB_CONFIG.
#
# The server takes its API ports only from the config file, while the database
# port reaches it through MYGRAM_MYSQL_PORT. So:
#   - a supplied config is used as is; its api ports must match the requested ones
#   - an empty port means the base config's own
#   - when both ports equal the base config's, the base config is used
#   - otherwise a copy of the base config with only api.tcp.port and
#     api.http.port replaced is written to ${TMPDIR:-/tmp}/mygramdb-e2e-<name>.yaml

# Print the api.<transport>.port value declared in a config.
_e2e_api_port() {
    awk -v want="$2:" '
        /^[^ #]/ { section = $1; transport = "" }
        section == "api:" && /^  [a-z]+:$/ { transport = $1 }
        section == "api:" && transport == want && /^    port:/ { print $2; exit }
    ' "$1"
}

e2e_api_port_config() {
    local name="$1" base="$2" supplied="$3" tcp_port="$4" http_port="$5"
    if [[ -n "$supplied" ]]; then
        echo "$supplied"
        return
    fi
    local base_tcp base_http
    base_tcp=$(_e2e_api_port "$base" tcp)
    base_http=$(_e2e_api_port "$base" http)
    tcp_port="${tcp_port:-$base_tcp}"
    http_port="${http_port:-$base_http}"
    if [[ "$tcp_port" == "$base_tcp" && "$http_port" == "$base_http" ]]; then
        echo "$base"
        return
    fi
    local derived="${TMPDIR:-/tmp}/mygramdb-e2e-${name}.yaml"
    awk -v tcp="$tcp_port" -v http="$http_port" '
        /^[^ #]/ { section = $1; transport = "" }
        section == "api:" && /^  [a-z]+:$/ { transport = $1 }
        section == "api:" && /^    port:/ {
            if (transport == "tcp:") { print "    port: " tcp; next }
            if (transport == "http:") { print "    port: " http; next }
        }
        { print }
    ' "$base" > "$derived"
    echo "$derived"
}
