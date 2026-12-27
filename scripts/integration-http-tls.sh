#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

ferricstore_bin="$(./scripts/ensure-ferricstore2.sh)"
work_dir="$(mktemp -d /tmp/ferricstore-go-http-integration.XXXXXX)"
tls_dir="${work_dir}/tls"
data_dir="${work_dir}/data"
server_log="${work_dir}/server.log"
server_pid=""
username="sdk-http"
password="sdk-http-secret"
denied_username="sdk-http-denied"
denied_password="sdk-http-denied-secret"
sdk_http2="${FERRICSTORE_TEST_HTTP2:-false}"

cleanup() {
  local status=$?
  if [[ "$status" -ne 0 && -f "$server_log" ]]; then
    tail -n 200 "$server_log" >&2 || true
  fi
  if [[ -n "$server_pid" ]]; then
    kill -TERM "$server_pid" >/dev/null 2>&1 || true
    for _ in $(seq 1 30); do
      if ! kill -0 "$server_pid" >/dev/null 2>&1; then
        break
      fi
      sleep 0.1
    done
    kill -KILL "$server_pid" >/dev/null 2>&1 || true
    wait "$server_pid" >/dev/null 2>&1 || true
  fi
  case "$work_dir" in
    /tmp/ferricstore-go-http-integration.*) rm -rf "$work_dir" ;;
  esac
}
trap cleanup EXIT

for command in openssl curl grep python3; do
  command -v "$command" >/dev/null || {
    echo "$command is required" >&2
    exit 1
  }
done

run_go_test() {
  if command -v go >/dev/null 2>&1; then
    go test "$@"
  elif command -v mise >/dev/null 2>&1; then
    mise exec -- go test "$@"
  else
    echo "go is not available" >&2
    return 127
  fi
}

mkdir -p "$tls_dir" "$data_dir"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=FerricStore SDK Test CA" -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.pem" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout "$tls_dir/server.key" -out "$tls_dir/server.csr" >/dev/null 2>&1
printf '%s\n' "subjectAltName=DNS:localhost,IP:127.0.0.1" "extendedKeyUsage=serverAuth" >"$tls_dir/extensions.cnf"
openssl x509 -req -in "$tls_dir/server.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca.key" -CAcreateserial -days 1 -out "$tls_dir/server.pem" -extfile "$tls_dir/extensions.cnf" >/dev/null 2>&1
chmod 700 "$tls_dir"
chmod 600 "$tls_dir/ca.key" "$tls_dir/server.key"
chmod 644 "$tls_dir/ca.pem" "$tls_dir/server.pem"
rm -f "$tls_dir/ca.key" "$tls_dir/ca.srl" "$tls_dir/server.csr" "$tls_dir/extensions.cnf"

read -r native_port port < <(python3 - <<'PY'
import socket
sockets = []
for _ in range(2):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sockets.append(sock)
print(*(sock.getsockname()[1] for sock in sockets))
for sock in sockets:
    sock.close()
PY
)

env -u FERRICSTORE_BINARY "$ferricstore_bin" \
  --data-dir "$data_dir" \
  --host 127.0.0.1 \
  --port "$native_port" \
  --protected-mode false \
  --client-clock true \
  --http-enabled true \
  --http-bind 127.0.0.1 \
  --http-port "$port" \
  --http-tls-enabled true \
  --http-tls-cert-file "$tls_dir/server.pem" \
  --http-tls-key-file "$tls_dir/server.key" \
  --http-max-body-bytes 4194304 >"$server_log" 2>&1 &
server_pid=$!

ready=false
for _ in $(seq 1 120); do
  if ! kill -0 "$server_pid" >/dev/null 2>&1; then
    echo "ferricstore2 exited before HTTPS listener became ready" >&2
    exit 1
  fi
  if curl --silent --show-error --cacert "$tls_dir/ca.pem" "https://127.0.0.1:$port/health" >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 0.2
done
[ "$ready" = true ] || {
  echo "ferricstore2 HTTPS listener did not become ready" >&2
  exit 1
}

curl --silent --show-error --fail --cacert "$tls_dir/ca.pem" -u default: \
  "https://127.0.0.1:$port/v1/commands" \
  -H 'content-type: application/json' \
  -d "{\"commands\":[[\"ACL\",\"SETUSER\",\"${username}\",\"on\",\">${password}\",\"+@all\",\"~*\"],[\"ACL\",\"SETUSER\",\"${denied_username}\",\"on\",\">${denied_password}\",\"-@all\",\"+ping\",\"~*\"]]}" >/dev/null

body='{"commands":[["PING"]]}'
unauthenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[ "$unauthenticated" = 401 ] || {
  echo "unauthenticated HTTP request returned $unauthenticated, expected 401" >&2
  exit 1
}
denied_response="$(curl --silent --show-error --cacert "$tls_dir/ca.pem" --user "$denied_username:$denied_password" -H 'content-type: application/json' --data '{"commands":[["FLOW.CREATE","sdk:http:acl","TYPE","sdk-http-acl"]]}' "https://127.0.0.1:$port/v1/commands")"
printf '%s' "$denied_response" | grep -Eq '"status"[[:space:]]*:[[:space:]]*"error"' || {
  echo "ACL authorization probe unexpectedly allowed FLOW.CREATE" >&2
  exit 1
}
printf '%s' "$denied_response" | grep -Eq '"code"[[:space:]]*:[[:space:]]*"noperm"' || {
  echo "ACL authorization probe did not return noperm: $denied_response" >&2
  exit 1
}
authenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" --user "$username:$password" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[ "$authenticated" = 200 ] || {
  echo "authenticated HTTP request returned $authenticated, expected 200" >&2
  exit 1
}

FERRICSTORE_URL="https://127.0.0.1:$port" \
  FERRICSTORE_USERNAME="$username" \
  FERRICSTORE_PASSWORD="$password" \
  FERRICSTORE_CA_FILE="$tls_dir/ca.pem" \
  FERRICSTORE_HTTP2="$sdk_http2" \
  FERRICSTORE_STRICT_COMMAND_COVERAGE=1 \
  run_go_test -tags integration ./...
