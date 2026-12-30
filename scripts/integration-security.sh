#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

ferricstore_bin="$(./scripts/ensure-ferricstore2.sh)"
suffix="$$-$RANDOM"
work_dir="$(mktemp -d "$PWD/.ferricstore-security.XXXXXX")"
cert_dir="${work_dir}/certs"
data_dir="${work_dir}/data"
bootstrap_log="${work_dir}/bootstrap.log"
server_log="${work_dir}/server.log"
ready_log="${work_dir}/ready.log"
bootstrap_pid=""
server_pid=""

stop_process() {
  local pid="$1"
  if [[ -z "$pid" ]]; then
    return 0
  fi
  kill -TERM "$pid" >/dev/null 2>&1 || true
  for _ in $(seq 1 50); do
    if ! kill -0 "$pid" >/dev/null 2>&1; then
      break
    fi
    sleep 0.1
  done
  kill -KILL "$pid" >/dev/null 2>&1 || true
  wait "$pid" >/dev/null 2>&1 || true
}

cleanup() {
  local status=$?
  if [[ "$status" != 0 ]]; then
    if [[ -f "$bootstrap_log" ]]; then
      tail -n 200 "$bootstrap_log" >&2 || true
    fi
    if [[ -f "$server_log" ]]; then
      tail -n 200 "$server_log" >&2 || true
    fi
  fi
  stop_process "$bootstrap_pid"
  stop_process "$server_pid"
  rm -rf "$work_dir"
}
trap cleanup EXIT

for cmd in openssl python3; do
  command -v "$cmd" >/dev/null 2>&1 || {
    echo "$cmd is required" >&2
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

wait_for_ready_line() {
  local pid="$1"
  local log_file="$2"
  for _ in $(seq 1 150); do
    if ! kill -0 "$pid" >/dev/null 2>&1; then
      echo "ferricstore2 exited before becoming ready" >&2
      return 1
    fi
    if grep -q "READY port=" "$log_file" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  echo "ferricstore2 did not print READY in time" >&2
  return 1
}

wait_for_test() {
  local pattern="$1"
  for _ in $(seq 1 30); do
    if run_go_test -tags=integration -run "$pattern" . >"$ready_log" 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  cat "$ready_log" >&2
  return 1
}

mkdir -p "$cert_dir" "$data_dir"
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 2 \
  -subj "/CN=FerricStore Go SDK Test CA" \
  -keyout "$cert_dir/ca-key.pem" -out "$cert_dir/ca-cert.pem" >/dev/null 2>&1
openssl req -new -newkey rsa:2048 -nodes -sha256 \
  -subj "/CN=localhost" \
  -keyout "$cert_dir/server-key.pem" -out "$cert_dir/server.csr" >/dev/null 2>&1
openssl x509 -req -sha256 -days 2 \
  -in "$cert_dir/server.csr" -CA "$cert_dir/ca-cert.pem" -CAkey "$cert_dir/ca-key.pem" -CAcreateserial \
  -out "$cert_dir/server-cert.pem" \
  -extfile <(printf '%s\n' 'basicConstraints=CA:FALSE' 'keyUsage=digitalSignature,keyEncipherment' 'extendedKeyUsage=serverAuth' 'subjectAltName=DNS:localhost,IP:127.0.0.1') >/dev/null 2>&1
openssl req -new -newkey rsa:2048 -nodes -sha256 \
  -subj "/CN=ferricstore-go-integration" \
  -keyout "$cert_dir/client-key.pem" -out "$cert_dir/client.csr" >/dev/null 2>&1
openssl x509 -req -sha256 -days 2 \
  -in "$cert_dir/client.csr" -CA "$cert_dir/ca-cert.pem" -CAkey "$cert_dir/ca-key.pem" -CAcreateserial \
  -out "$cert_dir/client-cert.pem" \
  -extfile <(printf '%s\n' 'basicConstraints=CA:FALSE' 'keyUsage=digitalSignature,keyEncipherment' 'extendedKeyUsage=clientAuth') >/dev/null 2>&1
chmod 0700 "$cert_dir"
chmod 0600 "$cert_dir/ca-key.pem" "$cert_dir/client-key.pem" "$cert_dir/server-key.pem"
chmod 0644 "$cert_dir/ca-cert.pem" "$cert_dir/server-cert.pem" "$cert_dir/client-cert.pem"
rm -f "$cert_dir/ca-key.pem" "$cert_dir/ca-cert.srl" "$cert_dir/server.csr" "$cert_dir/client.csr"

env -u FERRICSTORE_BINARY "$ferricstore_bin" \
  --data-dir "$data_dir" \
  --host 127.0.0.1 \
  --port 0 \
  --protected-mode false >"$bootstrap_log" 2>&1 &
bootstrap_pid=$!

wait_for_ready_line "$bootstrap_pid" "$bootstrap_log"
bootstrap_port="$(sed -n 's/.*READY port=\([0-9][0-9]*\).*/\1/p' "$bootstrap_log" | head -n 1)"
if [[ -z "$bootstrap_port" ]]; then
  echo "failed to resolve bootstrap native port" >&2
  exit 1
fi

export FERRICSTORE_ADDR="127.0.0.1:${bootstrap_port}"
export FERRICSTORE_SECURITY_BOOTSTRAP=1
export FERRICSTORE_SECURITY_ADMIN_PASSWORD="sdk-admin-$suffix"
export FERRICSTORE_SECURITY_READER_USER="sdk_reader"
export FERRICSTORE_SECURITY_READER_PASSWORD="sdk-reader-$suffix"
wait_for_test '^TestIntegrationSecurityBootstrap$'
unset FERRICSTORE_SECURITY_BOOTSTRAP

stop_process "$bootstrap_pid"
bootstrap_pid=""

read -r plain_port tls_port < <(python3 - <<'PY'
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
  --port "$plain_port" \
  --protected-mode true \
  --require-tls true \
  --tls-port "$tls_port" \
  --tls-cert-file "$cert_dir/server-cert.pem" \
  --tls-key-file "$cert_dir/server-key.pem" \
  --tls-ca-cert-file "$cert_dir/ca-cert.pem" >"$server_log" 2>&1 &
server_pid=$!

wait_for_ready_line "$server_pid" "$server_log"

export FERRICSTORE_ADDR="127.0.0.1:${plain_port}"
export FERRICSTORE_TLS_ADDR="127.0.0.1:${tls_port}"
export FERRICSTORE_SECURITY_CA_CERT="$cert_dir/ca-cert.pem"
export FERRICSTORE_SECURITY_CLIENT_CERT="$cert_dir/client-cert.pem"
export FERRICSTORE_SECURITY_CLIENT_KEY="$cert_dir/client-key.pem"
export FERRICSTORE_SECURITY_READY=1
wait_for_test '^TestIntegrationSecurityReady$'
unset FERRICSTORE_SECURITY_READY

export FERRICSTORE_SECURITY_TEST=1
run_go_test -tags=integration -run '^TestIntegrationSecurity(AuthenticationAndACL|TLSVerificationAndEnforcement|TemporaryLoginsMTLS)$' .
