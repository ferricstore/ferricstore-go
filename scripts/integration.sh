#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

ferricstore_bin="$(./scripts/ensure-ferricstore2.sh)"
export PATH="$(dirname "$ferricstore_bin"):$PATH"

work_dir="$(mktemp -d)"
server_log="${work_dir}/server.log"
ready_log="${work_dir}/ready.log"
server_pid=""

cleanup() {
  local status=$?
  if [[ "$status" != 0 && -f "$server_log" ]]; then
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
  rm -rf "$work_dir"
}
trap cleanup EXIT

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

env -u FERRICSTORE_BINARY "$ferricstore_bin" \
  --data-dir "${work_dir}/data" \
  --host 127.0.0.1 \
  --port 0 \
  --protected-mode false \
  --client-clock true >"$server_log" 2>&1 &
server_pid=$!

host_port=""
for _ in $(seq 1 150); do
  if ! kill -0 "$server_pid" >/dev/null 2>&1; then
    echo "ferricstore2 exited before becoming ready" >&2
    exit 1
  fi
  host_port="$(sed -n 's/.*READY port=\([0-9][0-9]*\).*/\1/p' "$server_log" 2>/dev/null | head -n 1 || true)"
  if [[ -n "$host_port" ]]; then
    break
  fi
  sleep 0.1
done
if [[ -z "$host_port" ]]; then
  echo "failed to resolve ferricstore2 native port" >&2
  exit 1
fi

export FERRICSTORE_ADDR="127.0.0.1:${host_port}"

ready=0
for _ in $(seq 1 30); do
  if run_go_test -tags=integration -run '^TestIntegrationFlowQueryPlannerReady$' . >"$ready_log" 2>&1; then
    ready=1
    break
  fi
  sleep 0.5
done
if [[ "$ready" != 1 ]]; then
  cat "$ready_log" >&2
  exit 1
fi

flow_ready=0
for _ in $(seq 1 30); do
  if run_go_test -tags=integration -run '^TestIntegrationFlowRoundTrip$' . >"$ready_log" 2>&1; then
    flow_ready=1
    break
  fi
  sleep 0.5
done
if [[ "$flow_ready" != 1 ]]; then
  cat "$ready_log" >&2
  exit 1
fi

export FERRICSTORE_STRICT_COMMAND_COVERAGE=1
run_go_test -tags=integration ./...
