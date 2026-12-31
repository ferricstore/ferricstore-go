#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

ferricstore_bin="$(./scripts/ensure-ferricstore2.sh)"
work_dir="$(mktemp -d)"
ready_log="${work_dir}/ready.log"
pids=()
logs=("${work_dir}/node1.log" "${work_dir}/node2.log" "${work_dir}/node3.log")
nodes=("ferricstore2-1" "ferricstore2-2" "ferricstore2-3")

for cmd in python3; do
  command -v "$cmd" >/dev/null 2>&1 || {
    echo "$cmd is required" >&2
    exit 1
  }
done

read -r port1 port2 port3 peer1 peer2 peer3 < <(python3 - <<'PY'
import socket
sockets = []
for _ in range(6):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sockets.append(sock)
print(*(sock.getsockname()[1] for sock in sockets))
for sock in sockets:
    sock.close()
PY
)
ports=("$port1" "$port2" "$port3")
peer_ports=("$peer1" "$peer2" "$peer3")
cluster_nodes="127.0.0.1:${port1}:${peer1},127.0.0.1:${port2}:${peer2},127.0.0.1:${port3}:${peer3}"

cleanup() {
  local status=$?
  if [[ "$status" != 0 ]]; then
    for log_file in "${logs[@]}"; do
      if [[ -f "$log_file" ]]; then
        echo "=== ${log_file} ===" >&2
        tail -n 200 "$log_file" >&2 || true
      fi
    done
  fi
  for pid in "${pids[@]}"; do
    kill -CONT "$pid" >/dev/null 2>&1 || true
    kill -TERM "$pid" >/dev/null 2>&1 || true
  done
  for pid in "${pids[@]}"; do
    for _ in $(seq 1 30); do
      if ! kill -0 "$pid" >/dev/null 2>&1; then
        break
      fi
      sleep 0.1
    done
    kill -KILL "$pid" >/dev/null 2>&1 || true
    wait "$pid" >/dev/null 2>&1 || true
  done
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

for index in 0 1 2; do
  node_id=$((index + 1))
  env -u FERRICSTORE_BINARY "$ferricstore_bin" \
    --data-dir "${work_dir}/node${node_id}" \
    --discovery static \
    --cluster-nodes "$cluster_nodes" \
    --node-id "$node_id" \
    --host 127.0.0.1 \
    --port "${ports[$index]}" \
    --peer-port "${peer_ports[$index]}" \
    --advertise-host 127.0.0.1 \
    --shards 4 \
    --protected-mode false >"${logs[$index]}" 2>&1 &
  pids+=("$!")
done

for index in 0 1 2; do
  ready=0
  for _ in $(seq 1 150); do
    if ! kill -0 "${pids[$index]}" >/dev/null 2>&1; then
      echo "cluster node ${nodes[$index]} exited before becoming ready" >&2
      exit 1
    fi
    if grep -q "READY port=" "${logs[$index]}" 2>/dev/null; then
      ready=1
      break
    fi
    sleep 0.1
  done
  if [[ "$ready" != 1 ]]; then
    echo "cluster node ${nodes[$index]} did not print READY" >&2
    exit 1
  fi
done

export FERRICSTORE_CLUSTER_URLS="ferric://127.0.0.1:${ports[0]},ferric://127.0.0.1:${ports[1]},ferric://127.0.0.1:${ports[2]}"
export FERRICSTORE_CLUSTER_NODES="${nodes[0]},${nodes[1]},${nodes[2]}"
export FERRICSTORE_CLUSTER_NODE_PIDS="${nodes[0]}=${pids[0]},${nodes[1]}=${pids[1]},${nodes[2]}=${pids[2]}"
export FERRICSTORE_CLUSTER_READY=1

ready=0
for _ in $(seq 1 60); do
  if run_go_test -tags=integration -run '^TestIntegrationClusterReady$' -timeout 15s . >"$ready_log" 2>&1; then
    ready=1
    break
  fi
  sleep 0.5
done
if [[ "$ready" != 1 ]]; then
  cat "$ready_log" >&2
  exit 1
fi
unset FERRICSTORE_CLUSTER_READY

export FERRICSTORE_CLUSTER_TEST=1
run_go_test -tags=integration -run '^TestIntegrationClusterTemporaryLoginsAndSelfRenewal$' -timeout 120s .
run_go_test -tags=integration -run '^TestIntegrationClusterV0218FollowerRouting$' -timeout 120s .
run_go_test -tags=integration -run '^TestIntegrationClusterTopologyRoutingAndFailover$' -timeout 120s .
