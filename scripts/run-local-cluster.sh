#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${KVRAFT_BIN:-$ROOT/target/release/kvraft}"
DATA="${KVRAFT_DATA_DIR:-$ROOT/data/local-cluster}"
PIDFILE="$DATA/pids"

usage() {
  echo "Usage: $0 start|stop|status"
}

is_cluster_pid() {
  local pid="$1"
  local command
  command="$(ps -p "$pid" -o command= 2>/dev/null || true)"
  [[ "$command" == *"${BIN##*/} node --id "* ]] || return 1
  [[ "$command" == *"$DATA/node-1"* || "$command" == *"$DATA/node-2"* || "$command" == *"$DATA/node-3"* ]]
}

alive_pids() {
  if [[ -f "$PIDFILE" ]]; then
    while read -r pid; do
      [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null && is_cluster_pid "$pid" && echo "$pid"
    done < "$PIDFILE"
  fi
  return 0
}

wait_for_node() {
  local node="$1" pid="$2"
  local address="127.0.0.1:$((7100 + node))" response
  for _ in {1..50}; do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 1
    fi
    # The startup line is written after both listeners have bound. A node
    # from another cluster cannot satisfy this check by answering a ping.
    if grep -q "^started node=$node " "$DATA/node-$node.log" \
      && is_cluster_pid "$pid" \
      && response=$("$BIN" ping "$address" 2>/dev/null) \
      && [[ "$response" == "node=$node "* ]]; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

case "${1:-}" in
  start)
    if [[ ! -x "$BIN" ]]; then
      echo "Binary not found: $BIN" >&2
      echo "Build it with: cargo build --release" >&2
      exit 1
    fi
    if [[ -n "$(alive_pids)" ]]; then
      echo "Cluster processes already appear to be running:"
      alive_pids
      exit 1
    fi
    mkdir -p "$DATA"
    : > "$PIDFILE"
    peer_port_base=7100
    if [[ "${KVRAFT_SPLIT_PEER_LISTENERS:-0}" == 1 ]]; then
      peer_port_base=7200
    fi
    pids=()
    for node in 1 2 3; do
      peer_map=""
      for peer in 1 2 3; do
        if [[ "$peer" != "$node" ]]; then
          peer_map="${peer_map}${peer_map:+,}$peer=127.0.0.1:$((peer_port_base + peer))"
        fi
      done
      args=(node --id "$node" --listen "127.0.0.1:$((7100 + node))"
        --data-dir "$DATA/node-$node" --peers "$peer_map")
      if [[ "$peer_port_base" == 7200 ]]; then
        args+=(--peer-listen "127.0.0.1:$((peer_port_base + node))")
      fi
      : > "$DATA/node-$node.log"
      "$BIN" "${args[@]}" > "$DATA/node-$node.log" 2>&1 &
      pids[$node]=$!
      printf '%s\n' "${pids[$node]}" >> "$PIDFILE"
    done
    for node in 1 2 3; do
      if ! wait_for_node "$node" "${pids[$node]}"; then
        echo "Node $node did not start. Check $DATA/node-$node.log" >&2
        "$0" stop || true
        exit 1
      fi
    done
    echo "Started local cluster; all nodes respond to ping. Logs: $DATA/node-*.log"
    ;;
  stop)
    if [[ -f "$PIDFILE" ]]; then
      while read -r pid; do
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null && is_cluster_pid "$pid"; then
          kill "$pid" 2>/dev/null || true
        fi
      done < "$PIDFILE"
      for _ in {1..50}; do
        remaining="$(alive_pids)"
        [[ -z "$remaining" ]] && break
        sleep 0.1
      done
      remaining="$(alive_pids)"
      if [[ -n "$remaining" ]]; then
        while read -r pid; do
          [[ -n "$pid" ]] && is_cluster_pid "$pid" && kill -KILL "$pid" 2>/dev/null || true
        done <<< "$remaining"
      fi
      rm -f "$PIDFILE"
    fi
    echo "Stopped local cluster processes."
    ;;
  status)
    pids="$(alive_pids)"
    if [[ -z "$pids" ]]; then
      echo "No cluster processes are running."
    else
      echo "Cluster process IDs:"
      echo "$pids"
      for address in 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103; do
        echo "node $address:"
        "$BIN" ping "$address" || true
      done
    fi
    ;;
  *)
    usage
    exit 2
    ;;
esac
