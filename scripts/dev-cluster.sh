#!/usr/bin/env bash
# Start, demo and stop a local distgvx cluster with no root.
#
#   ./scripts/dev-cluster.sh up
#   ./scripts/dev-cluster.sh demo
#   ./scripts/dev-cluster.sh down
#
# Environment:
#   DISTGVX_BACKEND   gvx backend: auto (default), systrap, kvm, or "host"
#   DISTGVX_PORT      coordinator port (default 7777)
#   DISTGVX_TOKEN     cluster token (default devtoken)
#   DISTGVX_BIN       binary to use (default: build one into .devcluster/)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
state="$root/.devcluster"
port=${DISTGVX_PORT:-7777}
token=${DISTGVX_TOKEN:-devtoken}
backend=${DISTGVX_BACKEND:-auto}
coord="http://127.0.0.1:$port"

bin=${DISTGVX_BIN:-$state/distgvx}
export DISTGVX_TOKEN="$token"

if [[ -z ${DISTGVX_BIN:-} ]]; then
  mkdir -p "$state"
  (cd "$root" && go build -o "$bin" ./cmd/distgvx)
fi

up() {
  mkdir -p "$state"/{n1,n2}
  "$bin" serve -listen "127.0.0.1:$port" -token "$token" >"$state/coordinator.log" 2>&1 &
  echo $! >"$state/coordinator.pid"
  for _ in $(seq 1 50); do
    if curl -fsS "$coord/healthz" >/dev/null 2>&1; then break; fi
    sleep 0.1
  done
  if ! curl -fsS "$coord/healthz" >/dev/null 2>&1; then
    echo "coordinator did not start; see $state/coordinator.log" >&2
    return 1
  fi

  local shares=(-default-shares=false)
  if [[ -d /nix ]]; then shares+=("/nix:ro"); fi
  # A read-write share needs a writable host directory for gvx metadata.
  mkdir -p "$state/share"
  shares+=("$state/share:rw")

  for name in n1 n2; do
    # Each sandbox needs its own hostfs metadata directory.
    mkdir -p "$state/meta-$name"
    "$bin" node -coordinator "$coord" -token "$token" -name "$name" \
      -backend "$backend" -state-dir "$state/$name" -meta-dir "$state/meta-$name" \
      "${shares[@]}" >"$state/$name.log" 2>&1 &
    echo $! >"$state/$name.pid"
  done
  sleep 2
  "$bin" nodes -coordinator "$coord" || { echo "nodes did not register; see $state/*.log" >&2; return 1; }
}

down() {
  for f in "$state"/*.pid; do
    [[ -e $f ]] || continue
    pid=$(cat "$f")
    kill "$pid" 2>/dev/null || true
    rm -f "$f"
  done
  echo "stopped"
}

demo() {
  "$bin" run -coordinator "$coord" -- /bin/sh -c 'echo "hello from cluster pid $DISTGVX_PID on node $DISTGVX_NODE"'
  "$bin" run -coordinator "$coord" -- /bin/sh -c 'echo "stderr line" >&2; exit 3' || echo "exit code was $?"
  "$bin" ps -coordinator "$coord"
  "$bin" nodes -coordinator "$coord"
  "$bin" cluster -coordinator "$coord"
}

case ${1:-} in
  up) up ;;
  down) down ;;
  demo) demo ;;
  status)
    "$bin" ps -coordinator "$coord"
    "$bin" nodes -coordinator "$coord"
    ;;
  *)
    echo "usage: $0 {up|demo|status|down}" >&2
    exit 2
    ;;
esac
