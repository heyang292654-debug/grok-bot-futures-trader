#!/bin/bash
# Start the Binance egress SSH tunnel if it is not already running.
# Fully detached under supervise.sh, same pattern as the watcher.
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
PORT=18080
cd "$DIR"

if [[ -f "$DIR/tunnel.pid" ]]; then
  pid=$(tr -d '[:space:]' < "$DIR/tunnel.pid" || true)
  if [[ -n "${pid:-}" ]] && kill -0 "$pid" 2>/dev/null; then
    if ss -lnt 2>/dev/null | grep -q "127.0.0.1:${PORT} "; then
      echo "already running pid=$pid port=$PORT"
      exit 0
    fi
  fi
fi

if ss -lnt 2>/dev/null | grep -q "127.0.0.1:${PORT} "; then
  # A listener exists but our supervisor is not the recorded pid.
  echo "port $PORT already listening; not starting a second tunnel" >&2
  exit 1
fi

setsid -f bash -c 'exec >>"$0/tunnel.out" 2>&1 < /dev/null; exec bash "$0/supervise.sh"' "$DIR"

for _ in $(seq 1 30); do
  if [[ -f "$DIR/tunnel.pid" ]]; then
    pid=$(tr -d '[:space:]' < "$DIR/tunnel.pid" || true)
    if [[ -n "${pid:-}" ]] && kill -0 "$pid" 2>/dev/null; then
      if ss -lnt 2>/dev/null | grep -q "127.0.0.1:${PORT} "; then
        echo "started pid=$pid port=$PORT"
        exit 0
      fi
    fi
  fi
  sleep 0.2
done
echo "failed to start tunnel; see $DIR/tunnel.out" >&2
exit 1
