#!/bin/bash
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
kill_pid() {
  local pid=$1
  kill "$pid" 2>/dev/null || true
  kill -- "-$pid" 2>/dev/null || true
  for _ in 1 2 3 4 5 6 7 8; do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  kill -9 "$pid" 2>/dev/null || true
  kill -9 -- "-$pid" 2>/dev/null || true
  return 0
}

if [[ ! -f "$DIR/tunnel.pid" ]]; then
  echo "no pid file"
else
  pid=$(tr -d '[:space:]' < "$DIR/tunnel.pid" || true)
  if [[ -z "${pid:-}" ]]; then
    echo "empty pid file"
  elif ! kill -0 "$pid" 2>/dev/null; then
    echo "not running (stale pid $pid)"
  else
    kill_pid "$pid"
    echo "stopped $pid"
  fi
  rm -f "$DIR/tunnel.pid"
fi
exit 0
