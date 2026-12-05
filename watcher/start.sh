#!/bin/bash
# Start the 5-minute watcher loop if it is not already running.
# Fully detached (new session) under supervise.sh, which restarts on crash.
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
export PYTHONPATH="${PYTHONPATH:-$(cd "$DIR/.." && pwd)}"
cd "$DIR"
if [[ -x "$DIR/../binance_egress/start.sh" ]]; then
  bash "$DIR/../binance_egress/start.sh" || echo "warning: binance egress tunnel failed to start" >&2
fi
if [[ -f "$DIR/watcher.pid" ]]; then
  pid=$(tr -d '[:space:]' < "$DIR/watcher.pid" || true)
  if [[ -n "${pid:-}" ]] && kill -0 "$pid" 2>/dev/null; then
    echo "already running pid=$pid"
    exit 0
  fi
fi
# Also detect a loop held by the lock.
if [[ -f "$DIR/watcher.lock" ]] && command -v fuser >/dev/null 2>&1; then
  if fuser "$DIR/watcher.lock" >/dev/null 2>&1; then
    echo "lock is held; not starting a second loop"
    exit 1
  fi
fi

# New session, stdin from /dev/null, stdout/stderr appended to watcher.out.
# supervise.sh writes watcher.pid after it starts.
setsid -f bash -c 'exec >>"$0/watcher.out" 2>&1 < /dev/null; exec bash "$0/supervise.sh"' "$DIR"

for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
  if [[ -f "$DIR/watcher.pid" ]]; then
    pid=$(tr -d '[:space:]' < "$DIR/watcher.pid" || true)
    if [[ -n "${pid:-}" ]] && kill -0 "$pid" 2>/dev/null; then
      echo "started pid=$pid"
      exit 0
    fi
  fi
  sleep 0.1
done
echo "failed to start; see $DIR/watcher.out" >&2
exit 1
