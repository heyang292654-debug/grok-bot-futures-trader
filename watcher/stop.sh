#!/bin/bash
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"

kill_pid() {
  local pid=$1
  kill "$pid" 2>/dev/null || true
  # If this pid is a session/group leader (supervise.sh via setsid), stop the group too.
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

if [[ ! -f "$DIR/watcher.pid" ]]; then
  echo "no pid file"
else
  pid=$(tr -d '[:space:]' < "$DIR/watcher.pid" || true)
  if [[ -z "${pid:-}" ]]; then
    echo "empty pid file"
  elif ! kill -0 "$pid" 2>/dev/null; then
    echo "not running (stale pid $pid)"
  else
    kill_pid "$pid"
    echo "stopped $pid"
  fi
  rm -f "$DIR/watcher.pid"
fi

# Reap a leftover --loop that still holds the lock.
if [[ -f "$DIR/watcher.lock" ]] && command -v fuser >/dev/null 2>&1; then
  # fuser prints pids on stdout, filename on stderr
  leftover=$(fuser "$DIR/watcher.lock" 2>/dev/null || true)
  for p in $leftover; do
    if [[ "$p" =~ ^[0-9]+$ ]] && kill -0 "$p" 2>/dev/null; then
      echo "stopping leftover lock holder $p"
      kill_pid "$p"
    fi
  done
fi
exit 0
