#!/bin/bash
# Restart watcher.py --loop if it crashes. A clean stop does not restart.
set -u
DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"
export PYTHONPATH="${PYTHONPATH:-$(cd "$DIR/.." && pwd)}"
export WATCHER_SUPERVISED=1

echo $$ > "$DIR/watcher.pid"

child=""
cleaning=0
cleanup() {
  if [[ "$cleaning" -eq 1 ]]; then
    return
  fi
  cleaning=1
  if [[ -n "${child:-}" ]] && kill -0 "$child" 2>/dev/null; then
    kill "$child" 2>/dev/null || true
    for _ in 1 2 3 4 5 6 7 8; do
      kill -0 "$child" 2>/dev/null || break
      sleep 1
    done
    kill -9 "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  fi
  echo "$(date '+%Y-%m-%dT%H:%M:%S%z') supervisor exit pid=$$"
  exit 0
}
trap cleanup TERM INT HUP

echo "$(date '+%Y-%m-%dT%H:%M:%S%z') supervisor start pid=$$"

while true; do
  python3 "$DIR/watcher.py" --loop &
  child=$!
  echo "$(date '+%Y-%m-%dT%H:%M:%S%z') watcher spawned pid=$child"
  set +e
  wait "$child"
  code=$?
  set -e
  child=""
  # 0 = clean stop (SIGTERM/SIGINT handled). 2 = another loop holds the lock.
  # 130/143 = SIGINT/SIGTERM if the handler did not run.
  if [[ "$code" -eq 0 || "$code" -eq 2 || "$code" -eq 130 || "$code" -eq 143 ]]; then
    echo "$(date '+%Y-%m-%dT%H:%M:%S%z') watcher exited code=$code, supervisor stopping"
    exit 0
  fi
  echo "$(date '+%Y-%m-%dT%H:%M:%S%z') watcher exited code=$code, restarting in 5s"
  sleep 5
done
