#!/bin/bash
# Restart the SSH local forward if it drops. Independent of watcher/supervise.sh.
set -u
DIR="$(cd "$(dirname "$0")" && pwd)"
KEY="${SSH_KEY:?set SSH_KEY to your VPS private key path}"
KNOWN="${SSH_KNOWN_HOSTS:-$HOME/.ssh/known_hosts}"
VPS_USER="${VPS_USER:?set VPS_USER}"
VPS_HOST="${VPS_HOST:?set VPS_HOST}"
VPS_SSH_PORT="${VPS_SSH_PORT:-22}"
LOCAL_PORT=18080

cd "$DIR" || exit 1
echo $$ > "$DIR/tunnel.pid"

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
  echo "$(date '+%Y-%m-%dT%H:%M:%S%z') tunnel supervisor exit pid=$$"
  exit 0
}
trap cleanup TERM INT HUP

echo "$(date '+%Y-%m-%dT%H:%M:%S%z') tunnel supervisor start pid=$$"

if [[ ! -f "$KEY" ]]; then
  echo "missing SSH key at $KEY" >&2
  exit 1
fi

while true; do
  ssh -N \
    -i "$KEY" \
    -p "$VPS_SSH_PORT" \
    -o BatchMode=yes \
    -o IdentitiesOnly=yes \
    -o ExitOnForwardFailure=yes \
    -o ServerAliveInterval=15 \
    -o ServerAliveCountMax=3 \
    -o TCPKeepAlive=yes \
    -o StrictHostKeyChecking=yes \
    -o UserKnownHostsFile="$KNOWN" \
    -L 127.0.0.1:${LOCAL_PORT}:127.0.0.1:${LOCAL_PORT} \
    "${VPS_USER}@${VPS_HOST}" &
  child=$!
  echo "$(date '+%Y-%m-%dT%H:%M:%S%z') ssh spawned pid=$child"
  set +e
  wait "$child"
  code=$?
  set -e
  child=""
  if [[ "$cleaning" -eq 1 ]]; then
    exit 0
  fi
  echo "$(date '+%Y-%m-%dT%H:%M:%S%z') ssh exited code=$code, retrying in 5s"
  sleep 5
done
