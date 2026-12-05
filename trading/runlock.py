#!/usr/bin/env python3
"""Run lock for 饺子's trading runs (added 2026-11-14 21:10, Tsuru approved).
Usage:
  python3 runlock.py acquire <run_name>   -> prints OK <token> | BUSY <holder json>
  python3 runlock.py release <token>      -> releases if token matches; prints pending wakes JSON
  python3 runlock.py defer '<json>'       -> queue a wake summary for the lock holder
A lock older than 20 min is stale and taken over. Atomic via O_EXCL on a temp + rename guard."""
import json, os, sys, time, uuid, fcntl
from datetime import datetime, timezone, timedelta
D = os.path.dirname(os.path.abspath(__file__))
LOCK = os.path.join(D, "run.lock"); PEND = os.path.join(D, "pending_wakes.json"); GUARD = os.path.join(D, ".runlock.guard")
STALE = 20 * 60
TZ = timezone(timedelta(hours=8))
def now(): return datetime.now(TZ).isoformat(timespec="seconds")
def guarded(fn):
    with open(GUARD, "a+") as g:
        fcntl.flock(g, fcntl.LOCK_EX)
        try: return fn()
        finally: fcntl.flock(g, fcntl.LOCK_UN)
def read(p, d):
    try: return json.load(open(p))
    except Exception: return d
def acquire(name):
    def f():
        cur = read(LOCK, None)
        if cur and time.time() - cur.get("epoch", 0) < STALE:
            return "BUSY " + json.dumps(cur, ensure_ascii=False)
        tok = uuid.uuid4().hex[:12]
        json.dump({"token": tok, "run": name, "since": now(), "epoch": time.time(), "took_over_stale": bool(cur)}, open(LOCK, "w"), ensure_ascii=False)
        pend = read(PEND, [])
        return "OK " + tok + (("\nPENDING " + json.dumps(pend, ensure_ascii=False)) if pend else "")
    return guarded(f)
def release(tok):
    def f():
        cur = read(LOCK, None)
        if cur and cur.get("token") == tok: os.remove(LOCK)
        pend = read(PEND, [])
        if pend: os.remove(PEND)
        return json.dumps({"released": bool(cur and cur.get("token") == tok), "pending_wakes": pend}, ensure_ascii=False)
    return guarded(f)
def defer(s):
    def f():
        pend = read(PEND, []); pend.append({"ts": now(), "wake": s}); json.dump(pend, open(PEND, "w"), ensure_ascii=False)
        return "DEFERRED"
    return guarded(f)
if __name__ == "__main__":
    a = sys.argv[1:]
    print({"acquire": acquire, "release": release, "defer": defer}[a[0]](a[1] if len(a) > 1 else "run"))
