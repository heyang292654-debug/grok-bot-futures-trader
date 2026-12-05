#!/usr/bin/env python3
"""CLI: fetch a public Binance URL through the operator VPS tunnel (fail-closed).

  python3 binance_egress/bnget.py 'https://fapi.binance.com/fapi/v1/time' [-o out.json]

Run from the repository root. Exit 0 on HTTP 200; 3 if the tunnel is down
(egress_down, no direct fallback); 4 on HTTP error (status on stderr).
Body goes to stdout or the -o file.
"""
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
from binance_egress.public import get  # noqa: E402


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return 0
    url, out = argv[0], None
    if len(argv) >= 3 and argv[1] == "-o":
        out = argv[2]
    status, body = get(url, timeout=30)
    if status == 0:
        sys.stderr.write(body.decode("utf-8", "replace") + "\n")
        return 3
    if out:
        open(out, "wb").write(body)
    else:
        sys.stdout.buffer.write(body)
    if status != 200:
        sys.stderr.write(f"HTTP {status}\n")
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
