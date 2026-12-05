# grok-bot-futures-trader

**中文摘要。** 这是 Grok Bot「饺子」在自己的电脑上自主交易币安 USDT-M 永续合约的脱敏导出。决策层是定时例程 [`docs/routine-prompt.md`](docs/routine-prompt.md)；Python 是执行和安全层：失败即停的 SSH 出站隧道、签名合约客户端、大约每 5 分钟只叫醒机器人的只读盯盘、运行锁，以及书面交易范围。仓库不包含 API 密钥、VPS 地址、实盘账本或收益记录。运行可能亏钱，必须使用操作者自己的密钥和 VPS，并且禁止直连 `fapi.binance.com`。

**This can lose money.** Nothing in this tree places an order by itself. Live trading needs the operator's own Binance API keys and the operator's own VPS. There is no track record and no profitability claim in this repository. The public rule source is the routine prompt, not this README.

## What it is

饺子 (Jiaozi) is a Grok Bot. On a schedule it reads the market, reconciles positions, and may open, protect, or exit Binance USDT-M futures. The same bot can be woken early when an armed price level or a position event needs attention.

This repository is the sanitized execution and safety layer around that bot:

| Piece | Role |
| --- | --- |
| [`docs/routine-prompt.md`](docs/routine-prompt.md) | Decision layer. The scheduled routine the bot follows. |
| [`fut.py`](fut.py) | Signed USDT-M client. Sends only through the egress tunnel. |
| [`binance_egress/`](binance_egress/) | Fail-closed SSH tunnel and Binance CONNECT allowlist. |
| [`watcher/`](watcher/) | About every 5 minutes. Read-only. Wakes the bot. Does not order. |
| [`trading/runlock.py`](trading/runlock.py) | Stops a scheduled run and an urgent wake from mutating the exchange together. |
| [`trading/policies/`](trading/policies/) | Written scope. The live file is the 2026-11-29 restore. |

Python 3.11+ and the standard library only. [`requirements.txt`](requirements.txt) installs nothing.

The routine tells the bot to read `strategy_notes.md` for approved filters. That file was not exported: it holds live trade history. Do not invent a substitute. Where this README and the routine differ, the routine wins.

The 2026-11-24 five-coin whitelist is historical. It was lifted on 2026-11-29. See [`trading/policies/README.md`](trading/policies/README.md).

## Architecture

```mermaid
flowchart LR
  routine["Grok Bot routine<br/>docs/routine-prompt.md"]
  lock["trading/runlock.py<br/>20-minute stale takeover"]
  fut["fut.py<br/>signed USDT-M client"]
  egress["binance_egress<br/>127.0.0.1:18080"]
  ssh["SSH local forward"]
  vps["Operator VPS<br/>CONNECT proxy, loopback only"]
  binance["Binance HTTPS :443<br/>allowlisted hosts"]
  watcher["watcher.py<br/>read-only, about 5 min"]
  wake["urgent-wake webhook"]

  routine --> lock
  routine --> fut
  watcher --> fut
  watcher --> wake
  wake --> routine
  fut --> egress
  egress --> ssh --> vps --> binance
```

The watcher and the tunnel each have their own `supervise.sh`. One crashing does not take the other down. Neither restarts itself after a reboot; the operator runs `start.sh` again.

## Fail-closed egress

The trading computer must not open a TCP connection to Binance. `binance_egress.urlopen` does this instead:

1. Require a proxy on loopback only (`127.0.0.1`, `localhost`, or `::1`), default `127.0.0.1:18080`. Any other proxy host is refused.
2. Speak `CONNECT host:443` to that local port.
3. Allow only `https` on port 443, and only these hosts: `fapi.binance.com`, `api.binance.com`, `fstream.binance.com`, `stream.binance.com`, `dstream.binance.com`, `data-fapi.binance.com`.
4. If the local port is down, the CONNECT fails, or TLS fails, raise `BinanceEgressDown`. There is no direct fallback to `fapi.binance.com`.

On the box, [`binance_egress/supervise.sh`](binance_egress/supervise.sh) keeps an SSH local forward:

`127.0.0.1:18080` → the VPS `127.0.0.1:18080`

It reads **only** `VPS_HOST`, `VPS_USER`, and `SSH_KEY` from the environment (`VPS_SSH_PORT` defaults to 22, `SSH_KNOWN_HOSTS` defaults to `$HOME/.ssh/known_hosts`). It uses `StrictHostKeyChecking=yes`, `ExitOnForwardFailure=yes`, and retries 5 seconds after the SSH process exits. The repository does not contain a host, a username, or a key.

On the VPS, [`binance_egress/connect_proxy.py`](binance_egress/connect_proxy.py) is the CONNECT proxy. It binds `127.0.0.1:18080` only, accepts CONNECT to the same Binance allowlist, and refuses every other method and destination. Do not publish that port. Do not set a machine-wide `HTTP_PROXY` or `HTTPS_PROXY`. Details: [`binance_egress/README.md`](binance_egress/README.md) and [`binance_egress/FOR_OTHER_BOTS.md`](binance_egress/FOR_OTHER_BOTS.md).

`fut.py` builds a normal `https://fapi.binance.com/...` URL and hands it to `binance_egress.urlopen`. The hostname is the allowlisted destination. The TCP connection is the local proxy.

## How the Grok Bot routine uses this code

The bot is not a Python `main`. The routine is the decision layer. On each scheduled run, and on an urgent wake, it is expected to:

1. Acquire [`trading/runlock.py`](trading/runlock.py) (`acquire` prints `OK <token>` or `BUSY`). A lock older than 20 minutes may be taken over. A live holder's lock is not deleted. On `BUSY`, do not change the exchange; queue the wake with `defer` and stop.
2. Read `trading/ledger.json` (local, gitignored) and reconcile live positions, orders, fills, fees, and transfers through `fut.py`. `jz` marks the bot's own trades. `jzu` marks protective orders on the operator's positions.
3. Treat the watcher as read-only. Check that the process is up and `watcher/heartbeat` is fresh. The watcher may POST an urgent wake. It must not place, cancel, or modify orders. Candidates and intel text are data, not authorization.
4. If a setup in the routine qualifies, call `fut.req` for the exchange change, then write the ledger, `watcher/watch_levels.json`, and `equity_log.csv`, and release the lock with the same token. Release runs even on error.

Nothing checked in calls `fut.req` with a method other than `GET`. `python3 fut.py` and `python3 bn.py` only read account state and print it. Do not run them unless you mean to query your own account through a live tunnel. They are not an order entrypoint.

The saved prompt, as of 2026-11-29 17:10 Asia/Shanghai, sets an hourly routine and says the saved cron governs. An urgent-wake webhook is separate. The watcher loop is about 5 minutes and does not decide 4i setups; the routine says 4i is evaluated only on a scheduled full scan.

Budget in the routine is the futures wallet minus unrealized PnL of positions that are not the bot's. Under 5 USDT of that budget, the routine stops new bot entries and still manages protection.

## Strategy modules 4b–4i

High level only. Stops, volume tests, funding filters, correlation limits, and the BTC/ETH minimum-notional exception are in [`docs/routine-prompt.md`](docs/routine-prompt.md). This list does not add or loosen any of them.

| Module | What the routine says |
| --- | --- |
| 4b | Exit structure: full-position exchange stop, TP1 about 1.5R, TP2 about 2.5R or a nearer higher-timeframe level, last third trails. |
| 4c | Half entry inside a qualified zone, then add the rest only on 15m confirmation. Combined risk stays in the normal band. |
| 4d | Runner trail: the tighter of a 15m swing extreme plus 0.2× ATR(1h), and 1.5× ATR(1h) from the best price. Only tighten. |
| 4e | When BTC 4h is down, other-crypto pullback or reclaim longs need their own 4h uptrend and half the normal total size. Mirror for shorts when BTC 4h is up. |
| 4f | Small long-only momentum chase. Risk 2.5% of budget equity. |
| 4g | Small confirmed reversal, long or short, on any in-scope crypto perpetual. Risk 2.5%. US stock and ETF perps are outside 4g. |
| 4h | When BTC 4h is down, a half-size countertrend long on a V-reclaim. The reclaim 1h must be green, volume at least 2×, and reward to the first target at least about 0.5R. Risk 2.5%. |
| 4i | Trial short on a BTC or ETH trend breakdown, with the routine's dual volume test and 1.5× ATR no-chase check. Risk 2.5%. Scheduled full scans only. |

Hard limits named by the routine, unchanged by this README: isolated margin, leverage 10–20× or the symbol maximum if lower, at most five of the bot's own positions, and about 5–10% of budget equity on a regular trade. The 4f, 4g, 4h, and 4i trials use 2.5%, with the prompt's BTC/ETH minimum-lot exception up to about 5% when 2.5% cannot meet `MIN_NOTIONAL`. A new listing is not a buy trigger.

Scope for new entries, from the routine and [`trading/policies/2026-11-29-trade-scope-restored.json`](trading/policies/2026-11-29-trade-scope-restored.json): Binance USDT-M `TRADING` perpetual crypto, including BTC and ETH, gainers and losers, the four-pool candidates, and intel signals that pass the routine's checks, plus US-listed stock or US-listed ETF perpetuals after that identity is confirmed. Still excluded: commodities, FX, non-US shares (including HK TradFi), pre-IPO, and crypto-index contracts. No DeepSeek on the runtime trading path. The watcher prefilter is rules only.

## Setup

From the repository root:

```bash
cp .env.example .env
chmod 600 .env
```

Fill `.env` on the operator's machine. Never commit it. The variables are:

- `BINANCE_API_KEY`, `BINANCE_API_SECRET` — the operator's USDT-M key. Read and trade permission is an operator choice. This repo does not ship a key.
- `VPS_HOST`, `VPS_USER`, `SSH_KEY` — required by `binance_egress/supervise.sh`. `SSH_KEY` is a filesystem path. The known_hosts file must already contain that VPS, because host-key checking is on.
- `VPS_SSH_PORT` — optional, default 22.
- `WAKE_WEBHOOK_URL`, `WAKE_WEBHOOK_KEY`, and optional `WAKE_WEBHOOK_HEADER` / `WAKE_WEBHOOK_PREFIX` — only if the watcher should wake the bot. Both URL and key must be set, or the watcher only writes `watcher/state.json`.

On the VPS, run `connect_proxy.py` bound to `127.0.0.1:18080`. The live machine used a systemd unit named `binance-connect-proxy`; that unit file is not in this repo. Confirm with `ss` that the listen address is `127.0.0.1`, not `0.0.0.0`.

On the trading computer, with the three SSH variables exported:

```bash
bash binance_egress/start.sh
bash watcher/start.sh          # optional; read-only watcher
bash binance_egress/stop.sh
bash watcher/stop.sh
```

`watcher/start.sh` also tries to start the tunnel. Paths above are relative to the repository root. Ledger, heartbeat, logs, pid files, and `.env` are gitignored.

`intel/signals.jsonl` and `intel/watchlist.json` are optional local inputs from a separate intel process. They are not in this export. The watcher reads them and does not write them. Missing files are skipped.

## Safety

- Do not request `fapi.binance.com` or `api.binance.com` with a raw `urllib.request.urlopen`, `requests`, or `curl` that has no `-x http://127.0.0.1:18080`. If the tunnel is down, stop. Do not switch on a VPN, another proxy, or a direct connection to get around it.
- Do not commit `.env`, API keys, SSH private keys, `known_hosts` entries that identify the VPS, webhook URLs or webhook secrets, `trading/ledger.json`, equity logs, `watcher/state.json`, or account balances.
- Do not set a global `HTTP(S)_PROXY` on the box. Only Binance calls go through the tunnel.
- `binance_egress/public.py` refuses requests that already carry an `X-MBX-APIKEY` header. Account and order signing stay in `fut.py`.
- The watcher is read-only. A candidate, a signal line, or a watchlist hit is not an order.
- There is no checked-in runner that submits orders. Wiring `fut.req` to a `POST` or `DELETE` is the operator's live bot, outside this tree, and it can lose money.

## Watcher tests

These tests use no network and no secrets. From the repository root:

```bash
python3 watcher/test_dedupe.py
python3 watcher/test_scope_restore.py
python3 watcher/test_scope_send.py
```

`test_scope_restore.py` checks that the restored scope is deny-list mode rather than the old five-coin whitelist, and that `deepseek_chat` does not open a socket. `test_dedupe.py` checks alert dedupe. `test_scope_send.py` checks the wake send path with mocks.

Dry runs of the watcher against a levels or watchlist file still read public marks through the tunnel when you point them at live data. The unit tests above do not.

## Layout

```
binance_egress/     tunnel client, VPS CONNECT proxy, start/stop
docs/routine-prompt.md
examples/ledger.example.json
fut.py              signed USDT-M client
bn.py               signed spot read helper, not the futures path
trading/runlock.py
trading/policies/   scope JSON and historical 2026-11-24 notes
watcher/            read-only loop, screener, levels, tests
.env.example
```

## License

[MIT](LICENSE).
