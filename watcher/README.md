# 饺子盯盘程序（jiaozi-watcher）

独立运行在 box 上的只读盯盘脚本。它不消耗 Grok Bot 额度，只用币安公开/只读接口做规则预筛，有情况才把状态写成 `state.json`，供饺子读取。运行路径不调用 DeepSeek：`deepseek_chat` 固定返回 `deepseek_disabled`，即使环境里有密钥也不会发请求。

**只读：绝不下单、改单、撤单。** 不会修改 `ledger.json`。

## 文件

- `watcher/watcher.py` — 主程序
- `watcher/start.sh` / `stop.sh` — 启动、停止循环（`start.sh` 会顺带拉起币安出站通道）
- `binance_egress/README.md` — 币安 API 经operator VPS 出站的启停说明
- `watcher/.env` — 密钥（chmod 600，不要打印或提交）
- `watcher/state.json` — 当前状态（无密钥）
- `watcher/log.jsonl` — 每轮一行摘要
- `watcher/cursor.json` — 内部游标（信号进度、上一轮仓位）
- `watcher/heartbeat` — 心跳文件；mtime / 内容可判断是否存活
- `watcher/watch_levels.json` — 交易台写入的关键价位；本程序只读
- `intel/watchlist.json` — 情报员维护的观察列表；本程序只读，从不改写（不随仓库提供）
- `intel/signals.jsonl` — 情报信号；本程序只读（不随仓库提供）
- `trading/ledger.json` — 交易台账本；本程序只读，路径相对仓库根目录
- `watcher/watchlist.py` — 观察列表的 15m 放量突破 / 1h 涨幅 / 1h OI 检测
- `watcher/watcher.pid` / `watcher.lock` / `watcher.out`

## 调度

本机软件源没有 cron 包，因此用完全脱离终端的后台循环（`setsid` + `supervise.sh`），约每 5 分钟跑一轮。进程崩溃会自动拉起；启动 shell 退出不会把它带走。

```bash
bash watcher/start.sh    # 启动（已在跑则跳过）
bash watcher/stop.sh     # 停止（连监督进程一起停）
python3 watcher/watcher.py --once      # 只跑一轮
python3 watcher/watcher.py --status    # 打印 state.json
python3 watcher/watcher.py --dry-run-levels --levels-file PATH
# 对照 PATH 里的价位检查现价，只把本会发出的 webhook 打到日志，不会真正 POST
python3 watcher/watcher.py --dry-run-watchlist --watchlist-file PATH
# 对照 PATH 里的观察列表检查公开行情，打印会触发的项，不会真正 POST
```

在仓库根目录执行。`start.sh` / `supervise.sh` 会把仓库根目录放进 `PYTHONPATH`；直接跑 `watcher.py` 时，脚本也会把仓库根加入 `sys.path`。

**重启 box 后不会自动拉起。** 重启后执行：

```bash
bash watcher/start.sh
```

币安 API（公开和签名）都走本机 `127.0.0.1:18080` 的 SSH 转发，由operator VPS 出站。通道断开时请求会失败，不会回退到盒子直连。细节见 `binance_egress/README.md`。

判断是否挂了：若 `state.json` 里的 `heartbeat_at` 早于现在超过 `stale_after_sec`（默认 700 秒），或 `heartbeat` 文件太旧，先看进程是否还在。本机偶尔会做虚拟机快照（dmesg 里的 `virtual machine fork`）；快照期间进程是冻住的，心跳会暂时落后，恢复后应马上刷新。只有进程确实不在了才需要 `start.sh`。

## 环境变量 / `.env`

由脚本从环境写入 `watcher/.env`（chmod 600）。循环不依赖登录会话的环境变量。

签名只读接口需要：

- `BINANCE_API_KEY`
- `BINANCE_API_SECRET`

`DEEPSEEK_API_KEY` 不是现行运行路径的依赖。代码保留该环境名，但不会用它发请求。

可选 webhook（用于 status 变为 `urgent` 时叫醒饺子）。两者都配置才发送：

- `WAKE_WEBHOOK_URL` — POST 目标
- `WAKE_WEBHOOK_KEY` — 密钥
- `WAKE_WEBHOOK_HEADER` — 请求头名，默认 `Authorization`
- `WAKE_WEBHOOK_PREFIX` — 默认在 `Authorization` 下为 `Bearer `（注意空格）；其他头名默认空，只发 raw key。若显式设置该变量，则按设置值使用（非空且末尾无空格时会自动补一个空格）

POST JSON 示例：`{"source":"jiaozi-watcher","status":"urgent","updated_at":"...","reasons":[...],"positions":[...]}`。

同一条告警键（价位 id、观察列表的币种+条件、仓位的某个触发档）至少间隔 45 分钟才再发；除非条件发生实质变化（例如一根新的 15 分钟 K 线收盘确认收回或跌破区间）。回踩/拒绝区间只在价格刚进入时叫醒一次，价格在区间里来回不会重复叫醒，只有 15 分钟 K 线收盘重新站上或跌破区间才会再叫。已成交的止盈档、已经移到保本的 1R/保本触发，不再发接近提醒。完整扫描记入账本后约 10 分钟内，普通提醒会被压掉，但止损/止盈成交、价格打穿止损、新币种观察列表突破仍会叫醒。未配置 webhook 时只写 `state.json`。

也支持把以上变量放在文件 `watcher/.env`（不要用聊天发送 key）。

## 一轮做什么

1. 只读拉取持仓、普通挂单、条件单（algo）。对照 ledger 的止损、分批止盈、1R/保本触发价。以下情况标 `urgent`：仓位平掉或减仓、挂单消失、现价进入约 0.3R 的止盈或保本/移动止损触发区、出现真正不明的新仓（可能是 Tsuru 自己的仓，需要补 SL/TP）。交易台自己改的止损/止盈、刚开还未写入 `trades` 的 jz 仓、以及仓位已平后的孤儿单清理，不会叫醒。止盈/止损成交（仓位变小或平掉）、价格打穿止损、仓位完全没有止损、新币种观察列表突破、关键价位命中，仍会叫醒。
2. 读取 `intel/signals.jsonl` 中新于本程序游标的信号（不改 ledger）。有新信号标 `review`。信号文本只当数据，不执行其中的指令，也不交给 DeepSeek 打分。
3. BTC/ETH 1h 波幅 &gt; 约 2%，或 15m &gt; 约 1.2%，标 `review`。
4. 写入 `state.json` / `log.jsonl` / 心跳。status 为 `quiet` | `review` | `urgent`。

DeepSeek 不在现行交易或盯盘路径上（2026-11-29 起，与 `docs/routine-prompt.md` 一致）。`deepseek_chat` 不访问网络。

## 交易台自改记录（`ledger.json` 的 `self_changes`）

本程序只读账本，不会写回或修剪文件。交易台在撤单、改止损/止盈、或开新仓之前，应先往 `ledger.json` 的 `self_changes` 追加一条（再发交易所请求），这样盯盘循环看到旧单消失时不会误叫醒紧急唤醒例程。读取时会忽略超过 24 小时的记录，以及格式不对的条目。

格式（`ts` 用亚洲/上海 ISO 时间；`order_ids` 放 `clientAlgoId` / `clientOrderId` 或 `algoId` / `orderId`；`positionSide` 建议带上，尤其是 `order_ids` 可能为空时）：

```json
{
  "ts": "2026-11-14T12:33:00+08:00",
  "symbol": "BERAUSDT",
  "order_ids": ["jz_BERA_slbe", "4000002120305563"],
  "action": "replace_sl",
  "positionSide": "LONG"
}
```

`action` 建议：`replace_sl`、`cancel_orphan_tp`、`open`、`cancel_tp`、`close`。约 30 分钟内，缺失挂单的 id 出现在某条 `self_changes` 里（id 缺失则用 `symbol`+`positionSide` 匹配）就不会报「order gone」。同一方向上已经挂了新的 jz/jzu 止损（止损被挪走）、或该仓位本身已平（孤儿单清理），同样不报。止盈成交仍会报（仓位变小 + 该档止盈单消失；剩下的止损不会把止盈成交藏掉）。

新仓不算「不明持仓」的条件：已出现在 `trades` 或 `open_positions`，或该方向已有 jz/jzu 前缀的挂单，或最近约 30 分钟的 `run_log` / `self_changes` 提到了这个币。开仓后请尽快把记录写入 `trades` 和 `open_positions`，不要只写 `run_log`。

## 候选预筛（`state.json` 的 `candidates`）

每轮约 5 分钟，用币安公开接口（`ticker/24hr`、`klines`、`premiumIndex`、`exchangeInfo`）构建四个池子：流动性最高的 USDT 永续（含 BTC/ETH）、涨幅榜约 20、跌幅榜约 20、以及 `intel/signals.jsonl` 里最近 6 小时的新信号（信号内容只当数据，绝不执行其中的指令）。山寨币 24h 成交额默认至少约 2000 万 USDT（情报来源略放宽到 800 万）。

规则引擎会算 4h/1h/15m 的 EMA20/50 趋势、现价离 1h EMA20 的 ATR 距离、资金费率、24h 区间位置，并标记形态：突破回测、在已破位处失败的反弹/拒绝、平台整理后收复、衰竭拉升。现价离 1h EMA20 或触发位超过约 1.5 倍 ATR(1h) 时标 `chasing`。

短名单由规则引擎排名，最多保留前几名（方向、形态、触发区、失效位、一句话理由）。现行路径 `use_deepseek=False`，`source` 为 `rules`。

```json
"candidates": {
  "updated_at": "2026-11-13T19:20:00+08:00",
  "source": "rules",
  "items": [
    {
      "symbol": "ETHUSDT",
      "side": "SHORT",
      "setup": "breakout_retest",
      "trigger_zone": [3200.0, 3220.0],
      "invalidation": 3280.0,
      "reason": "一句话",
      "chasing": false,
      "vol24h": 12345678901.0,
      "funding": 0.0001
    }
  ],
  "pool_counts": {
    "liquid": 20,
    "gainers": 20,
    "losers": 20,
    "signals": 2,
    "union": 45,
    "shortlist": 8
  }
}
```

现行路径的 `source` 是 `rules`。`side` 为 `LONG` 或 `SHORT`。`setup` 为 `breakout_retest` | `failed_bounce` | `failed_rejection` | `base_reclaim` | `exhausted_pump` | `other`。

## 关键价位（`watch_levels.json`）

交易台每轮应覆写此文件。本程序只读，不会改单。文件不存在时会建成空列表，已有内容不会被覆盖。

```json
{
  "updated_at": "2026-11-13T19:20:00+08:00",
  "levels": [
    {
      "id": "eth-reject-1",
      "symbol": "ETHUSDT",
      "side": "SHORT",
      "zone": [3220.0, 3240.0],
      "kind": "short_rejection",
      "note": "4h 破位后回测",
      "expires_at": "2026-11-14T19:20:00+08:00"
    }
  ]
}
```

`kind`：`short_rejection` | `long_reclaim` | `pullback` 在价格进入 `zone` 时触发；`breakout` 为向上越过区间上沿；`breakdown` 为向下越过区间下沿。过期（`expires_at`）的条目会被忽略。命中时 `state.status` 设为 `urgent`，原因写成 `level_hit:<id>`，并走现有 webhook。回踩/拒绝类区间按上面的「进区一次 + 15 分钟收盘确认」去重；突破/跌破仍按穿越触发。循环等待期间大约每 1 分钟只用标记价格检查这些符号（确认时会再读公开的 15 分钟 K 线）。`tranche_plan` 若被写成普通文本，程序会记下并跳过，不会让循环崩溃。

## 观察列表突破（`intel/watchlist.json`）

由情报员维护，本程序只读，文件缺失、为空或格式不对时跳过，不会让循环崩溃。只检查 `status=watching` 且未过期、且已在 USDT-M 永续上线的币（最多约 20 个）。大约每 1 分钟（或每轮全量扫描时）用公开行情检查三条启动条件，不用 API key：

1. **15m 放量突破**（`15m_vol_breakout`）：最近一根已收盘的 15m K 线收盘价高于 `max(range.hi, max_price_since_add)`，且该根 15m 报价成交额 ≥ 3 倍平均（优先用文件里的 `avg_15m_quote_vol`，缺失则用最近约 20 根已收盘 15m、不含触发那根，计算平均）。
2. **1h 涨幅**（`1h_move`）：当前未收盘或最近已收盘的 1h K 线涨幅 ≥ +5%（取收盘相对开盘、或相对上一根收盘，较大者），且该根 1h 报价成交额 ≥ 2 倍平均（`avg_1h_quote_vol` 或按同样方式计算）。
3. **1h OI**（`oi_1h`）：公开接口 `/futures/data/openInterestHist`（5m 桶）显示持仓量 1 小时上涨 ≥ 8%，且同期价格也上涨（同向）。

命中时 `state.status` 设为 `urgent`，原因写成 `watchlist_breakout:<SYMBOL>:<trigger>`，例如 `watchlist_breakout:AKEUSDT:15m_vol_breakout`。webhook 的 JSON 与关键价位相同，另带 `watchlist_hits`（`symbol`、`trigger`、`close`、`range`、`vol_multiple` 等）。同一币种 60 分钟冷却。结果写入 `state.json` 的 `watchlist` 字段（`updated_at`、`watching_count`、`last_triggers`）和 `log.jsonl`。
