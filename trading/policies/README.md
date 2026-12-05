# 饺子 policies

- `2026-11-29-trade-scope-restored.json` — 现行交易范围（2026-11-29 起生效）：取消五币白名单，恢复涨跌榜山寨、四池候选、情报信号和美股/美上市 ETF 合约；以排除名单禁止商品、外汇、非美股（含港股 TradFi）、pre-IPO、加密指数。盯盘代码应只读这份文件。
- `2026-11-24-trade-scope.json` — 已作废。当时的五币 `allowed_symbols` 及 208 个 EQUITY 候选清单，仅作历史记录；代码不得再把它当作现行白名单。
- `2026-11-24-scope-override.md` — 2026-11-24 插入例程的覆写文本（历史）。例程已于 2026-11-29 按恢复后的范围更新。
- `2026-11-24-baseline-STATUS.md` — 当时为何还没有两份例程 baseline。
- `watch_levels.pre_scope_*.json` / `watchlist.pre_scope_*.json` — 2026-11-24 清理前的备份；价格已过时，不要直接写回 live。
