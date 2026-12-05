# 所有交易相关 bot 访问币安的唯一方式（2026-11-30 起，Tsuru 指示）

盒子出口 IP 会轮换到美国，直连币安会 451 / 418。所有 bot（饺子、情报员、复盘员、以后的任何交易相关 bot）
访问币安**只能**走 the operator's VPS 通道：盒子 `127.0.0.1:18080`（SSH 转发）→ VPS 上只放行币安域名 443 的 CONNECT 代理。

## 规则
1. 只用下面三种方式之一。**禁止直连**（裸 `urllib.request.urlopen` / `requests` / `curl` 不带 `-x`）。
2. **失败即停（fail-closed）**：通道不通时报 `egress_down`，本轮标记“币安数据不可用”，**不要**改为直连、VPN、其他代理或 WebFetch 币安。
3. 不要给整台盒子设 `HTTP(S)_PROXY`；只对币安请求用通道。
4. 其他 bot 只拉公开行情，不带 API Key。账户/下单只在饺子的 `fut.py`。
5. 不要停/重启通道（饺子在用）。通道进程：`binance_egress/supervise.sh`；不在跑时可执行 `bash binance_egress/start.sh`（已在跑会跳过）。

## Python（推荐）
```python
# 在仓库根目录执行，或把仓库根目录加入 PYTHONPATH
from binance_egress.public import get, get_json, urlopen, BinanceEgressDown

status, body = get("/fapi/v1/klines", {"symbol": "BTCUSDT", "interval": "1h", "limit": 24})
# status 200 = 成功；0 = 通道断（body 以 b"egress_down" 开头）；其他 = 币安 HTTP 状态码
data = get_json("/fapi/v1/premiumIndex", {"symbol": "BTCUSDT"})   # 失败抛异常
with urlopen("https://fapi.binance.com/fapi/v1/time", timeout=20) as r:  # urllib.request.urlopen 的替代
    print(r.status, r.read())
```
允许的域名：fapi / api / fstream / stream / dstream / data-fapi .binance.com（仅 https:443）。

## Shell
```bash
curl -sS -x http://127.0.0.1:18080 'https://fapi.binance.com/fapi/v1/time'
python3 binance_egress/bnget.py 'https://fapi.binance.com/fapi/v1/time' -o out.json   # 退出码 0=200, 3=通道断, 4=HTTP错误
```

## 不能走通道的情况
WebFetch / 浏览器 / MCP 连接器等在 bot 自己运行环境里发出的请求不经过盒子通道。**不要用它们访问币安接口**，改在盒子 Shell 里用上面的方法。

## 自检
```bash
python3 binance_egress/bnget.py https://fapi.binance.com/fapi/v1/time     # 应输出 serverTime
BINANCE_EGRESS_PORT=18999 python3 binance_egress/bnget.py https://fapi.binance.com/fapi/v1/time  # 应报 egress_down，rc=3
```
