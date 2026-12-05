# 币安 API 出站通道（operator VPS）

判断和记账仍在盒子上。只有访问币安接口（fapi / api，以及以后若使用的期货 WebSocket 域名）的请求，经这台operator VPS 出站。

## 方案

- VPS 上运行一个 **仅监听 127.0.0.1:18080** 的 HTTPS CONNECT 代理，只放行币安域名的 443 端口。
- 盒子用 SSH 本地转发：`127.0.0.1:18080` → VPS `127.0.0.1:18080`。
- 交易代码通过 `binance_egress.urlopen` 走这条通道。**不要**给整台盒子设置全局 `HTTP(S)_PROXY`。
- 代理端口不对公网开放。SSH 转发也只绑在盒子的 `127.0.0.1`。

## 启停（盒子）

在仓库根目录执行。启动前导出 `VPS_HOST`、`VPS_USER`、`SSH_KEY`（可选 `VPS_SSH_PORT`，默认 22；`SSH_KNOWN_HOSTS` 默认 `$HOME/.ssh/known_hosts`）。`binance_egress/supervise.sh` 只从环境读取这三项，仓库里没有主机地址或私钥。

```bash
bash binance_egress/start.sh    # 已在跑则跳过
bash binance_egress/stop.sh     # 停监督进程和 SSH
```

`watcher/start.sh` 启动盯盘时会顺带拉起这条通道。通道的 supervise 与盯盘的 supervise 相互独立，一边崩溃不会带走另一边。

**重启盒子后不会自动拉起。** 先执行上面的 `start.sh`，或直接跑 `bash watcher/start.sh`。

私钥只放在 `SSH_KEY` 指向的路径，不要放进本仓库。

## 启停（VPS）

```bash
systemctl status binance-connect-proxy
systemctl start binance-connect-proxy
systemctl stop binance-connect-proxy
```

单元文件：`/etc/systemd/system/binance-connect-proxy.service`  
程序：`/usr/local/sbin/binance-connect-proxy.py`

## 本机监听

盒子和 VPS 都是 `127.0.0.1:18080`。用 `ss -lnt | grep 18080` 确认没有绑到 `0.0.0.0`。

## 通道断了会怎样

- 交易请求会立刻失败，错误为 `egress_down`（或连接异常），**不会**改走盒子直连 fapi。
- 盒子上的 supervise 会等 5 秒再重连 SSH（`ServerAliveInterval=15`，`ExitOnForwardFailure=yes`）。
- VPS 上的代理由 systemd `Restart=always` 拉起。

## 其他 bot

情报员、复盘员等其他 bot 的用法见 `FOR_OTHER_BOTS.md`（公开行情助手 `public.py`、命令行 `bnget.py`、curl `-x http://127.0.0.1:18080`）。
