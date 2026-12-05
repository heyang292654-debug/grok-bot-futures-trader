# Routine baseline 状态（2026-11-24 Asia/Shanghai）

> 历史记录。下面两份 baseline 没有导出。现行例程全文是 `docs/routine-prompt.md`。

本子代理工具目录里没有 UpdateRoutine / get，无法只读拉取现行例程原文，因此没有写入完整 baseline 文件，以免把不完整或过时文本当成原文。

请 parent 用 UpdateRoutine action=get（只读，不要在 get 之后误改）立即保存：

1. 定时例程「饺子合约交易（50U）」全文策略 prompt
2. Webhook 例程「饺子紧急唤醒（盯盘）」全文策略 prompt（folder 曾记录为 automation-1794498637932）

建议文件名（只存策略 prompt，删除 webhook URL、密钥、Authorization 头）：

- trading/policies/2026-11-24-baseline-饺子合约交易-50U.md
- trading/policies/2026-11-24-baseline-饺子紧急唤醒-盯盘.md

保存后用 `2026-11-24-scope-override.md` 插入/覆盖冲突句，保留其余原风险细则。在这两份 baseline 落地并完成例程更新之前，不能声称范围变更已经完全生效。

本地检索过：trading/、策略笔记、watcher README、agent store、automations 空目录、历史 tmp 脚本。找到的是范围定义缺失、规则碎片和跑盘记录，不是可核验的现行例程全文。
