# Meteora Data Collector

独立的 Meteora DLMM 前向数据采集项目。只采集首次启动后 finalized slot 的状态与交易，不回补启动之前的数据，不包含策略、钱包或交易执行。

## 当前版本（0.2.0）

- 手动指定 1–5 个池；建议先 1 个，默认 15 秒快照、60 秒交易索引和 Meteora Pool 数据。
- Alchemy HTTP RPC 或明确批准的 ZAN/其他 RPC；没有隐式公共 RPC fallback。Meteora 官方 REST 获取当前聚合池数据。
- Pinned Meteora IDL + bitmap/PDA 发现；同一 finalized RPC context 读取 BinArray、Pool、Mint；仅归档完整 bitmap 标记数组，保留原始压缩 JSON 和十进制整数。
- 从首次 finalized slot 开始索引增量交易，保存原始交易、区块签名顺序，已保存交易/区块不重新请求；边界未找到不推进 watermark。
- SQLite WAL 持久化；请求前扣减预算，跨重启保留额度，单进程锁，RPC 串行限速，每条采集 lane 独立运行。
- JSON 验收日志：每日快照数、Bin 行数、数组覆盖、交易数量、RPC 方法费用、失败分类与近期日志。不含 RPC URL、密钥和原始交易。

## 启动

Node.js >=22.13。配置文件不提交 Git，仓库公开，不要将真实 API key 放在任何已跟踪文件中。

```bash
git clone https://github.com/dinnelthai/meteora-data-collector.git
cd meteora-data-collector
npm install --ignore-scripts
cp config.example.json config.json
cp .env.example .env
npm test
```

编辑 config.json，填写你选择的 pool 地址（pools 数组）；在 .env 中填 SOLANA_RPC_URL。默认 provider=alchemy，额度费用是保守配置示例，必须与账户实际计费核对；切换 ZAN 时重新配置每方法费用与已批准预算并使用新的 DB。免费额度并非保证，建议预留其他项目消耗。日限额按 UTC，累计限额不会因重启或月度变化重置。

```bash
npm start
npm run report
```

macOS 可使用 `caffeinate -i npm start` 防止空闲休眠，另开终端运行报告。崩溃后重启前确认旧进程完全退出，再手动删除 data/collector.sqlite.collector.lock（不要删除 SQLite WAL）。不自动创建新研究周期。原始数据存本机，不上传第三方。

## 事件解码与质量

采集进程每10秒解码最多100笔已提交 watermark 的交易，不额外请求 RPC。每笔原始交易和 block 校验 SHA256；成功、部分、失败链上交易和解码错误分开归档。旧 Swap 不把 legacy fee 冒充 MM fee；唯一兼容双事件才合并。PositionClose 不含池地址，暂不归因。事件仅是协议原始观测，不能证明完整性或精确 per-bin 成交。已有数据库重启自动建解码表；旧快照没有 feeState 字段，需另行从原始数据重新解码，不能补造。

## 边界及下一步

目前使用标准 RPC 交易查询，而非尚未实测的 Alchemy 批量交易专有接口。高活跃池可能耗尽每日预算或使分页落后；需要 24h 实测。增量索引每轮从最新页回扫至 watermark，未能找到边界、超出页数或交易限制均明确失败，不能声称历史完整。第一次 finalized anchor 是链上边界，不保证墙钟精确。Block order 存原始证据；离线增量解码 Swap/Swap2Evt、Add/Remove/Rebalancing、部分仓位事件，未知 CPI、缺失日志/调用数量不符记录为 gaps，未实现逐 Bin 回放。仅同一 context 的完整 bitmap 标记数组，超过 100 账户显式失败，不跨 slot 拼接。已增加同 slot LbPair 静态/动态手续费原始参数；尚未实现自动 Parquet/Drive 导出、市场状态覆盖、Web UI、自动进程监督。先做数据可靠性，再扩展 UI。实际数据、RPC 额度与运行性能未实测。CI 使用合成测试，不证明真实接口可用。

来源：MeteoraAg/dlmm-sdk commit 1532e540db41ac405dbf4c5bb2ddfceaa1f98ff1，IDL Git blob 6715f5cf19dffa8651a185ac0dd823218c6a2a75；bitmap、bin-version、market-api 复用自 dinnelthai/autoresearch-dlmm commit bc836aeab6d9b53d211f656bd9c0364c7b515a8f。协议 PDA seed 参考上游 derive.ts 和 binArray.ts。
