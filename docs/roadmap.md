# P0 验收任务

1. 真实池单次账户发现、同 slot Bin 快照与字段核对；单次预算和磁盘测量。
2. 完成逐笔 Swap / Add / Remove 及动态 fee 解码；记录未知事件和版本覆盖，不以交易条数冒充 Swap 数。
3. 验证 Alchemy 批量交易接口的字段、分页、费用；成功后以可替换 adapter 接入，标准 RPC 保留。
4. 24h 运行验收：断点、窗口滞后、缺失原因、请求预算、存储空间；补齐市场状态分布和时间 bucket 缺口。
5. 每日 Parquet 分区、manifest/hash，兼容 autoresearch-dlmm 研究数据格式；可选本地挂载 Drive 同步。
6. 一键启动/停止/重启、日志导出；稳定后增加轻量本地 dashboard。
7. 15天冻结研究数据；仅研究项目读取，不在 collector 实现策略或交易。
