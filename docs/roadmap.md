# P0 验收任务

1. 真实池单次账户发现、同 slot Bin 快照与字段核对；单次预算和磁盘测量。
2. 完成逐笔 Swap / Add / Remove 及动态 fee 解码；记录未知事件和版本覆盖，不以交易条数冒充 Swap 数。
3. Alchemy 批量 adapter 已实现，标准 RPC 保留；待真实池验证字段、分页、费用与索引滞后。
4. 24h 运行验收：断点、窗口滞后、缺失原因、请求预算、存储空间；市场状态分布、时间 bucket 缺口及手续费/事件覆盖已实现基础版本，待24h真实验收。
5. 每日 Parquet 分区、immutable revisions、manifest/hash 已实现；Drive 本地挂载同步、datasets 目录契约、catalog 及显式 revision reader 已实现；待真实吞吐、云端传输验证及 autoresearch-dlmm reader 适配。
6. 前台 supervisor、每日额度暂停恢复、磁盘/心跳监控、自动报告已实现；待真实进程崩溃/网络断开/长跑验收，本地 dashboard 已实现基础版，待浏览器及真实运行验收。
7. 15天冻结研究数据；仅研究项目读取，不在 collector 实现策略、训练、GPU 或交易。优先验收数据生产，消费端独立开发。

Code Review P01/P02：标准 RPC 固定窗口和断点恢复、快照 anchor/slot 单调校验已实现，待 CI 及真实 RPC；P03–P06 仍待修复。

P03：RPC HTTP entity bytes、SHA256、无损大整数投影、记录关联与覆盖报告已实现；待 CI 及真实数据吞吐验收。P04–P06 待修复。

P04/P05：未发布归档断点恢复、已发布文件保护、本机同步锁、内容指纹 v2 已实现；待 CI 和真实 Drive 验收。P06 研究收尾仍待修复。

P06：离线收尾、最终部分 UTC 日归档、Drive 同步、未提交窗口/尾部缺口状态、重启继续收尾已实现，待 CI 和本机联调。未确认链上最终 slot，不以收尾成功替代覆盖验收。

第二轮 P07/P08：补齐 remove_all_liquidity 分类、手续费/仓位创建调用计数、未知/未建模活动缺口；新增单笔离线重解码及历史记录。待 CI 与真实交易对照，未实现限价单/奖励等全面标准化。

P09：SQLite 日期变动跟踪、按分区归档缓存及 Drive 文件元数据缓存、24h TTL、手动/最终全量校验已实现；待 CI 和真实吞吐测量。
