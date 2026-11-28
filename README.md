# Meteora Data Collector

独立的 Meteora DLMM 前向数据采集项目。以真实市场数据支持 DLMM 动态流动性策略的数学研究，而不是建设通用链上爬虫。

## 项目目标

为 [autoresearch-dlmm](https://github.com/dinnelthai/autoresearch-dlmm) 建立高质量、可追溯、可复用的真实市场研究数据集，支持数学建模、历史回测、参数优化及策略有效性验证。采集器负责数据生产，研究端独立负责数据消费与策略验证。

### 核心研究问题

- 哪些市场环境适合提供流动性（LP）？
- 如何动态分配 Bin 流动性、选择价格区间和 Rebalance 时机？
- 如何衡量库存风险、无常损失，以及手续费收入能否覆盖价格变化带来的损失？
- 动态流动性策略在未参与参数优化的真实市场样本中，能否在收益与风险维度优于固定流动性策略？

### 数据生产主链路

    Meteora 官方 Data API + Solana RPC
        → 活跃 Pool 自动发现、筛选与动态采集（亦支持固定池）
        → 本地 SQLite 原始证据、协议解码与质量统计
        → 每日 Parquet + manifest/catalog
        → Google Drive 数据仓库
        → 独立研究端（Google Colab / autoresearch-dlmm）
        → 数学建模、回测、参数优化及样本外验证

优先使用 Meteora 自身的数据生态发现活跃、成熟且有流动性的池子，复用统一 RPC 预算与采集引擎。动态增减或替换采集对象时保留所有已采数据与独立采集区间，不将停采空档冒充连续样本。仅前向采集，不回补首次启动或重新入池前的数据。

### 必须采集的数据与研究用途

| 数据 | 研究用途 |
| --- | --- |
| Active Bin、Bin 价格及 X/Y 原始库存 | 价格代理、流动性分布与库存变化 |
| Liquidity Supply、Fee Growth 原始字段 | LP 份额、手续费模型的输入 |
| Swap、LP Add/Remove、Rebalancing | 成交方向、规模、跨 Bin 活动及流动性变动 |
| 静态和动态手续费参数 | 手续费机制与市场波动关系 |
| Meteora TVL、Volume、Fees | 市场环境识别、池子准入与活跃度 |
| Finalized Slot、交易顺序及原始 RPC 证据 | 可追溯观测、模型校正和离线重新解码 |

这些字段是研究输入，不等同于已证明完整的逐 Bin 精确回放；未知事件、缺失时间、未提交窗口及未验证尾部必须明确记录。

### 第一阶段验收目标

以下为目标，不是已经取得的真实运行结果。

| 指标 | 目标 |
| --- | --- |
| 研究周期 | 15 天前向采集 |
| 同时采集池数 | 2–5 个，先用 2 个实测预算和吞吐 |
| Bin 快照 | 默认 15 秒 |
| Bin 快照与 Meteora 索引时间桶覆盖率 | 各自目标 ≥98%，按实际活动区间的完整时间桶计算 |
| 市场环境 | 尽可能获得上涨、下跌、震荡及不同波动水平的样本 |
| 数据交付 | 每日六张 Parquet 表、可校验 manifest/catalog 与采集质量报告；实际 Drive 云端可读需独立验收 |
| RPC 消耗 | 不超过已配置、已批准的累计及每日预算；实际供应商账单另行核对 |

先验证真实接口、24 小时连续采集和数据仓库交付，再执行 15 天研究周期。15 天仅为第一批研究样本，不预设统计充分性，不承诺精确回放或策略盈利。

### 成功标准与项目边界

成功不是采集数据量或测试数量，而是研究端能否独立读取可追溯的真实数据、量化数据缺口、建立数学模型、优化核心参数，并使用未参与优化的样本检验策略收益与风险。

本项目只生产数据：不执行交易、LP 操作，不管理钱包，不做 AI 预测、策略优化或回测，不建设复杂运维系统。业务完整度第一，优先确保数据准确性、覆盖率、研究可用性和真实环境联调；不因非核心功能扩大工程范围。原始证据保留本机，Google Drive 仅同步批准的研究副本。

## 当前版本（0.11.1）

- 支持固定池、混合及全自动动态池模式；最多同时采集 5 个池，建议动态模式先 2 个，默认 15 秒快照、60 秒交易索引和 Meteora Pool 数据。
- Alchemy HTTP RPC 或明确批准的 ZAN/其他 RPC；没有隐式公共 RPC fallback。Meteora 官方 REST 获取当前聚合池数据。
- Pinned Meteora IDL + bitmap/PDA 发现；同一 finalized RPC context 读取 BinArray、Pool、Mint；仅归档完整 bitmap 标记数组，保留原始压缩 JSON 和十进制整数。
- 从首次 finalized slot 开始索引增量交易，保存原始交易、区块签名顺序，已保存交易/区块不重新请求；边界未找到不推进 watermark。
- SQLite WAL 持久化；请求前扣减预算，跨重启保留额度，单进程锁，RPC 串行限速，每条采集 lane 独立运行。
- JSON 验收日志：每日快照数、Bin 行数、数组覆盖、交易数量、RPC 方法费用、失败分类与近期日志。不含 RPC URL、密钥和原始交易。

## 启动（统一入口）

Node.js >=22.13，进入项目目录后只需：

    npm start

首次自动安装缺失的 Node 依赖并初始化 config.json，默认动态发现活跃 DLMM 池（同时上限初始为2，可在网页配置1–5，不是算法写死）。管理台默认 http://127.0.0.1:8791，可用 DASHBOARD_PORT 改端口。缺少 RPC 时只打开管理台，请在“配置”（http://127.0.0.1:8791/settings）填写 RPC、供应商、预算和成本、池数、归档/Drive 配置，保存后点击启动。已有有效配置与 RPC 时统一入口自动启动采集（会消耗配置的 RPC 预算）。旧的空固定池配置仅在不存在数据库和运行锁时自动迁移为动态模式；已有研究不改变身份。停止后再修改配置，已有数据库的池数、供应商、成本和采集模式锁定。

RPC URL 仅保存在本机 .env（不回显）；默认计费仅为估算，请核对实际账户。Drive 需要已挂载目录、明确 opt-in 标记与 Python 归档依赖；详见数据仓库契约。单独启动采集可用 npm run collect；只启动管理台可用 npm run dashboard；不要同时启动多个采集进程。macOS 可用 caffeinate -i npm start 防休眠。Ctrl+C 仅停止 Web 服务，后台采集与 supervisor 独立运行，关闭浏览器或终端不主动停止采集。再次 npm start 会连接已有研究，不重复启动。主动停止用网页停止按钮或 npm stop（发送匹配当前 supervisor 实例的请求，等待后台退出并释放锁）。后台日志保存在 <db>.supervisor.log。关机、系统睡眠或进程被强制结束仍会影响采集；没有开机自启。旧管理台占用端口时先退出旧进程，不自动终止其他应用。

## 长期无人值守运行

推荐本机使用 `caffeinate -i npm run supervise`（macOS）或 `npm run supervise`。前台监督进程自动重启异常退出的子进程，指数退避（最多5分钟），连续10次快速失败停止；Ctrl+C 停止整个服务。不要同时运行 npm start 或 npm run collect。监督进程只清理由自己启动且已退出的子进程的锁，直接运行/监督进程本身被强制杀死后的残留锁仍需人工核实。

每日额度耗尽暂停付费 RPC 至下一个 UTC 日期（泰国时间07:00），免费索引及本地解码继续；累计额度耗尽或可用磁盘低于 minFreeBytes（默认2 GiB）停止服务，不自动追加额度。研究结束时间首次写入数据库，不因重启而顺延。每次请求仍先扣估算费用，实际账单需核对。失败 lane 指数退避；无自动供应商切换。

状态文件 data/collector.sqlite.status.json 每10秒刷新（含 lane 心跳、失败原因、剩余磁盘、暂停时间）；监督状态 data/collector.sqlite.supervisor.json。data/reports/latest.json 每小时更新，checkpoint-YYYY-MM-DD.json 每UTC日首次检查时生成累计快照（并非完整昨日统计）。手动 npm run report 仍可使用。无云端告警或开机自启。监督进程和网络仍需真实长跑验收。

## 事件解码与质量

采集进程每10秒解码最多100笔已提交 watermark 的交易，不额外请求 RPC。每笔原始交易和 block 校验 SHA256；成功、部分、失败链上交易和解码错误分开归档。旧 Swap 不把 legacy fee 冒充 MM fee；唯一兼容双事件才合并。PositionClose 不含池地址，暂不归因。事件仅是协议原始观测，不能证明完整性或精确 per-bin 成交。已有数据库重启自动建解码表；旧快照没有 feeState 字段，需另行从原始数据重新解码，不能补造。

## 解码覆盖与离线纠错（P07/P08）

decoderVersion=2：remove_all_liquidity 纳入撤流动性；ClaimFee/ClaimFee2 和 PositionCreate 对应调用数校验。目标池的未知指令、已知但尚未建模的指令/事件标记 PARTIAL，保留未建模名称；不为无池地址事件强行归因。限价单、奖励、仓位关闭及参数变更尚未完整标准化。已知维护指令单独列明，不把它们当成交。质量指标生成失败归类 DECODE_FAILED，不阻塞后续交易。

停止采集器和 supervisor 后，显式指定已提交且已有解码记录的签名执行：

    npm run redecode -- config.json <pool> <signature>

完全离线，保留旧解码报告、哈希及旧 metrics（若存在），事务性替换解码与 metrics，原始交易不修改；相同报告不重复建立历史。报告包含 decodeRevisions。后续重新归档会生成新内容修订；已发布最终收尾报告及 catalog 不会被命令自动刷新，需要重新运行收尾或归档同步。旧版本数据不自动批量迁移，不保证协议事件完整。

## RPC 原始证据（P03）

成功且合法的 JSON-RPC HTTP 响应在本地 rpc_evidence 表保留完整原始 UTF-8 entity bytes（HTTP 解压后的内容，而非网络 TLS 压缩字节）、gzip、原始 SHA256、接收时间、方法及请求参数。无 endpoint、HTTP headers 或 API key；分页 token 留在本地。rpc_evidence_links 将已接受快照、交易、block、标准签名页、批量页关联到证据；同一批量页内交易共享证据 ID。原始签名页可能含边界前后的签名元数据，不获取或回补边界前交易详情。失败/非法 RPC 响应不进入该证据表。

使用 Node JSON.parse source context：超出安全整数范围的 JSON 整数和非有限数字保留原始数值词法字符串；安全整数维持 number，普通小数仍可能受浮点表示影响，原始 bytes 始终保留。现有压缩 JSON / Parquet 是兼容投影而不是原始 HTTP 响应；Bin Borsh 与事件整数仍保持十进制字符串。readRpcEvidence 可离线校验和读取；报告 rpcEvidence 表示关联覆盖率，不是全部文件 hash 审计。旧数据库投影不会自动补造证据。新增原始响应会增加磁盘及 WAL 消耗，24h 测量后再调整存储。证据仅保留本机，不自动同步 Drive。

## 标准 RPC 断点恢复

固定 finalized (watermark, upper] 窗口；先分批保存签名及分页游标，再分批获取交易与 block。maxPages/maxTransactions 限制单次执行工作量，不限制窗口总量。重启继续当前扫描/获取阶段；只有所有签名处理成功且找到旧边界才推进 watermark。空页未达到边界时显式阻塞，不把供应商历史缺失认成无交易。跨页 slot 顺序、重复签名、池账户归属、每笔缓存 block 成员身份均校验。快照要求 slot > anchor，且不得倒退，重复 slot 不写入。新增 standardPending / standardWindows 报告。旧数据不被自动重写或删除。尚需真实 ZAN RPC 验证。

## Alchemy 批量模式（实验性）
在新研究数据库的 config.json 中设置 provider=alchemy、transactionMode=alchemy-batch，配置 getTransactionsForAddress=100 CU（实际账单需核对）。不自动切换、不回退到其他付费供应商。旧标准模式数据继续使用原有配置；模式及成本配置绑定研究数据库。

批量接口固定 finalized Slot 窗口 (watermark, head-64]，每页最多100笔，升序，保留失败链上交易。每页事务性保存原始压缩请求/响应、hash、交易、provider index、分页游标；只在明确返回 null token 时提交窗口。请求失败/进程重启继续未完成窗口；无需下载启动前数据。首个非空页面抽查一个完整区块签名列表，并核对已有缓存块，未核对的顺序标注 PROVIDER_INDEX_UNVERIFIED。64 slots 是索引滞后缓冲假设，不证明完整性。空窗口也只是供应商索引观测，不保证没有漏交易。实际格式、free-tier 可用性、索引滞后和 CU 消耗需在你的 RPC 上验收。若 token 失效，保留 pending 状态并报告，暂不自动丢弃/重扫。

官方接口：https://www.alchemy.com/docs/chains/solana/solana-api-endpoints/get-transactions-for-address

## Parquet 每日归档

安装 Python 3.11+ 及 `pip install -r requirements-archive.txt`。手动运行 `python3 archive/export.py --config config.json`，或 `--day YYYY-MM-DD` 指定已结束的 UTC 日期。配置 archiveEnabled=true 后，采集进程每小时在独立子进程检查已结束日期（默认关闭，避免未安装依赖的环境反复报错）。可用 archivePython 指向虚拟环境 Python。无额外 RPC 请求。

目录 data/archive/<pool>/<UTC day>/revision-<fingerprint>/，每版包含 bin_snapshots、pool_snapshots、swaps、liquidity_events、transactions、indexed 六张 Zstd Parquet 表与 manifest.json。原始链上整数以字符串保存；每行保留 SQLite 原始 gzip 证据 SHA256。未解码、部分解码、空日都明确记录；blockTime 缺失交易不能归入 UTC 日，计数在 sourceState.nullBlockTime。快照按本地接收 UTC，交易按链上 blockTime UTC。内容指纹 v3 对每日选定的源记录、实际压缩 blob 哈希、解码报告、事件状态及 Arrow schema 计算 SHA256，记录数不变的修正也生成新修订。单纯 watermark 前进且实际归档内容不变不生成副本。旧版归档保留；晚到交易/解码完成可生成新修订，不覆盖旧版；同一版本文件完整性校验后跳过。保留 SQLite，暂不清理原始证据；Parquet 是额外研究副本，不会立即释放原数据库空间。归档读取同一 SQLite 只读事务，长时间归档可能增加 WAL 空间。日常归档仅导出研究范围内完整已结束的 UTC 日；研究结束时 --final 自动归档最后一个不完整 UTC 日，按截止时间裁剪。

数据集不预设 train/validation/test；字段与研究项目相近但不是其旧版 manifest/schema 的直接替代，后续需要 reader/转换适配。不要把多个 revision 合并成重复样本。当前仅合成测试，真实磁盘及吞吐未测。

## 增量归档与同步（P09）

自动每小时任务使用 --incremental：SQLite 触发器按 Pool / UTC 日记录快照、索引、交易和解码变动（含更新、删除和离线重解码），结合已提交交易统计与 watermark 检查决定重算内容指纹。无变化且文件 size/inode/mtime/ctime 等元数据一致时，24小时内复用此前完整校验结果；缓存失效、缺失或版本变化退回全量。Drive 同样复用已经发布且源/目标元数据未变的 revision 校验记录，新的 revision 仍执行完整校验。输出 CACHED_METADATA / LOCAL_COPY_CACHED 明确区分缓存和全量校验。缓存只在本地数据库旁，不进入 Drive。每次命中不会延长验证 TTL。手动默认全量，--final 强制全量。缓存不能检测保持元数据不变的底层损坏，不能作为云端验收；真实吞吐和速度收益尚需24h实测。

## 数据覆盖与市场状态（M14）

验收报告新增 quality：按研究启动时间对齐完整采集时间桶，计算 Bin 与 Meteora 覆盖率、最长连续缺失桶（包括开头和末尾），不足一个完整桶时覆盖率为 null。小时窗口互不重叠，至少80%快照桶、首尾不超过2个采集周期、连续缺口不超过2个周期且 active bin / token / bin step 一致才分类；按 Active Bin 的 Y/X 价格代理变化 >=1% 上涨、<=-1% 下跌，其余区间。波动率是相邻合格快照 log return 平方和开根，不年化，不填补缺失；并非成交价。窗口数不是独立样本数。

快照新增轻量 metrics 表：已占用 Bin 数、X/Y 原始库存和 active bin / fee 参数覆盖。库存变化不等于 LP 净流量。解码新增 tx_metrics：只统计 DECODED_UNVERIFIED 的原始事件，按 X/Y 分别累加成交原始量、LP 新增与撤出、调仓次数；不把 X/Y 或跨池单位相加，不推断缺失手续费。报告按交易 blockTime UTC 日聚合，缺失时间和部分/失败/待解码单列。所有衍生统计不消耗 RPC，不提供统计充分性或精确回放保证。旧数据库的历史快照/已解码交易没有 metrics，报告标记缺失，不伪造；后续可离线重算。采集频率锁定研究数据库，避免改变覆盖率分母。报告中的行情阈值是初始诊断规则，不是策略参数。

## 本地 Web 管理台

运行 `npm run dashboard`，访问 http://127.0.0.1:8791（可用 DASHBOARD_PORT 修改）。六个页面：总览、采集池、数据质量、RPC 额度、日志与导出、配置。支持网页配置池模式、池数、RPC、预算、归档和 Drive；研究身份在数据库建立后锁定。启动按钮需确认，会启动 supervisor；停止通过当前 supervisor 实例的停止请求文件处理，重开管理台仍可停止由 supervisor 管理的采集。直接 npm run collect 的进程须在其终端停止。不要同时启动两个进程。退出 Dashboard 不停止采集；macOS 可用 caffeinate -i npm run dashboard。

状态每10秒刷新，数据质量使用每小时的报告，明确显示报告时间，不填充模拟数据。只监听 loopback，固定 Host、同源写请求及随机 action token；不提供远程部署或多用户认证。真实运行/UI 浏览器验收仍待完成。

## Google Drive 同步与 Colab

可选本地挂载目录同步：设置 archiveEnabled=true、driveSyncEnabled=true、driveRoot（已有专用目录的绝对路径），并创建 opt-in 标记文件。每小时归档成功后只同步已校验的 Parquet 与 manifest；默认关闭，不自动上传。统一发布至 datasets/<study>/<pool>/<UTC day>/<revision>，每个 study 生成 catalog.json。详见 [数据生产契约](docs/data-warehouse.md)。采集器不依赖 Colab 或研究项目；[独立消费者读取示例](docs/colab.md) 仅供后续使用。未发布的残缺文件自动隔离至 .quarantine，复用完整临时文件并原子改名发布；已发布文件异常拒绝覆盖。同步采用本机 flock 单写者（macOS/Linux），不能跨设备协调。不提供云端上传完成保证。研究端必须显式选择 revision，不能自动拼接多个版本。

## 研究周期收尾（P06）

达到数据库固定 endsMs 后不再新增 RPC 请求；快照/REST 返回晚于截止时间不写入观测。先离线解码已提交 watermark 的全部待处理交易，再按研究日期范围归档（包含最终部分 UTC 日），然后同步已启用的 Drive。状态写入 meta.finalization 和报告，阶段 DRAINING / ARCHIVING / SYNCING，最后 FINALIZED_WITH_UNVERIFIED_TAIL、INCOMPLETE 或 RETRY_REQUIRED。最终 slot 未额外查询，未提交窗口和尾部缺口显式记录，绝不宣称链上完整。最后日期的 blockTime 是秒级精度，以毫秒截止向上取整为秒边界；不能证明墙钟精确归属。手动停止或额度/磁盘提前停止不冒充自然到期；重启已到期数据库只收尾，无需 RPC URL。失败可重新运行 npm run supervise；归档关闭则报告 INCOMPLETE。Drive 仅本地校验，不声明云端完成。Python 子进程 20 分钟超时，停止信号后终止；实际长跑性能待测。

## 边界及下一步

默认仍为标准 RPC；已实现可选 Alchemy 批量交易模式，尚待真实池验证。高活跃池可能耗尽每日预算或使分页落后；需要 24h 实测。标准增量索引固定窗口并持久化分页，未能找到边界明确失败，不能声称历史完整。第一次 finalized anchor 是链上边界，不保证墙钟精确。Block order 存原始证据；离线增量解码 Swap/Swap2Evt、Add/Remove/Rebalancing、部分仓位事件，未知 CPI、缺失日志/调用数量不符记录为 gaps，未实现逐 Bin 回放。仅同一 context 的完整 bitmap 标记数组，超过 100 账户显式失败，不跨 slot 拼接。已增加同 slot LbPair 静态/动态手续费原始参数；已实现可选每日 Parquet 归档，已增加基础市场状态覆盖，已实现本地 Web UI 基础版，已实现可选 Drive 挂载目录同步与独立 reader，尚未真实挂载验收。进程监督已实现基础版本，尚待长期实测。先做数据可靠性，再扩展 UI。实际数据、RPC 额度与运行性能未实测。CI 使用合成测试，不证明真实接口可用。

来源：MeteoraAg/dlmm-sdk commit 1532e540db41ac405dbf4c5bb2ddfceaa1f98ff1，IDL Git blob 6715f5cf19dffa8651a185ac0dd823218c6a2a75；bitmap、bin-version、market-api 复用自 dinnelthai/autoresearch-dlmm commit bc836aeab6d9b53d211f656bd9c0364c7b515a8f。协议 PDA seed 参考上游 derive.ts 和 binArray.ts。

## 基础磁盘检查、预算及研究隔离（P11–P13）

磁盘只保留原有最低剩余空间检查（默认2 GiB）和归档前检查，不扩展独立磁盘管理。不会自动删除原始数据。预算首次启用及重启配置变化写入 budget_history，保留旧/新限额、已消耗额及日期；不重置用量，不自动增加额度。报告区分 active 与 configured，预算仅在启动时生效。每个研究的独立预算不代表账户全局限额，用户须统筹共享账户。

默认 data/collector.sqlite 仍使用 data/archive 和 data/reports。其他数据库（如 data/study02.sqlite）使用 data/study02.sqlite.study/archive 和 reports。旧非默认数据库曾使用共享目录的归档不自动迁移，需重新导出并核对；原目录保留。启动时冻结本次运行的配置供归档子进程使用，停止后清理快照；请停止后编辑配置。数据库路径限定 data/ 下 .sqlite 文件，目录及文件名仅字母数字、下划线、连字符。不同研究不共享本地归档、报告或缓存。

## 动态池发现（D01/D02，选池计划阶段）

    npm run discover -- config.json

通过 Meteora 官方 GET /pools 按 volume_1h:desc 获取前100个非黑名单候选，客户端检查 TVL、24h/1h 成交量、创建时间、手续费与 token 地址，按1h成交量、1h手续费、TVL排序。config.json 的 pools 在计划中视为固定池，discovery.maxActive 默认5，动态席位为剩余名额。初始阈值见 config.example.json。无需 RPC URL，不修改 SQLite 或现有采集配置。

可选第二参数为当前实际活动池 JSON 数组，每项 pool、enteredMs、coldStreak、lastObservedMs；输出 plan.observedActive 是观察状态更新，不代表切换已执行。候选外的动态在采池查询详情；接口失败不计冷却，低于准入且至少6小时、连续3次有效观察、存在更高1h成交量候选才建议替换。默认观察间隔300秒，重复过快不计数，超出两倍间隔重新计数。discover 命令始终只输出一次计划，不自动轮询、增减池、启动付费RPC或改写研究身份。官方 API 文档 https://docs.meteora.ag/api-reference/dlmm/pools/pools 。真实 REST 可用性需本机验收。

## 动态采集模式（D03/D04）

新研究数据库设置 dynamicPools=true，pools 为固定池列表（可为空），discovery.maxActive 为并发上限。启动命令不变；自动每5分钟发现候选、增加或替换，所有池共享本研究 RPC limiter、额度和 SQLite。原 fixed 模式默认不变，不能原地转换固定研究。动态选池配置在研究开始后锁定。替换先停止旧池新增任务并等待在途调用结束；若存在已持久化交易窗口，则复用原采集器补做一批（最多2页、配置交易上限不超过100；批量 API 页大小仍为100），不打开新窗口。未完成则恢复旧池并延迟替换；退出前离线清理解码积压。发现接口整轮失败时清零连续低活跃判定。重新加入使用新 finalized anchor，保留原始记录和首次 anchor，不回补停止期间数据。实际采集区间保存在 pool_intervals；退出 watermark 不代表链上最终 slot。质量按有效区间计算，不跨空档构造市场窗口。归档只生成实际活动日（加上研究范围内已提交交易的 UTC 日期）；Drive catalog 使用稳定研究 ID 并追加已采池及区间。动态 mode 仍需真实接口及本机联调；新配置默认开启，初始 maxActive=2，可按预算调整。研究结束后不再请求 RPC，关闭活动区间并离线收尾。固定模式路径与 catalog 不变。
