# 数据仓库生产契约 v1

采集器独立负责：实时采集、持久化、事件解码、质量统计、每日 Parquet、同步与目录发布。任何研究计算、训练划分、GPU、模型与策略均在消费端，不是 collector 的职责。无需 Colab 即可完整运行生产端。

## 目录

    MeteoraResearch/
      .meteora-collector-sync
      datasets/
        study-<startedMs>-<anchor hash>/
          catalog.json
          <pool>/<UTC day>/revision-<fingerprint>/
            manifest.json
            bin_snapshots.parquet
            pool_snapshots.parquet
            swaps.parquet
            liquidity_events.parquet
            transactions.parquet
            indexed.parquet

未来可单独增加 quality_reports、raw_backups 等目录；当前不上传原始数据库、配置、凭证或完整运行日志。每个 revision 独立完整，不能把同一个 pool/day 的多个 revision 合并。UTC 已结束日方可归档；晚到交易生成新 revision。当前目录是第一版数据生产契约，不依赖任何消费者。

## catalog.json

每个 study 一个目录索引，含 schemaVersion、study、startedMs、pool/anchor、revision 相对路径、manifest SHA256、六表文件哈希/大小/行数、sourceState 和 quality。只发布完整验证过的数据（自动增量可复用24小时内且文件元数据未变的验证记录）；同步全部成功后以同目录临时文件加替换方式更新索引。无变化时不重写；失败时保留上次索引，不能把它解释为当前所有文件仍然健康。源归档不得删除；如果已发布 revision 在下一次同步时消失，拒绝缩减目录索引并报告错误。数据完整性仍需独立验证；cloudUploadVerified=false 表示仅校验本地挂载，不承诺云端完成。多个设备不能同时向同一个 study 写入。

## 启用

保持本地 SQLite（WAL），安装 requirements-archive.txt；在真实 Google Drive 挂载目录下创建专用 MeteoraResearch 目录和内容为 ALLOW_PARQUET_ONLY 的 .meteora-collector-sync 文件。设置 config.json 的 archiveEnabled=true、driveSyncEnabled=true、driveRoot 为该专用目录绝对路径。手动归档：

    python3 archive/export.py --config config.json
    python3 archive/sync.py --config config.json

自动模式每小时归档成功后同步，日志包含 catalog 相对路径与 revision 数。目录中若已经存在 v0.8 的顶层 study-*，不会删除、迁移或覆盖；v0.9 从本地 archive 重新发布到 datasets/，旧副本由用户核实后决定如何处理。无需运行任何研究代码。

## 验收

检查实际 Pool、快照、交易、解码、质量指标、每日六表、manifest 与 catalog。检查 Drive 客户端上传完成，并从独立设备读取并核对文件哈希，才能认定云端已验证。真实 24h 采集及实际云端验收仍待完成。不要把合成测试视为真实数据。

## 修订与同步恢复（v0.9.3）

修订内容指纹 v2 基于实际原始/解码 blob SHA256、记录元数据、固定 schema、IDL 与指纹契约版本。不是重新解码后的逻辑语义哈希，也不能反推原始解码器版本。旧 v1 修订保留；第一次 v2 归档会生成新 revision。扫描每日源记录会增加磁盘读取量，P09 已加入增量缓存。同步同一研究数据库由本机 flock 互斥；完整临时文件可重用，残缺临时文件重传；未发布 revision 中旧损坏文件隔离到 .quarantine，正式 manifest 最后发布。已被 catalog 引用或已存在 manifest 的 revision 不自动修复/覆盖；缺失或损坏时停止并报告。隔离副本也可能被 Drive 客户端同步，占用额外空间，不进入 catalog。macOS/Linux 支持，实际 Drive 挂载的 rename 行为待联调。

## 最终部分 UTC 日

研究结束后 export.py --final 允许归档最后部分 UTC 日，manifest 含 fromMs、untilMs、partialUtcDay；指纹 v3 包含区间边界。sync.py --final 允许同步当日已截止部分分区，未到期不允许。日常任务不发布未截止日。最终报告标明待提交窗口、解码缺口和未验证尾部。云端完成仍需独立验证。

最终收尾逐一验证预期 pool/day 分区及归档 revision，并确认已配置 Drive 的本地校验回执中包含每个最终 revision；不能仅以文件数量或进程退出码判定成功。

## 自动增量校验

仅小时任务启用增量模式；按日变动追踪及24小时本地缓存减少重复 hash 和读取。缓存命中不是本轮全量哈希校验，输出 cachedPartitions/cachedRevisions/fullHashAudit 可区分。手动默认及最终收尾强制全量；不改变六表和 manifest 格式。缓存不是长期数据，删除即可重建。

本地路径隔离：默认 data/collector.sqlite 保持 data/archive；其他数据库使用 <db>.study/archive，报告同一研究根目录 reports。旧非默认库共享目录不自动迁移，需重导出核对。Drive 仍按 study identity 隔离，路径契约不变。

动态研究：catalog 增加 dynamicPools=true 与 poolIntervals，study ID 绑定 startedMs 和数据库持久化 epoch，不随 pool 增加改变。pools 记录所有曾采集池的首个 anchor，区间记录每次独立 anchor、entered_ms、exit_ms、exit_watermark 及进入退出原因。Parquet 六表不变，消费者必须按区间识别时间空档，不能将退出期间插值为连续样本。动态归档仅活动日期及研究范围内已提交交易的 UTC 日期。固定模式不变。

动态回归覆盖：加入、退出、再次加入新 anchor、旧窗口延期切换、活动区间覆盖率以及新增池后保持 catalog study ID。控制台总览显示所有已发现并实际初始化的池及在采/退出状态。
