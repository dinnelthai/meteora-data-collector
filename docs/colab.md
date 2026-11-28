# 本地 Drive 同步与 Colab 读取

1. 安装 Google Drive for desktop，选择自己的 Drive 目录（不使用公共共享目录）。
2. 在已挂载的 Drive 下新建专用目录，例如 MeteoraResearch。不要填项目目录或 data 目录。目录中创建名为 .meteora-collector-sync 的文本文件，内容为 ALLOW_PARQUET_ONLY。
3. config.json 配置 archiveEnabled=true、driveSyncEnabled=true、driveRoot 为该专用目录绝对路径。先安装 requirements-archive.txt。默认两个功能均关闭。
4. 每小时归档成功后同步，或手动运行 python3 archive/sync.py --config config.json。日志 LOCAL_COPY_VERIFIED 仅表示本地挂载目录内容校验通过，Drive 客户端云端上传进度需要另行确认。
5. 目录为 datasets/study-<startedMs>-<anchor hash>/<pool>/<UTC day>/revision-<fingerprint>。只传六张 Parquet 与 manifest；不会传 SQLite、.env、配置、原始交易或日志。若途中断开，已存在的正确文件及完整临时文件可复用；未发布 revision 的损坏文件自动隔离并重传。已发布 revision 损坏则拒绝覆盖，需人工核对。
6. 每个 study 的 catalog.json 提供 Pool / 日期 / revision / 文件哈希目录索引，详见 [数据生产契约](data-warehouse.md)。以下为独立消费端读取示例，不是采集启动要求。
7. 在 Colab 挂载自己的 Drive，克隆此仓库（固定所需版本），安装 requirements-archive.txt，再显式选择每日 revision。

Python 示例（Colab 中运行）：

    from google.colab import drive
    drive.mount('/content/drive')
    # 在克隆的仓库目录下：
    import sys
    sys.path.insert(0, 'archive')
    from pathlib import Path
    from reader import batches
    root = Path('/content/drive/MyDrive/MeteoraResearch/datasets/<study-id>')
    # 选择真实存在的 pool、day、revision；不自动挑最新。
    selection = [{"pool": "<pool>", "day": "YYYY-MM-DD", "revision": "revision-<fingerprint>"}]
    for batch in batches(root, selection, 'swaps', clean_only=True):
        # Arrow RecordBatch; 原始链上整数是字符串，不要转换为 float64 做精确会计。
        print(batch.num_rows)

每个 pool/day 只能选一个 revision。reader 校验全部六表哈希、行数、schema，再分批读取。clean_only 只排除有已知解码缺口的事件，不是完整性或交易收益证明。训练/验证/测试边界在研究端单独指定。该 reader 是 collector 独立读取接口，未修改 autoresearch-dlmm 的旧版 reader。无自动 GPU 任务。
