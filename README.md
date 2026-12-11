# Kafka magic=2 日志段工作台（Log Segment Workbench）

一个用于安全检查、**格式升级**与压实 Kafka 日志段（`.log`）的工具。消息
格式升级后，老分区活跃段往往是**混合段**：前半截仍是 magic=1 旧消息
（`Message`），后半截才是 magic=2 批次（`RecordBatch` / `DefaultRecord`）。
本工作台可以直接挂载这种混合段、查看批次与已提交键值，并把它安全升级为
纯 magic=2 段后再压实。坏批次会中断 Kafka 恢复、直接压实又会破坏未读位点
与在途事务；本工作台把“分析 → 规划 → 安全导出”做成显式、可审计的流程，
并提供网页界面与命令行。

## 能力范围与约束

- 支持 **magic = 2** 批次与 **magic = 1** 旧消息；单批 / 单条包装
  **≤ 8 MiB**；压缩仅支持 **无压缩 / gzip**。
- 所有记录必须带 **非空键**（空键/`null` 键按致命错误拒绝）。
- 旧消息一律按**非事务数据**处理；只接受无压缩或 gzip 包装，校验其
  **CRC32**（magic=2 批次仍校验 CRC32C）。
- 解析是防御式的：遇到损坏条目即停止，并给出**批号、偏移、字节位置和
  机器可读原因**；进程保持存活、已挂载状态不被修改。
- 提供确定性样本：交错事务/墓碑合法样本、合法混合 magic=1/2 段与纯旧消息
  段，以及坏魔数、CRC 失配、越界、位移倒挂、坏控制批、断尾、gzip 损坏、
  旧消息出现在 v2 批之后、旧包装内外位移对不上、旧消息断尾等样本。

## 混合 magic=1/2 段的挂载规则

- magic=1 条目只允许出现在段首：一旦解析过 magic=2 批次再遇到 magic=1，
  报 `LEGACY_MESSAGE_AFTER_V2_BATCH`（含位置与偏移）。
- gzip 包装逐条解开内部消息：内部消息必须是 magic=1、无嵌套压缩、键非空；
  内部相对位移必须是连续的 `0..n-1`，与包装外位移按
  `绝对位移 = 外包装位移 - (内部条数 - 1) + 相对位移` 对齐，任何断裂报
  `LEGACY_OFFSET_MISMATCH`。
- 包装内外任一 CRC32 不符报 `CRC32_MISMATCH`；不支持的压缩报
  `UNSUPPORTED_COMPRESSION`；gzip 解压失败报 `GZIP_DECOMPRESSION_FAILED`；
  断尾（头部不全或声明长度超出文件）报 `TRUNCATED_TAIL` /
  `BATCH_OUT_OF_BOUNDS`。
- 时间戳类型沿用旧消息属性位：`LogAppendTime` 包装的内部记录统一采用包装
  时间戳，`CreateTime` 保留每条内部时间戳。
- 旧消息批次在批次视图中标注 `magic=1`，在已提交键值视图中按普通已提交
  数据参与最新值计算。

## 升级导出（混合段 → 纯 magic=2）

- magic=2 批**逐字节保留**，不重新封装修 CRC。
- 每个 magic=1 gzip 包装转换成**一个** magic=2 批（内部记录全部保留）。
- 连续的无压缩旧消息合并成**尽量少**的 magic=2 批，单批不超过 8 MiB；
  若加入下一条会让任一消费组待读位移落在合成批**内部**，则提前封批，
  使新批从该位移开始——这样后续压实时合成批永远不会被当成跨界批留下。
- 每条记录保留**原位移、键值、时间戳与时间戳类型**；升级段重新挂载后
  沿用原位点，记录集合与已提交键值与原分区完全一致。
- 含旧消息的段**拒绝直接压实**（`LEGACY_FORMAT_REQUIRES_UPGRADE`），
  升级后的纯 v2 段即可正常压实。

## 事务可见性规则

同一生产者（producer id）：

- 仅当同 epoch 的事务收到 `COMMIT` 控制标记时，其数据才进入已提交视图。
- 更高 epoch 出现后，旧 epoch 的已提交数据标记为 `SUPERSEDED`（不可见），
  迟到的旧 epoch 批次另产生非致命告警 `LOW_PRODUCER_EPOCH`。
- `ABORT` 的事务数据标记为 `ABORTED`，不可见。
- 没有控制标记的在途事务标记为 `PENDING`，不可见。
- 普通（非事务）数据始终按已提交处理；墓碑在键值视图中保留展示。

## 安全压实规则

压实上界 = min（最早消费组待读位移，所有跨界或未决事务的首偏移）。

- 仅处理**完全位于上界之前**的批次；上界及之后为尾批，原样保留。
- 上界之前删除作废事务（ABORTED / SUPERSEDED / PENDING 的数据）。
- 同键只保留**最高偏移的已提交非墓碑**记录；更晚的墓碑会把该键整体删除。
- 空事务（无存活数据）连同其 `COMMIT` 标记一起删除。
- **未删减批与尾批逐字节复制**；删减批重新封装修复后的批次，保留原基偏移
  与头部字段（producer id/epoch/sequence、时间戳、leader epoch 等），
  仅重算 length、lastOffsetDelta、maxTimestamp 与 CRC32C。
- 导出文件可再次导入，解析无致命错误且偏移严格递增。

## 内存与下载保证

- 段文件以 `mmap` 零拷贝持有；批次只保留文件位置（3 个整数），头部字段
  按需读取，恢复阶段逐条流式校验、不缓存记录。
- 32 MiB 段（约 10 万个小批次）解析 + 压实的 `tracemalloc` 峰值增量
  **小于 16 MiB**；同等规模的混合段升级同样保持在该上限内（见
  `tests/test_workbench.py::MemoryTests`）。
- 压实作业导出为独立文件；**修改消费组位点或卸载分区都不会中断正在进行
  的下载**。下载支持 HTTP Range（断点续传），按 1 MiB 分块流式传输。

## 快速开始（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

数据（样本、上传、挂载、导出作业）持久化在命名卷 `workbench-data`。
运行时只依赖 Python 3.11 标准库，无需联网安装第三方包。
可选安装 `requirements-accelerated.txt` 中的 `google-crc32c` 以加速 CRC。

## 本地运行（无 Docker）

```bash
pip install -r requirements.txt            # 实际为空依赖
PYTHONPATH=. python -m app.server \
  --host 0.0.0.0 --port 8080 \
  --data-dir ./data --sample-dir ./data/samples
```

## 命令行

```bash
# 生成全部样本
PYTHONPATH=. python -m app.samples_cli --output-dir ./data/samples

# 检查一个段（打印致命错误、批次状态、已提交键值）
PYTHONPATH=. python -m app.cli inspect path/to/segment.log

# 升级混合段为纯 magic=2（可重复指定各消费组待读位移）
PYTHONPATH=. python -m app.cli upgrade segment.log upgraded.log \
  --unread-offset 16 --unread-offset 42

# 按最早待读位移 16 安全压实（纯 magic=2 段）
PYTHONPATH=. python -m app.cli compact segment.log compacted.log \
  --unread-offset 16
```

## HTTP API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 存活探针 |
| GET | `/api/samples` | 样本清单 |
| POST | `/api/samples/{name}/mount` | 挂载样本分区 |
| POST | `/api/uploads` | 上传 `.log`（multipart 或原始字节）并挂载 |
| GET | `/api/mounts` / `/api/mounts/{id}` | 挂载列表 / 详情 |
| GET | `/api/mounts/{id}/batches` | 批次视图（含状态与告警） |
| GET | `/api/mounts/{id}/kv` | 已提交键值视图 |
| GET | `/api/mounts/{id}/transactions` | 事务视图 |
| GET | `/api/mounts/{id}/plan?group=default` | 压实计划预览 |
| PUT | `/api/mounts/{id}/groups/{group}` | 设置待读位移 `{"offset":N}` |
| POST | `/api/mounts/{id}/compact` | 创建压实导出作业 |
| POST | `/api/mounts/{id}/upgrade` | 升级为纯 magic=2，并挂载为 `{id}-upgraded`（沿用原位点） |
| GET | `/api/jobs` / `/api/jobs/{id}` | 作业列表 / 详情（`kind` 区分 compaction / upgrade） |
| GET | `/api/jobs/{id}/download` | 下载压实 `.log`（支持 Range） |
| DELETE | `/api/mounts/{id}` | 卸载分区（不影响进行中的下载） |

## 代码结构

```
app/
  crc32c.py      纯 Python CRC32C（可选 google-crc32c 加速）
  codec.py       magic v2 批/记录编解码、零拷贝 Batch、gzip
  legacy.py      magic=1 旧消息编解码、零拷贝 LegacyBatch、gzip 包装
  segment.py     防御式混合段解析、CRC 校验、事务分析
  upgrade.py     混合段流式升级为纯 magic=2（流式、有界内存）
  compaction.py  压实上界、动作规划、流式安全导出
  samples.py     合法与损坏样本生成器（含混合段与坏旧消息样本）
  store.py       挂载/消费组/作业的线程安全注册表
  server.py      标准库 HTTP API + 静态网页
  cli.py         命令行 inspect / upgrade / compact
  web/index.html 单页工作台界面
tests/           unittest 端到端测试
scripts/         容器入口
```

## 测试

```bash
python3 -I -m unittest discover -s tests -v
```

覆盖：varint/CRC 向量、编解码往返、旧消息 CRC32 与包装内外位移校验、
混合段挂载与已提交视图、升级记录/键值一致性与待读位移不跨界、升级后再
压实、全部损坏样本原因、事务可见性与低 epoch 告警、压实上界/删除/去重/
空事务/逐字复制、重导入一致性、HTTP 上传与 Range 下载、卸载不中断下载、
32 MiB 段解析/压实/升级内存增幅上限。
