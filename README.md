# qsched —— 复用排序分片的小查询调度器

多个查询共享同一套**稳定排序后的分片**：查询的过滤条件、排序键、`K` 与并列
语义各自不同，但共享产物只负责提供“确定性的顺序”。在内存预算下，调度器按
收益分淘汰低收益共享结果；已经发给客户端的分页游标是可序列化的 offset
token，即使它依赖的共享分片被连临时文件一起回收，推进时也会透明重建并继续
返回逐行一致的结果。

用**同一份确定性输入**（默认 12,000 行 / 6 分片 / 固定种子）核对三种执行
方式下的并列行，并输出「读过的源行数」和「临时文件大小」：

| 场景 | 源行读取 | 临时当前 | 临时累计写入 | 临时峰值 | 内存淘汰 | 文件回收 | 重建 |
|---|---:|---:|---:|---:|---:|---:|---:|
| shared（共享） | 36,000 | 5.50 MiB | 5.50 MiB | 5.50 MiB | 0 | 0 | 0 |
| independent（独立执行） | 72,000 | 0 B（用完即删） | 11.00 MiB | 1.83 MiB | 0 | 0 | 0 |
| recycle（回收） | 72,000 | 5.50 MiB | 11.00 MiB | 5.50 MiB | 2 | 3 | 3 |

> 数字来自 `python3 demo.py`（seed=20261203）的一次运行；每行数据与
> 选择的 K 都是确定性的，重跑可复现。机器可读指标见输出中的 `[METRICS]`
> 行与 `qsched_report.json`。

## 快速开始

```bash
python3 demo.py                 # 全量核对（约 2~3 秒，纯标准库）
python3 demo.py --rows 1800     # 小规模快速跑
python3 -m unittest discover -s tests -v   # 10 个测试
```

`demo.py` 结束时 24 项核对全部通过才以退出码 0 退出；任何并列行不一致或
计量不变量被破坏都会 `FAIL` 并返回 1。

## 目录结构

```
demo.py                  # 入口：造数 -> 设计查询 -> 三场景 -> 逐行核对 -> 报告
qsched/
  model.py               # Query / KeySpec / TieMode / Cursor(token) / Page / RowRef / 事件
  ordering.py            # 方向感知比较 + OrderKey 全序键 + 分片内稳定排序 + k 路归并堆
  source.py              # CountingSource：分片读取与“读过行数”计量，全局 ord
  artifacts.py           # SharedArtifact：JSONL 排序分片、RESIDENT/SPILLED/RECYCLED 状态机、收益分
  scheduler.py           # Scheduler：签名分组复用、内存预算准入淘汰、回收、游标推进
  reference.py           # 朴素独立参考实现（oracle）与 K/并列语义
  workload.py            # 确定性数据生成 + 自动挑选落在大并列组内的 K
  scenarios.py           # shared / independent / recycle 三个场景驱动
  report.py              # 表格与 JSON 报告
tests/test_qsched.py     # 语义/共享/淘汰/回收/游标 token/端到端测试
qsched_report.json       # 最近一次 demo 的完整机器可读报告（运行后生成）
```

## 语义模型

### 1. 稳定排序与跨分片一致性

每行有全局唯一 `ord`（分片顺序 × 分片内位置）。一个排序签名
`((field, desc), ...)` 的全序键是：

```
(各排序键按方向比较, ...)  +  ord 升序
```

因此：

* 每个原始分片被单独稳定排序后写成 JSONL（`{"ord","shard","row"}`）；
* 查询扫描时用堆对 6 个有序分片做 k 路归并，跨分片的同分并列行也按 `ord`
  裁决；
* 共享、独立、回收三条路径以及朴素参考实现使用同一个 `OrderKey`，顺序逐行
  一致——测试用手工构造的跨分片并列数据锁定了这一点。

### 2. K 与并列语义不同

共享的只是“排序后的顺序流”；`K` 和并列如何处理在查询侧施加，有两种模式：

* `exact_k`：稳定顺序下严格返回前 K 行。K 落在并列组内部时，只有 `ord`
  最小的若干并列行入选，其余被截断（demo 中 Q1 的 K=5 切在 122 行的
  `score=100` 并列组里，只返回前 5 行）。
* `include_ties`：K 只用于定位分界——取第 K 个通过过滤的行的排序键，返回
  **整个并列组**（结果行数可能 > K；Q2 用 K=12 定位同一个 122 行组，返回
  全部 122 行）。

过滤条件在归并扫描时逐行求值，所以同一套排序分片可以服务不同过滤
（例如 `score DESC` 签名同时服务 Q1 `region=='E'`、Q2 同过滤的并列展开、
Q5 `region=='W'`）。

### 3. 签名即复用单位（一个刻意的取舍）

复用键是**完整排序签名**（含方向），不是“字段有重叠就复用”。例如
`(score DESC, name ASC)` 的分片不能直接服务只按 `score DESC` + 稳定 ord
排序的查询：同分内的次序被额外的 `name` 键改变了，会破坏 `exact_k` 在
K 边界的行选择。前缀重叠只在签名完全相同（或有效全序相同）时才共享；
这保证任何复用都不改变查询声明的顺序与并列语义。

## 内存预算、收益淘汰与游标恢复

`SharedArtifact` 有三个状态：

```
BUILD ──> RESIDENT   排序分片行驻留内存（按紧凑 JSON 字节计入预算），
                    同时落盘为 JSONL 临时文件
            │ 驻留量超过 memory_limit_bytes
            ▼ 按 benefit_score 升序淘汰
         SPILLED     释放驻留行，扫描直接读临时文件（游标无感知）
            │ 回收策略 / reclaim_lowest_benefit(delete_files=True)
            ▼
        RECYCLED     临时文件删除、产物不存在
            │ 旧游标再次 next_page() -> ensure_available()
            └──> 重读源分片（source_rows_read 再计数）→ 重排 → 重写临时文件
                  → RESIDENT，游标从 token 中的 offset 继续切片
```

收益分（单位：可避免的源行处理量）：

```
benefit = planned_users × 分片总行数 + 实际共享命中次数 × 分片总行数
```

回收场景的脚本化流程（`qsched/scenarios.py:run_recycle`）：

1. 6 个查询各取**第一页**，游标以 base64 JSON token 形式交给“客户端”
   （token 含 `qid / offset / page_size / total`）；
2. 内存预算约为 2.5 个产物大小：第三个签名入场时自动按收益淘汰
   `(score DESC, name ASC)` 产物到 SPILLED（事件 #1）；
3. 按收益从低到高**回收全部 3 个共享产物并删除临时文件**
   （`created_at` 单查询组 → `score+name` 2 查询组 → `score` 3 查询组）；
4. 用 `Cursor.from_token(token)` 恢复 6 个旧游标并逐页推进到底；
   三个产物依次透明重建（事件 #5 是重建入场时的又一次预算淘汰）；
5. 核对六个查询的完整有序 id 序列在
   reference / shared / independent / recycle 四条路径上完全相等。

这也解释了回收场景的读数：初次构建 3 个签名读 `3×12,000=36,000` 行，
三次重建再读 `36,000`，合计 `72,000`；而无淘汰的共享场景只有 `36,000`。
淘汰/回收节省的是内存与磁盘占用，代价是重建时的重读——计量把这一代价
如实输出。

## 独立执行基线

`run_independent` 给每个查询一个私有 `Scheduler` 和私有临时目录：即使排序
签名相同也各自排序、各自写一套分片，跑完删除私有目录。因此源行读取为
`查询数 × 行数 = 72,000`，临时累计写入 6 套（11.00 MiB），而任一时刻
峰值只有 1 套（1.83 MiB）。它与朴素 `reference.py`（原生 `sorted` +
同一全序键）一起构成正确性基准。

## 输出与核对

* 控制台：工作负载表、三场景指标表、`[METRICS]` 机器行、回收事件流与阶段
  快照、每个查询的 K 分界并列组 id 明细、24 项 `[PASS]/[FAIL]` 核对；
* `qsched_report.json`：完整查询定义、焦点并列组、四路径输出、指标、事件
  与全部 check 结果；
* 临时文件保留在运行结束时打印的 `/tmp/qsched_run_*` 目录，可用
  `du -sh` / `ls -l` 直接核对文件大小与 JSONL 内容。

## 测试覆盖

`tests/test_qsched.py`（10 个用例，纯 `unittest`，也兼容 pytest）：

* 跨分片同分稳定次序、`exact_k` 截断与 `include_ties` 整组展开、多键与
  前缀顺序差异、过滤改变分界；
* 生成数据上三场景与朴素 oracle 逐行一致，且读数/回收/重建计量符合
  不变量；
* 内存预算淘汰后产物转 SPILLED，旧游标走落盘文件仍得到正确结果；
* 全量回收删除文件后，token 游标推进触发重建、源行读数翻倍且结果一致；
* cursor token 的 JSON/base64 往返；
* `demo.main()` 端到端返回 0 且报告 `all_passed=true`。
