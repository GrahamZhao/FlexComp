# FlexComp 统计说明

在 node7 照常运行 `bash test.sh`，每轮会自动保存所有节点的统计与集群汇总。

## 本次新增的计数口径

| 字段 | 含义 |
| --- | --- |
| `metadata_merges_completed` | 成功返回并安装结果的 metadata merge 父任务数；多个 subcompaction 不重复算 |
| `consolidation_triggers` | 实际投递的 consolidation 任务数；一次 group 调度只算一次 |
| `consolidation_triggered_tables` | 上述调度涉及的输入虚拟表总数 |
| `consolidations_completed` | 成功安装整理结果的输入虚拟表数量；一个输入表拆出多份 SGL 仍算一次 |
| `sgl_tables_prepared` | consolidation 预处理构造并准备发送的 SGL 表数量 |
| `kv_entries_prepared` / `sgl_entries_prepared` | 所有预处理 SGL 覆盖的 KV 数 / 合并连续地址后的段数 |
| `kv_entries_acknowledged` / `sgl_entries_acknowledged` | 已收到内存节点拷贝完成确认的 KV 数 / SGL 段数 |
| `memory_totals.mn_data_memcpy_calls` | 内存节点实际完成的数据段 memcpy 次数，不含索引、filter 或 RPC 拷贝 |

每份 SGL 的 `sgl_preprocess` 事件含 `source_table`、`output_table`、`consolidation_id`、`kv_entries`、`sgl_entries`、`saved_memcpy_calls` 和 `data_bytes`。例如 KV=10000、SGL段=2500，逐KV拷贝基线需要10000次，合并后需要2500次数据拷贝，可少做7500次，减少75%。这个例子仅说明计算方式，并非实测结果。

KV 指保留的 internal-key/index 条目；不是跨版本去重后的唯一 user key。SGL 分块边界不跨越合并；每次拆分重新计数。总节省率用汇总后的 KV/SGL 总数计算，不对各表比例取简单平均。

`prepared` 是发送前的计划量，`acknowledged` 是内存节点已确认的物理工作量，`consolidations_completed` 还要求 VersionEdit 安装成功。这三个阶段分开统计，不把失败或在途请求当作已成功完成。

内存端在一份 SGL 的数据拷贝循环完成后统一提交该份计数；还在执行或在循环中异常退出的一份 SGL，可能尚未体现在最后快照中。

`started`、`failed`、`inflight` 辅助判断退出时是否仍有后台工作。空表和已失效元数据在实际整理前跳过，因此调度数可以大于 started。程序被强杀或 abort 不执行结束计数，会保留 inflight。所有值是进程累计快照，统计功能不更改原有触发阈值或强制等待所有后台任务排空。

可直接通过 `db->GetProperty("TimberSaw.flexcomp-stats", &json)` 读取当前进程快照；多 shard DB 只读取一次全局计数。手动启动程序时可设置 `FLEXCOMP_STATS_FILE` 保存 JSONL；未设置时逐事件写到 stderr，benchmark 启动和结束会在 stdout 输出 `[FlexCompStats]` 快照。

## 文件与自动汇总

Deploy the updated `flexcomp_cluster.py` and `summarize_flexcomp_stats.py` together
under `/home/kvgroup/zgh/FlexComp/scripts` on all five nodes. The existing
`test.sh` and `kill_cluster.sh` entry points remain compatible. This patch does
not change benchmark arguments, node assignments, or the launch/stop locks.

Each worker sets `FLEXCOMP_STATS_FILE` to its own
`runtime/<run>/<case>/flexcomp-events.jsonl`, for both clients and the memory
server. Once the business process ends, the worker validates event lines and
saves the last valid complete cumulative snapshot in `flexcomp-stats.json`.
It records `missing`, `error`, or `partial` when metrics are absent or malformed.
An older program that produces no events can still finish its benchmark
successfully; missing statistics do not change its return code.

After case cleanup, the controller collects all five process snapshots into
`runtime/<run>/<case>/flexcomp-cluster-stats.json` on node7 and attaches the same
object to the case entry in `runtime/<run>/summary.json`. Failed/interrupted
cases also attempt statistics collection after cleanup.

To collect a case again from any machine with SSH access to all five aliases:

```bash
python3 summarize_flexcomp_stats.py \
  --run 20261118-120000-abcd1234 \
  --case 01-zipfian-insert-only-t1 \
  --output flexcomp-cluster-stats.json
```

The script reads `flexcomp-stats.json` using SSH on nodes 1, 6, 4, 3, and 7,
prints JSON to stdout, and optionally writes a local copy. Its exit status is
0 when metrics are complete, 2 when they are missing/partial/inconsistent.
This is a metrics status and does not revise the benchmark's exit status.

`compute_totals` sums the four CN snapshots exactly once; `memory_totals` is
the independent MN snapshot. They are never added together. For incomplete CN
coverage, `compute_totals` and `derived` are null. Available observations remain
visible under `available_compute_totals` and `available_compute_nodes`, with
per-node errors in `nodes` and `issues`. Parse errors, including a truncated
last line, preserve the preceding valid snapshot as partial evidence.
The C++ `schema_version=1`, `scope=process_cumulative_snapshot`, and
`event_sequence` fields are validated/preserved. Reported inflight totals are
retained and checked against started − completed − failed. Nonzero
`stats_log_errors` marks the process snapshot partial because event data may
have been lost.

Derived metrics use acknowledged CN operations:

| Output field | Formula |
| --- | --- |
| `saved_memcpy_calls` | acknowledged KV entries − acknowledged SGL entries |
| `saved_memcpy_ratio` | saved calls / acknowledged KV entries |
| `kv_entries_per_memcpy` | acknowledged KV entries / acknowledged SGL entries |
| `consolidation_triggers_per_metadata_merge` | trigger count / completed metadata merges |
| `consolidations_completed_per_metadata_merge` | completed consolidations / completed metadata merges |

All zero-denominator ratios are null. `compute_inflight` and each node's
`inflight` report started − completed − failed for metadata merges and
consolidations. The scope is a **cumulative process snapshot**; zero inflight
alone does not prove that no background tasks remain queued.

Raw `sgl_preprocess`, `sgl_acknowledged`, and `mn_sgl_copied` events remain in
JSONL for detailed tracing. CN events use `node_id`, and corresponding MN
events use `compute_node_id` with `output_table`; the summary does not add the CN's
acknowledged copy count to the MN's actual copy count. If the last snapshot was
written before process termination, the summary reflects that observation,
not an inferred later value.


正常 launcher 在五节点 metrics 完整时，会额外打印 metadata merge、consolidation、acknowledged KV/SGL、减少的 memcpy 次数和比例、MN 实际 memcpy 以及 inflight。零分母显示 N/A，不替换成 0。

每个 worker 结束后还会生成 `sgl-preprocess.csv`，仅导出 `sgl_preprocess` 事件的 planned（预处理计划）口径；不混入 `sgl_acknowledged` 或 MN 事件。同一进程内同一 consolidation/source/output table 的重复记录只保留一次。`saved_memcpy_ratio` 为 planned saved/kv，分母为零时 CSV 单元格为空。损坏行会跳过并报告 partial，完整性仍应结合 `flexcomp-stats.json` 判断。CSV 导出状态记在 `exit.json` 的 `sgl_preprocess_csv`，导出失败不影响业务退出码，也不修改或删除原始 JSONL。


## 已完成的验证

五台机器均重新编译通过。常规 `test.sh --smoke` 运行成功，正常输出零计数及分母为零时的 null/N/A。跨两个 C++ 编译单元与 8 个并发生产线程验证了进程级单例及无丢计数；Python 汇总验证覆盖缺失/损坏日志、CN/MN分开计数、零分母及CSV导出失败不改变业务返回值。

非零集成验证使用独立 `flexcomp_stats_probe` 可执行文件，生产 `ycsbc` 和默认策略未改。验证程序设单shard、关闭subcompaction、jump阈值1、garbage阈值0，并在前台完成后有界等待后台，再追加一次节点同步，避免较早完成的CN断开连接影响其他CN。注意当前写入路径按 `MEMTABLE_SEQ_SIZE=153846` 切换memtable，试图仅调整Options.write_buffer_size并不能缩小这个路径的flush阈值。

成功验证run：`20261118-145408-e10f77a2`，全局200万preload加200万insert。测得metadata成功5次、consolidation调度及成功各5次，148份SGL，KV共1999998条，SGL段共971097；MN实际数据memcpy也是971097次。相对逐KV拷贝，少1028901次（51.4451%）。这些是验证配置的结果，不是默认策略的性能结论。验证结束时metadata和consolidation的inflight均为0，所有CN正常退出，MN已清理。

逐事件求和、逐表CSV行数、CN acknowledged与MN实际计数已经互相核验一致。原始验证日志保存在五台各自的 `runtime/20261118-145408-e10f77a2/01-zipfian-insert-only-t1/`。
