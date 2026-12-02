# 当前 FlexComp 拓扑

2026-11-18：Server 已迁移到 skv-node2（10.0.0.62），逻辑内存节点 ID 仍为0。
CN仍为node6/4/3/7，逻辑ID依次1/3/5/7，主控仍在node7。
默认每CN 64线程、全局LOAD 1亿、RUN scan-only 100万次请求、zipfian、Server预注册批量160GiB。

在node7执行：

```bash
cd /home/kvgroup/zgh/FlexComp
bash test.sh --check
bash test.sh --smoke
bash test.sh
```

停止当前任务使用 `bash /home/kvgroup/zgh/FlexComp/kill_cluster.sh`。
新运行的parameters.json记录物理拓扑。旧node1运行的历史summary.json和统计文件保留原内容；若需重新采集旧运行，使用`.migration/server-node2-before-20261118/`下保存的旧工具。
node2的引擎源码从node1对应目录复制并独立编译，没有把四CN的不同源码版本互相覆盖。
历史MIGRATION.md和STATS.md中的node1验证记录仍描述当时拓扑；当前拓扑以本文件及parameters.json为准。

2026-11-18：参与运行的node2/6/4/3/7均改为value默认400B、FlushBuffer物理槽8MiB，现有边界检查保留。Server预注册批量160GiB、每CN64线程不变。启动日志[FlexCompConfig]是实际编译参数核对依据。

2026-11-19：关闭jump count/consolidation默认日志，新增每次scan的RDMA Read统计；当前tiering_max_level=2、jump_count_threshold=50000，整理策略未改。
