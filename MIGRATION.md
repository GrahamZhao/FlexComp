# FlexComp 部署记录

五台机器分别从本机 `/home/kvgroup/zqy/dLSM` 复制到本机 `/home/kvgroup/zgh/FlexComp`，保留各自源码和 Git 历史。未同步成单一代码版本，未修改原目录。未复制旧 build 缓存、历史 data、日志、PID 和 Codex 临时目录。新目录的 `build/ycsbc`、`build/Server`、`build/db_bench` 均按本机源码重新编译为 Release。

每台的 `.migration/source_manifest.json` 记录原目录、原 HEAD 和 438 个源码/头文件/CMake 文件的 SHA256。复制后逐文件核对全部一致。

| 节点 | 原 HEAD | 源码摘要前缀 | 新测试角色 |
| --- | --- | --- | --- |
| node7 | 0cefa3c | 9072e2b49ddb439c | 主控及计算端 ID 7 |
| node6 | 0ffba0a | a49771c38459e200 | 计算端 ID 1 |
| node4 | 0ffba0a | 9072e2b49ddb439c | 计算端 ID 3 |
| node3 | 0ffba0a | 9072e2b49ddb439c | 计算端 ID 5 |
| node1 | d5e8020 | d7dbb46f1f6e501a | 内存端 ID 0 |

在 node7 上运行：

```bash
cd /home/kvgroup/zgh/FlexComp
bash test.sh --check
bash test.sh --smoke
bash test.sh
```

停止本项目本轮任务：

```bash
cd /home/kvgroup/zgh/FlexComp
bash kill_cluster.sh
```

`--smoke` 默认 1 线程，全部计算节点合计 10000 次 preload 和 10000 次 insert，用来检查连接、屏障和基本读写，不覆盖完整规模性能、SSTable flush 或虚拟 compaction。正式模式保留原先的线程列表 `10 20 40 60 80`、`insert-only`、`zipfian`，preload 和 transaction 各 100000000 次。

新脚本默认 Server 预注册批量为 8 GiB。原值 160 是每次新增的预注册批量，不是总内存上限；源码在多客户端初始化时可能重复预分配。此调整仅涉及启动参数，未改存储引擎源码。需要显式指定时使用 `SERVER_MEMORY_GB=... bash test.sh`。正式大规模负载仍会消耗大量内存，小规模验证不代表完整负载一定适配可用内存。

每次运行结果位于五台各自的 `runtime/<run-id>/<case>/program.log`；node7 另有该 run 的 `parameters.json` 和 `summary.json`。新脚本只操作本项目记录且身份匹配的 PID；等待四个计算端全部成功后才进入下一轮。临时数据库通过 `TEST_TMPDIR` 留在当前 run 内，旧项目和全局 `/tmp/TimberSawtest-1000` 不受影响。

完整环境变量和行为说明见 `LAUNCHER.md`。如需以后重新构建，在每台运行 `bash build.sh`。源码仍使用 TimberSaw/dLSM 的内部名称，FlexComp 是新的部署目录。
