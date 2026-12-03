# FlexComp: Decoupling LSM Compaction for Disaggregated Memory

FlexComp is the research prototype for our FAST '27 work. It is an LSM-tree
key-value store for write-intensive workloads on RDMA-enabled disaggregated
memory.

## How compaction works

Compute nodes merge sorted key metadata in parallel and install a virtual
sorted table whose entries point to records on the memory node. The merge
can finish without fetching their values over RDMA.
When fragmentation or obsolete records build up, a compute node sends a
copy plan to the memory node. The memory node follows that plan with local
memory copies. Deferring those copies saves work on the write path, at the
cost of more RDMA reads during scans or more memory occupied by stale records.

## Build on the lab cluster

Use Linux with a C++17 compiler, CMake, the libibverbs and libnuma development
libraries, and Python 3.8 or newer. The launcher expects at least two RDMA devices on
each node, `numactl` on the memory node, and working SSH from `skv-node7`
to the other node aliases.

Use `/home/kvgroup/zgh/FlexComp` on all five nodes. For a fresh deployment,
clone into that path with the submodules.

```bash
git clone --recurse-submodules https://github.com/GrahamZhao/FlexComp.git /home/kvgroup/zgh/FlexComp
cd /home/kvgroup/zgh/FlexComp
bash build.sh
```

Build on each node. The script produces `build/Server`, `build/ycsbc`, and
`build/db_bench`. The launcher uses `Server` on `skv-node2` and `ycsbc` on
`skv-node6/4/3/7` in that order. The two lines in
[`connection.conf`](connection.conf) list the compute node addresses followed
by the memory node address. To port the launcher to another cluster, update
the hosts, paths, and expected addresses in
[`scripts/flexcomp_cluster.py`](scripts/flexcomp_cluster.py) and the shell
wrappers along with `connection.conf`.

## Run from skv-node7

```bash
cd /home/kvgroup/zgh/FlexComp
bash test.sh --check
bash test.sh --smoke
```

`--check` checks the deployment, binaries, RDMA devices, SSH, and whether
the memory node's TCP port `19843` is free. It does not start the benchmark.
`--smoke` runs one thread per compute node, with 10,000 global preload
operations and 10,000 scan requests. It starts with an 8 GiB memory
registration batch. A plain `bash test.sh` runs the full benchmark by
default, with 100 million preload operations and a 160 GiB registration batch.
The server can register additional batches during a run. Use `bash kill_cluster.sh` from
`skv-node7` to stop a launcher run.

Start with `runtime/<run-id>/parameters.json` and `summary.json` on
`skv-node7` to find the settings and outcome. Each node keeps its own
`runtime/<run-id>/<case>/program.log`. See [Launcher](LAUNCHER.md),
[Topology](TOPOLOGY.md), and [Metrics](STATS.md) for details.

## Where to read the code

| File | What to look for |
| --- | --- |
| [`scripts/flexcomp_cluster.py`](scripts/flexcomp_cluster.py) | Cluster checks, launcher defaults, and log locations |
| [`benchmarks/ycsbc.cc`](benchmarks/ycsbc.cc) | Benchmark inputs and load/scan entry points |
| [`db/db_impl.cc`](db/db_impl.cc) | Metadata merges, consolidation triggers, and garbage collection |
| [`table/byte_addressable_RA_iterator.cpp`](table/byte_addressable_RA_iterator.cpp) | Lazy value reads and RDMA scan batching |
| [`memory_node/memory_node_keeper.cpp`](memory_node/memory_node_keeper.cpp) | Memory node request handling and execution of copy plans |
