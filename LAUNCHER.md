Current compiled defaults: key=24 B, value=400 B, FlushBuffer=8 MiB (2026-11-18).
Current Server: skv-node2 (10.0.0.62), logical MN ID 0. See TOPOLOGY.md.

# FlexComp cluster launcher

Deploy `test.sh`, `kill_cluster.sh`, and `scripts/flexcomp_cluster.py` at
`/home/kvgroup/zgh/FlexComp` on nodes 7, 6, 4, 3, and 2. Build each node's
binary in its own `FlexComp/build`. Start and stop from node7:

```bash
cd /home/kvgroup/zgh/FlexComp
bash test.sh --check
bash test.sh --smoke
bash test.sh
bash kill_cluster.sh
```

`--check` is read-only. It verifies paths, executables, dynamic-library
availability, connection configuration, RDMA device presence, SSH connectivity,
existing FlexComp processes, and whether node2 port 19843 is already listening.
It does not establish a connection to the benchmark's service port.

The connection file must contain these two lines, matching compute IDs
1, 3, 5, 7 and memory ID 0:

```text
10.0.0.66 10.0.0.64 10.0.0.63 10.0.0.67
10.0.0.62
```

The parser requires these exact two lines with single spaces and no blank
lines; a final newline is allowed. `THREADS` values must be in 1..80, matching
the current source's `MAX_THREAD_NUM`.

Defaults can be overridden with environment variables:

| Variable | Normal default | Smoke default |
| --- | --- | --- |
| `THREADS` | `64` | `1` |
| `WORKLOADS` | `scan-only` | `scan-only` |
| `DISTRIBUTIONS` | `zipfian` | `zipfian` |
| `PRELOAD_OPS` | `100000000` | `10000` |
| `TRAN_OPS` | `1000000` | `10000` |
| `COROS` | `4` | `4` |
| `SERVER_MEMORY_GB` | `160` | `8` |
| `SERVER_CPUS` | `0` | `0` |
| `TIMEOUT_SECONDS` | `86400` per case | `600` per case |

For example:

```bash
THREADS=10 PRELOAD_OPS=100000 TRAN_OPS=100000 TIMEOUT_SECONDS=1800 bash test.sh
```

`SERVER_MEMORY_GB` is the server's pre-registration **batch size**, not a total
memory limit. The source can allocate additional batches, including concurrent
allocation triggered by compute nodes. The production default is 160 GiB as requested on 2026-11-18; --smoke keeps an 8 GiB batch.
160 GiB can exceed currently available memory, and is not an allocation limit.
The full 100M-operation workload still requires substantial memory. A smoke
test does not establish that the full workload fits. The benchmark default value is now 400 bytes. The compatibility argv[8] is
still ignored; startup [FlexCompConfig] records the effective value and slot sizes.

Each run writes `runtime/<run-id>/parameters.json` and `summary.json` on node7.
Every node writes its own `runtime/<run-id>/<case>/program.log`, `process.json`,
`worker.json`, `exit.json`, and isolated `tmp/` directory. Existing
`FlexComp/build/entry.data` is moved to the case directory as
`entry.data.before` before launching a client. Log files and backups are retained
and need periodic user-managed cleanup. The launcher never deletes the old
`/home/kvgroup/zqy/dLSM` data or shared `/tmp/TimberSawtest-1000` directory.

A case succeeds only after all four clients exit with code zero and emit
`Benchmark Finished Successfully!`. The server is monitored during the run.
Timeout, client failure, server exit, Ctrl-C, and SIGTERM trigger cleanup.
Stopping checks the recorded PID, process start time, and executable path;
the launcher does not kill processes by name. A project lock prevents two
controllers, and a per-node lock prevents overlapping FlexComp workers.
Launch, process registration, and stop markers also share a per-node lock:
once a case or run is stopped, a delayed worker cannot start its business
process. Normal case cleanup does not prevent the next case in the same run.
An unreachable node leaves `runtime/active.json` intact so `kill_cluster.sh`
can be retried after connectivity returns.

The old CpuMonitor scripts are not invoked. Results, PID records, and CPU
monitoring output belonging to the old project remain independent.

Production default updated to SERVER_MEMORY_GB=160 on 2026-11-18. Smoke default remains 8.

Production thread default updated to one 64-thread case per compute node on 2026-11-18. Server batch remains 160 GiB.

2026-11-19: Default RUN is scan-only with 1,000,000 scan requests globally; LOAD remains 100,000,000. Remainders are allocated across compute nodes and workers so no requests are dropped. Scan length remains uniform 1..50 and the current iterator stops at its starting shard boundary.

Jump-count and consolidation diagnostic/event logs are disabled by default. Explicit FLEXCOMP_LOG_CONSOLIDATION=1 enables diagnostics; consolidation policy itself is unchanged. Each client writes per-scan records under runtime/<run>/<case>/scan-rdma/scan-thread-<worker>.csv and a run-summary.json. After the client ends, the worker creates scan-rdma.csv and scan-rdma-stats.json; node7 creates scan-rdma-cluster-stats.json. Missing/incomplete files are not zero-filled.

Read counts are actual successfully posted RDMA Read WRs during each foreground SCAN, with requested bytes, individual-read min/max sizes, completed counts/bytes, unpolled counts and errors. The scope includes iterator creation, Seek, value access, Next and iterator deletion; LOAD, GET warmup and background threads are excluded. Current reads are synchronous. Bytes are payload request lengths, not wire bytes including headers or retransmission.
