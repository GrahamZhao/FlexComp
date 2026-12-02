#!/usr/bin/env bash

# dLSM 上的 ZippyDB Prefix_dist 复现实验脚本。
#
# 集群拓扑：
#   计算节点：skv-node7、skv-node4、skv-node3
#   内存节点：skv-node1
#
# 当前默认保留论文要求的全局约 5000 万个 key，但使用加速版请求规模和 QPS：
# 全局 4200 万次顶层请求，聚合速率
# QPS(t) = 10000 * sin(0.000073 * t) + 45000。
# 因此，每个计算节点默认预装载 16,666,667 个本地 key，并执行 1400 万次
# MixGraph 顶层请求。相对于论文请求数缩小 10 倍、整条 QPS 曲线放大 10 倍。
# 下方的聚合 QPS 参数会自动除以 TOTAL_COMPUTE_NODES，转换成每个计算节点
# 传给 db_bench 的限速参数。

set -Eeuo pipefail

# -----------------------------------------------------------------------------
# 一、工程路径与集群拓扑
# -----------------------------------------------------------------------------

# node7/4/3/1 上使用相同的工程和构建目录。
PROJECT_ROOT=/home/kvgroup/zqy/dLSM
BUILD_DIR=${PROJECT_ROOT}/build
DATA_ROOT=${PROJECT_ROOT}/data/zippydb
# 当前集群中 node1 的 /home 分区空间不足，而根分区仍有足够空间，因此内存节点
# 的运行日志、PID 文件和临时 connection.conf 备份统一放到 /tmp。
MEMORY_DATA_ROOT=/tmp/dlsm-zippydb

# 内存节点编号。
MEMORY_NODE=1
# 远端计算节点，格式为“节点编号:compute_node_id”。node7 由本脚本本地启动。
REMOTE_COMPUTE_SPECS=("4:1" "3:2")
LOCAL_COMPUTE_NODE=7
LOCAL_COMPUTE_ID=0
TOTAL_COMPUTE_NODES=3

# connection.conf 第一行是所有计算节点 IP，第二行是内存节点 IP。
COMPUTE_CONFIG_LINE="10.0.0.67 10.0.0.64 10.0.0.63"
MEMORY_CONFIG_LINE="10.0.0.61"

# -----------------------------------------------------------------------------
# 二、负载规模与实验阶段
# -----------------------------------------------------------------------------

# 默认保留论文的约 5000 万个预装载 key，但将 MixGraph 请求数降为论文的
# 十分之一。环境变量仍可覆盖规模，例如只执行有限数量 fillrandomshard 的
# RDMA 回归验证；直接运行 ./test_zippydb.sh 时执行加速版
# fillrandomshard + mixgraphshard 实验。
WORKLOAD_NUM=${ZIPPYDB_WORKLOAD_NUM:-16666667}
WORKLOAD_READS=${ZIPPYDB_WORKLOAD_READS:-14000000}
WORKLOAD_BENCHMARKS=${ZIPPYDB_BENCHMARKS:-fillrandomshard,mixgraphshard}
SERVER_MEMORY_GB=${ZIPPYDB_SERVER_MEMORY_GB:-160}

# 在启动任何 RDMA 进程之前检查规模参数，避免错误参数导致残留进程。
if [[ ! ${WORKLOAD_NUM} =~ ^[1-9][0-9]*$ ]]; then
  printf 'ERROR: ZIPPYDB_WORKLOAD_NUM must be a positive integer\n' >&2
  exit 1
fi
if [[ ! ${WORKLOAD_READS} =~ ^[0-9]+$ ]]; then
  printf 'ERROR: ZIPPYDB_WORKLOAD_READS must be a non-negative integer\n' >&2
  exit 1
fi
if [[ ! ${SERVER_MEMORY_GB} =~ ^[1-9][0-9]*$ ]]; then
  printf 'ERROR: ZIPPYDB_SERVER_MEMORY_GB must be a positive integer\n' >&2
  exit 1
fi
case ${WORKLOAD_BENCHMARKS} in
  fillrandomshard|fillrandomshard,mixgraphshard)
    ;;
  *)
    printf '%s\n' \
      'ERROR: ZIPPYDB_BENCHMARKS must be fillrandomshard or fillrandomshard,mixgraphshard' >&2
    exit 1
    ;;
esac

# 仅当三个关键参数等于当前加速版默认值时标记为 accelerated，否则标记为
# custom。该标记只写入实验元数据和启动信息，不改变 db_bench 的运行行为。
WORKLOAD_SCALE=custom
if [[ ${WORKLOAD_NUM} == 16666667 && ${WORKLOAD_READS} == 14000000 &&
      ${WORKLOAD_BENCHMARKS} == fillrandomshard,mixgraphshard ]]; then
  WORKLOAD_SCALE=accelerated
fi

# -----------------------------------------------------------------------------
# 三、正弦 QPS 曲线
# -----------------------------------------------------------------------------

# 三个计算进程合计的目标 QPS 曲线：
#   QPS(t) = amplitude * sin(b * t + c) + base
# 默认参数将论文正弦 QPS 曲线整体放大 10 倍，也可以通过环境变量仅覆盖本次
# 运行。例如下面的命令将聚合 QPS 固定为 9000：
#   ZIPPYDB_QPS_AMPLITUDE=0 ZIPPYDB_QPS_BASE=9000 ./test_zippydb.sh
ZIPPYDB_QPS_AMPLITUDE=${ZIPPYDB_QPS_AMPLITUDE:-10000}
ZIPPYDB_QPS_B=${ZIPPYDB_QPS_B:-0.000073}
ZIPPYDB_QPS_C=${ZIPPYDB_QPS_C:-0}
ZIPPYDB_QPS_BASE=${ZIPPYDB_QPS_BASE:-45000}
ZIPPYDB_QPS_NOISE=${ZIPPYDB_QPS_NOISE:-0}
ZIPPYDB_QPS_INTERVAL_MS=${ZIPPYDB_QPS_INTERVAL_MS:-5000}

# 正弦曲线相关参数允许使用整数、小数和科学计数法。
number_re='^-?[0-9]+([.][0-9]+)?([eE][-+]?[0-9]+)?$'
for qps_value in "${ZIPPYDB_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
  "${ZIPPYDB_QPS_C}" "${ZIPPYDB_QPS_BASE}" "${ZIPPYDB_QPS_NOISE}"; do
  if [[ ! ${qps_value} =~ ${number_re} ]]; then
    printf 'ERROR: invalid numeric ZippyDB QPS parameter: %s\n' \
      "${qps_value}" >&2
    exit 1
  fi
done
if [[ ! ${ZIPPYDB_QPS_INTERVAL_MS} =~ ^[1-9][0-9]*$ ]]; then
  printf 'ERROR: ZIPPYDB_QPS_INTERVAL_MS must be a positive integer\n' >&2
  exit 1
fi

# 要求 base > |amplitude|，保证不加噪声时曲线始终为正；噪声比例必须位于
# [0,1]。更细的 MixGraph 参数合法性还会在 db_bench 内部再次校验。
if ! awk -v a="${ZIPPYDB_QPS_AMPLITUDE}" \
  -v d="${ZIPPYDB_QPS_BASE}" -v noise="${ZIPPYDB_QPS_NOISE}" \
  'BEGIN {
    abs_a = a < 0 ? -a : a;
    if (d <= abs_a || noise < 0 || noise > 1) exit 1;
  }'; then
  printf '%s\n' \
    'ERROR: QPS base must exceed |amplitude| and noise must be in [0,1]' >&2
  exit 1
fi

# db_bench 的限速器在每个计算节点进程内独立工作，所以将聚合曲线的振幅和
# 基准速率平均分配给三个计算节点。b、c 和噪声参数在三个节点上保持一致。
PER_COMPUTE_QPS_AMPLITUDE=$(awk -v value="${ZIPPYDB_QPS_AMPLITUDE}" \
  -v nodes="${TOTAL_COMPUTE_NODES}" \
  'BEGIN { printf "%.15g", value / nodes }')
PER_COMPUTE_QPS_BASE=$(awk -v value="${ZIPPYDB_QPS_BASE}" \
  -v nodes="${TOTAL_COMPUTE_NODES}" \
  'BEGIN { printf "%.15g", value / nodes }')

# 用总请求数除以正弦曲线的平均 QPS（base）估算 MixGraph 阶段时长。
# 该估算不包含预装载耗时，也不影响实际终止条件。
# 当前加速版默认约为 15.6 分钟；该估算不包括 fillrandomshard 预装载。
EXPECTED_MIXGRAPH_MINUTES=$(awk \
  -v requests="$((WORKLOAD_READS * TOTAL_COMPUTE_NODES))" \
  -v qps="${ZIPPYDB_QPS_BASE}" \
  'BEGIN { printf "%.1f", requests / qps / 60 }')
EXPECTED_DURATION_TEXT="approximately ${EXPECTED_MIXGRAPH_MINUTES} minutes for the MixGraph phase"
if [[ ${WORKLOAD_BENCHMARKS} == fillrandomshard ]]; then
  EXPECTED_DURATION_TEXT="fill-only diagnostic; completion depends on ingest throughput"
fi

# -----------------------------------------------------------------------------
# 四、命令行帮助与启动参数检查
# -----------------------------------------------------------------------------

# ZIPPYDB_WORKER=1 表示当前进程是后台工作进程。普通用户调用只接受 --help，
# 工作进程则跳过这一层启动器参数解析，继续执行真正的集群编排逻辑。
if [[ ${ZIPPYDB_WORKER:-0} != 1 ]]; then
  case ${1:-} in
    '')
      ;;
    -h|--help)
      printf 'Usage: %s\n' "$0"
      printf 'Runs the accelerated Prefix_dist workload in the background:\n'
      printf '  50,000,001 keys and 42,000,000 requests across node7/4/3\n'
      printf '  aggregate QPS(t) = amplitude * sin(b * t + c) + base\n'
      printf 'Default QPS parameters: amplitude=10000 b=0.000073 c=0 base=45000\n'
      printf 'Effective aggregate QPS: %s*sin(%s*t+%s)+%s\n' \
        "${ZIPPYDB_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
        "${ZIPPYDB_QPS_C}" "${ZIPPYDB_QPS_BASE}"
      printf 'Effective per-compute QPS: %s*sin(%s*t+%s)+%s\n' \
        "${PER_COMPUTE_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
        "${ZIPPYDB_QPS_C}" "${PER_COMPUTE_QPS_BASE}"
      printf 'Environment overrides: ZIPPYDB_QPS_AMPLITUDE, ZIPPYDB_QPS_B,\n'
      printf '  ZIPPYDB_QPS_C, ZIPPYDB_QPS_BASE, ZIPPYDB_QPS_NOISE,\n'
      printf '  ZIPPYDB_QPS_INTERVAL_MS, ZIPPYDB_WORKLOAD_NUM,\n'
      printf '  ZIPPYDB_WORKLOAD_READS, ZIPPYDB_BENCHMARKS,\n'
      printf '  ZIPPYDB_SERVER_MEMORY_GB\n'
      exit 0
      ;;
    *)
      printf 'ERROR: unknown argument: %s\n' "$1" >&2
      printf 'Usage: %s\n' "$0" >&2
      exit 1
      ;;
  esac
  if (( $# > 1 )); then
    printf 'ERROR: test_zippydb.sh does not accept workload mode arguments\n' >&2
    exit 1
  fi
fi

# -----------------------------------------------------------------------------
# 五、运行编号、日志目录和 PID 文件
# -----------------------------------------------------------------------------

# RUN_ID 默认包含启动时间，也允许调用者显式传入，以便复现实验或固定目录名。
RUN_ID=${RUN_ID:-prefix_dist_3cn1mn_$(date +%Y%m%d_%H%M%S)}
RUN_DIR=${DATA_ROOT}/${RUN_ID}
# Server PID 文件位于 node1 的 /tmp；db_bench PID 文件在各计算节点的构建目录。
SERVER_PID_FILE=${MEMORY_DATA_ROOT}/pid_Server_zippydb.out
DB_PID_FILE=${BUILD_DIR}/pid_db_bench_zippydb.out
# master PID 用于防止 node7 重复启动两套 ZippyDB 实验。
MASTER_PID_FILE=${PROJECT_ROOT}/test_zippydb_master.pid
SCRIPT_PATH=${PROJECT_ROOT}/test_zippydb.sh

# -----------------------------------------------------------------------------
# 六、前台启动器：用 nohup 拉起后台工作进程
# -----------------------------------------------------------------------------

# 普通调用只充当轻量级启动器：检查运行位置和旧 master，使用 nohup 启动一份
# ZIPPYDB_WORKER=1 的脚本副本，记录运行元数据，打印查看/停止命令后立即返回。
if [[ ${ZIPPYDB_WORKER:-0} != 1 ]]; then
  short_hostname=$(hostname -s)
  if [[ ${short_hostname} != *node7* ]]; then
    printf 'ERROR: test_zippydb.sh must be launched on node7; current host is %s\n' \
      "${short_hostname}" >&2
    exit 1
  fi

# 若 PID 文件中的进程仍是本脚本的 bash master，则拒绝重复启动；若 PID 文件
# 已经过期或对应其他进程，则安全删除旧 PID 文件。
  if [[ -r ${MASTER_PID_FILE} ]]; then
    existing_master=$(sed -n '1p' "${MASTER_PID_FILE}")
    if [[ ${existing_master} =~ ^[0-9]+$ ]] &&
       kill -0 "${existing_master}" >/dev/null 2>&1 &&
       [[ -r /proc/${existing_master}/cmdline ]]; then
      existing_argv=()
      mapfile -d '' -t existing_argv < "/proc/${existing_master}/cmdline"
      if (( ${#existing_argv[@]} >= 2 )) &&
         [[ ${existing_argv[0]##*/} == bash ]] &&
         [[ ${existing_argv[1]} == "${SCRIPT_PATH}" ]]; then
        printf 'ERROR: a ZippyDB test master is already running: PID %s\n' \
          "${existing_master}" >&2
        printf 'Use %s/kill_all_zippydb.sh to stop it first.\n' \
          "${PROJECT_ROOT}" >&2
        exit 1
      fi
    fi
    rm -f "${MASTER_PID_FILE}"
  fi

# master.log 保存后台工作进程的所有标准输出和错误输出。
  mkdir -p "${RUN_DIR}"
  nohup env ZIPPYDB_WORKER=1 RUN_ID="${RUN_ID}" \
    bash "${SCRIPT_PATH}" \
    > "${RUN_DIR}/master.log" 2>&1 < /dev/null &
  worker_pid=$!
  printf '%s\n' "${worker_pid}" > "${MASTER_PID_FILE}"
# current_prefix_dist_run 保存当前 RUN_ID，latest_prefix_dist_run 提供稳定软链接。
  printf '%s\n' "${RUN_ID}" > "${DATA_ROOT}/current_prefix_dist_run"
  ln -sfn "${RUN_ID}" "${DATA_ROOT}/latest_prefix_dist_run"

  sleep 1
  if ! kill -0 "${worker_pid}" >/dev/null 2>&1; then
    printf 'ERROR: ZippyDB test master exited during startup. Log follows:\n' >&2
    sed -n '1,160p' "${RUN_DIR}/master.log" >&2 || true
    exit 1
  fi

  printf 'ZippyDB Prefix_dist started in the background.\n'
  printf 'SCALE=%s (%s keys per compute; %s reads per compute)\n' \
    "${WORKLOAD_SCALE}" "${WORKLOAD_NUM}" "${WORKLOAD_READS}"
  printf 'AGGREGATE_QPS=%s*sin(%s*t+%s)+%s\n' \
    "${ZIPPYDB_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
    "${ZIPPYDB_QPS_C}" "${ZIPPYDB_QPS_BASE}"
  printf 'RUN_ID=%s\n' "${RUN_ID}"
  printf 'MASTER_PID=%s\n' "${worker_pid}"
  printf 'MASTER_LOG=%s/master.log\n' "${RUN_DIR}"
  printf '\nFollow progress:\n'
  printf '  tail -f %q\n' "${RUN_DIR}/master.log"
  printf '\nStop and clean the cluster:\n'
  printf '  %q\n' "${PROJECT_ROOT}/kill_all_zippydb.sh"
  exit 0
fi

# -----------------------------------------------------------------------------
# 七、后台工作进程状态
# -----------------------------------------------------------------------------

# 下列标志记录“本次运行实际启动了哪些进程/修改了哪些配置”。cleanup 只根据
# 这些标志回收本次运行拥有的资源，避免误杀不属于本次实验的其他进程。
SERVER_STARTED=0
LOCAL_DB_STARTED=0
LOCAL_DB_PID=""
STARTED_REMOTE_NODES=()
CONFIG_INSTALLED=0

# -----------------------------------------------------------------------------
# 八、三个计算节点共用的 db_bench 参数
# -----------------------------------------------------------------------------

# 每个节点只在启动时额外追加自己的 --compute_node_id。这里的 reads 表示每个
# 计算节点执行的 MixGraph 顶层请求数；threads=1 用于严格保持论文请求计数语义。
DB_BENCH_COMMON_ARGS=(
  # 先为该计算节点预装载本地分片，再执行 Prefix_dist 混合负载。
  "--benchmarks=${WORKLOAD_BENCHMARKS}"
  "--threads=1"
  "--num=${WORKLOAD_NUM}"
  "--reads=${WORKLOAD_READS}"
  # 论文复现使用 48 字节 key、43 字节基准 value 和约 0.5 压缩率。
  "--key_size=16"
  "--value_size=100"
  "--compression_ratio=0.5"
  # RocksDB/dLSM 缓存和 Bloom filter 参数。
  "--cache_size=268435456"
  "--bloom_bits=10"
  # 分片数量由当前 3CN 配置和 compute_node_id 决定。
  "--fixed_compute_shards_num=0"
  # 第一级分布：使用双指数函数选择冷热程度不同的 key range。
  "--keyrange_dist_a=14.18"
  "--keyrange_dist_b=-2.917"
  "--keyrange_dist_c=0.0164"
  "--keyrange_dist_d=-0.08082"
  "--keyrange_num=30"
  # 第二级分布：在选中的 range 内按幂律选择热点 key。
  "--key_dist_a=0.002312"
  "--key_dist_b=0.3467"
  # Put value 大小的广义 Pareto 分布及最大值限制。
  "--value_theta=0"
  "--value_k=0.2615"
  "--value_sigma=25.45"
  "--mix_max_value_size=1024"
  # Iterator Seek 扫描长度的广义 Pareto 分布及最大扫描条数。
  "--iter_theta=0"
  "--iter_k=2.517"
  "--iter_sigma=14.236"
  "--mix_max_scan_len=10000"
  # 论文去除 Delete 后归一化得到的 Get/Put/Seek 请求比例。
  "--mix_get_ratio=0.83"
  "--mix_put_ratio=0.14"
  "--mix_seek_ratio=0.03"
  # 开启进程级正弦 QPS 限速；这里传入的是已经除以计算节点数的速率。
  "--sine_mix_rate=1"
  "--sine_mix_rate_interval_milliseconds=${ZIPPYDB_QPS_INTERVAL_MS}"
  "--sine_mix_rate_noise=${ZIPPYDB_QPS_NOISE}"
  "--sine_a=${PER_COMPUTE_QPS_AMPLITUDE}"
  "--sine_b=${ZIPPYDB_QPS_B}"
  "--sine_c=${ZIPPYDB_QPS_C}"
  "--sine_d=${PER_COMPUTE_QPS_BASE}"
)

# -----------------------------------------------------------------------------
# 九、通用日志、节点名和冲突进程检查
# -----------------------------------------------------------------------------

# 所有 master 日志统一带本地时间戳。
log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*"
}

# 将数字节点编号转换成 SSH 主机名，例如 4 -> skv-node4。
remote_host() {
  printf 'skv-node%s' "$1"
}

# 检查 node7 本地是否已有同名进程，防止多个实验共享 RDMA 资源或 PID 文件。
assert_local_process_absent() {
  local process_name=$1
  if pgrep -x "${process_name}" >/dev/null 2>&1; then
    log "ERROR: node${LOCAL_COMPUTE_NODE} already has a running ${process_name} process"
    pgrep -ax "${process_name}" || true
    return 1
  fi
}

# 检查远端节点是否已有同名进程。
assert_remote_process_absent() {
  local node=$1
  local process_name=$2
  local host
  host=$(remote_host "${node}")
  if ssh "${host}" "pgrep -x '${process_name}' >/dev/null 2>&1"; then
    log "ERROR: node${node} already has a running ${process_name} process"
    ssh "${host}" "pgrep -ax '${process_name}'" || true
    return 1
  fi
}

# -----------------------------------------------------------------------------
# 十、临时安装并恢复四个节点的 connection.conf
# -----------------------------------------------------------------------------

# 在指定远端节点备份原 connection.conf，然后安装本次 3CN/1MN 配置。
install_remote_connection_config() {
  local node=$1
  local runtime_root=$2
  local host compute_token
  host=$(remote_host "${node}")
  # ssh 会把参数拼接成远端 shell 命令；若直接传递包含空格的计算节点配置行，
  # 它会被拆成多个位置参数。因此先用逗号作为传输分隔符，到远端后再还原空格。
  compute_token=${COMPUTE_CONFIG_LINE// /,}
  ssh "${host}" bash -s -- "${PROJECT_ROOT}" "${runtime_root}" \
    "${RUN_ID}" "${node}" "${compute_token}" \
    "${MEMORY_CONFIG_LINE}" <<'REMOTE'
set -Eeuo pipefail
project_root=$1
runtime_root=$2
run_id=$3
node=$4
compute_token=$5
memory_line=$6
compute_line=${compute_token//,/ }
node_run_dir=${runtime_root}/${run_id}/node${node}
backup=${node_run_dir}/connection.conf.before_zippydb
config=${project_root}/connection.conf
mkdir -p "${node_run_dir}"
if [[ ! -e ${backup} ]]; then
  cp -p "${config}" "${backup}"
fi
printf '%s\n%s\n' "${compute_line}" "${memory_line}" > "${config}"
cp -p "${config}" "${node_run_dir}/connection.conf.active_zippydb"
actual_compute=$(sed -n '1p' "${config}")
actual_memory=$(sed -n '2p' "${config}")
[[ ${actual_compute} == "${compute_line}" ]]
[[ ${actual_memory} == "${memory_line}" ]]
REMOTE
}

# node7 本地安装配置，并调用上面的函数安装 node4、node3 和 node1 配置。
install_three_node_connection_configs() {
  CONFIG_INSTALLED=1
  local local_run_dir=${RUN_DIR}/node${LOCAL_COMPUTE_NODE}
  local local_backup=${local_run_dir}/connection.conf.before_zippydb
  local config=${PROJECT_ROOT}/connection.conf
  local spec node

  mkdir -p "${local_run_dir}"
  if [[ ! -e ${local_backup} ]]; then
    cp -p "${config}" "${local_backup}"
  fi
  printf '%s\n%s\n' "${COMPUTE_CONFIG_LINE}" "${MEMORY_CONFIG_LINE}" \
    > "${config}"
  cp -p "${config}" "${local_run_dir}/connection.conf.active_zippydb"
  [[ $(sed -n '1p' "${config}") == "${COMPUTE_CONFIG_LINE}" ]]
  [[ $(sed -n '2p' "${config}") == "${MEMORY_CONFIG_LINE}" ]]

  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    install_remote_connection_config "${node}" "${DATA_ROOT}"
  done
  install_remote_connection_config "${MEMORY_NODE}" "${MEMORY_DATA_ROOT}"
  log "Installed temporary 3-compute connection.conf on node7/4/3/1"
}

# 恢复单个远端节点在本次实验开始前备份的 connection.conf。
restore_remote_connection_config() {
  local node=$1
  local runtime_root=$2
  local host
  host=$(remote_host "${node}")
  ssh "${host}" bash -s -- "${PROJECT_ROOT}" "${runtime_root}" \
    "${RUN_ID}" "${node}" <<'REMOTE'
set -u
project_root=$1
runtime_root=$2
run_id=$3
node=$4
backup=${runtime_root}/${run_id}/node${node}/connection.conf.before_zippydb
config=${project_root}/connection.conf
if [[ -r ${backup} ]]; then
  cp -p "${backup}" "${config}"
fi
REMOTE
}

# 恢复 node7/4/3/1 的 connection.conf；未安装过配置时直接返回。
restore_connection_configs() {
  (( CONFIG_INSTALLED )) || return 0
  local local_backup=${RUN_DIR}/node${LOCAL_COMPUTE_NODE}/connection.conf.before_zippydb
  local spec node
  if [[ -r ${local_backup} ]]; then
    cp -p "${local_backup}" "${PROJECT_ROOT}/connection.conf"
  fi
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    restore_remote_connection_config "${node}" "${DATA_ROOT}"
  done
  restore_remote_connection_config "${MEMORY_NODE}" "${MEMORY_DATA_ROOT}"
  CONFIG_INSTALLED=0
  log "Restored the pre-test connection.conf on node7/4/3/1"
}

# -----------------------------------------------------------------------------
# 十一、PID 归属验证和定向停止进程
# -----------------------------------------------------------------------------

# 验证本地 PID 文件中的进程仍存活，并且 cmdline 包含预期程序名。
# 这样可以避免 PID 被系统复用后误杀无关进程。
pid_matches_local() {
  local pid_file=$1
  local expected=$2
  local pid cmdline
  [[ -r ${pid_file} ]] || return 1
  pid=$(<"${pid_file}")
  [[ ${pid} =~ ^[0-9]+$ ]] || return 1
  kill -0 "${pid}" >/dev/null 2>&1 || return 1
  [[ -r /proc/${pid}/cmdline ]] || return 1
  cmdline=$(tr '\0' ' ' < "/proc/${pid}/cmdline")
  [[ ${cmdline} == *"${expected}"* ]]
}

# 在远端节点执行同样的 PID 与命令行归属验证。
pid_matches_remote() {
  local node=$1
  local pid_file=$2
  local expected=$3
  local host
  host=$(remote_host "${node}")
  ssh "${host}" bash -s -- "${pid_file}" "${expected}" <<'REMOTE'
set -u
pid_file=$1
expected=$2
[[ -r ${pid_file} ]] || exit 1
pid=$(<"${pid_file}")
[[ ${pid} =~ ^[0-9]+$ ]] || exit 1
kill -0 "${pid}" >/dev/null 2>&1 || exit 1
[[ -r /proc/${pid}/cmdline ]] || exit 1
cmdline=$(tr '\0' ' ' < "/proc/${pid}/cmdline")
[[ ${cmdline} == *"${expected}"* ]]
REMOTE
}

# 停止由本脚本 PID 文件标识的本地进程：先发送 TERM，最多等待 10 秒，
# 仍未退出时再发送 KILL。
stop_local_pid_file() {
  local pid_file=$1
  local expected=$2
  local pid
  if ! pid_matches_local "${pid_file}" "${expected}"; then
    return 0
  fi
  pid=$(<"${pid_file}")
  kill "${pid}" >/dev/null 2>&1 || true
  for _ in $(seq 1 20); do
    kill -0 "${pid}" >/dev/null 2>&1 || break
    sleep 0.5
  done
  if kill -0 "${pid}" >/dev/null 2>&1; then
    kill -9 "${pid}" >/dev/null 2>&1 || true
  fi
}

# 远端版本的定向停止逻辑，同样先确认 PID 对应的是预期程序。
stop_remote_pid_file() {
  local node=$1
  local pid_file=$2
  local expected=$3
  local host
  host=$(remote_host "${node}")
  ssh "${host}" bash -s -- "${pid_file}" "${expected}" <<'REMOTE'
set -u
pid_file=$1
expected=$2
[[ -r ${pid_file} ]] || exit 0
pid=$(<"${pid_file}")
[[ ${pid} =~ ^[0-9]+$ ]] || exit 0
kill -0 "${pid}" >/dev/null 2>&1 || exit 0
[[ -r /proc/${pid}/cmdline ]] || exit 0
cmdline=$(tr '\0' ' ' < "/proc/${pid}/cmdline")
[[ ${cmdline} == *"${expected}"* ]] || exit 0
kill "${pid}" >/dev/null 2>&1 || true
for _ in $(seq 1 20); do
  kill -0 "${pid}" >/dev/null 2>&1 || break
  sleep 0.5
done
if kill -0 "${pid}" >/dev/null 2>&1; then
  kill -9 "${pid}" >/dev/null 2>&1 || true
fi
REMOTE
}

# -----------------------------------------------------------------------------
# 十二、日志回收、退出清理和信号处理
# -----------------------------------------------------------------------------

# 将 node1、node4、node3 的本次实验目录复制回 node7 的 collected 目录。
# 日志回收失败不会覆盖原始实验退出状态，远端原日志仍然保留。
collect_remote_logs() {
  mkdir -p "${RUN_DIR}/collected"
  scp -pr "$(remote_host "${MEMORY_NODE}"):${MEMORY_DATA_ROOT}/${RUN_ID}/node${MEMORY_NODE}" \
    "${RUN_DIR}/collected/" >/dev/null 2>&1 || true
  local node
  for node in 4 3; do
    scp -pr "$(remote_host "${node}"):${DATA_ROOT}/${RUN_ID}/node${node}" \
      "${RUN_DIR}/collected/" >/dev/null 2>&1 || true
  done
}

# EXIT/INT/TERM 的统一清理入口。
# 异常退出时停止本次启动的计算节点客户端；无论成功还是失败，最终都会停止
# node1 Server、恢复 connection.conf，并尝试收集远端日志。
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  set +e

  if (( status != 0 )); then
    log "Stopping clients started by this run because the master exited with status ${status}"
    if (( LOCAL_DB_STARTED )); then
      stop_local_pid_file "${DB_PID_FILE}" db_bench
    fi
    local node
    for node in "${STARTED_REMOTE_NODES[@]}"; do
      stop_remote_pid_file "${node}" "${DB_PID_FILE}" db_bench
    done
  fi

  if (( SERVER_STARTED )); then
    stop_remote_pid_file "${MEMORY_NODE}" "${SERVER_PID_FILE}" Server
  fi

  restore_connection_configs
  collect_remote_logs
  if (( status == 0 )); then
    log "Prefix_dist run completed successfully; logs collected under ${RUN_DIR}"
  else
    log "Prefix_dist run stopped; inspect ${RUN_DIR} and the per-node remote log directories"
  fi
  if [[ -r ${MASTER_PID_FILE} ]] &&
     [[ $(sed -n '1p' "${MASTER_PID_FILE}") == "$$" ]]; then
    rm -f "${MASTER_PID_FILE}"
  fi
  exit "${status}"
}

# 将 Ctrl-C 或 TERM 转换为退出码 130，具体资源回收由 EXIT trap 完成。
on_signal() {
  log "Received a termination signal"
  exit 130
}

trap cleanup EXIT
trap on_signal INT TERM

# -----------------------------------------------------------------------------
# 十三、启动 node1 Server 和三个计算节点 db_bench
# -----------------------------------------------------------------------------

# 在 node1 上启动内存节点 Server。numactl 将其绑定到 CPU 0；Server 日志和
# PID 文件写入 node1 的 /tmp/dlsm-zippydb，避免占用已满的 /home 分区。
start_server() {
  local host node_run_dir
  host=$(remote_host "${MEMORY_NODE}")
  node_run_dir=${MEMORY_DATA_ROOT}/${RUN_ID}/node${MEMORY_NODE}
  # 在 SSH 启动前先设置归属标志。这样即使 Server 已成功启动、但紧接着的
  # 健康检查失败，cleanup 仍然会负责停止它。
  SERVER_STARTED=1
  ssh "${host}" bash -s -- "${BUILD_DIR}" "${node_run_dir}" \
    "${SERVER_PID_FILE}" "${SERVER_MEMORY_GB}" <<'REMOTE'
set -Eeuo pipefail
build_dir=$1
node_run_dir=$2
pid_file=$3
server_memory_gb=$4
mkdir -p "${node_run_dir}"
cd "${build_dir}"
nohup numactl --physcpubind=0 ./Server 19843 "${server_memory_gb}" 0 \
  > "${node_run_dir}/server_node1.log" 2>&1 < /dev/null &
pid=$!
printf '%s\n' "${pid}" > "${pid_file}"
sleep 2
kill -0 "${pid}"
REMOTE
}

# 在 node4 或 node3 上清理本轮 dLSM 临时文件并以 nohup 启动 db_bench。
# compute_id 决定该进程使用哪个 compute-local key 分片。
start_remote_compute() {
  local node=$1
  local compute_id=$2
  local host
  host=$(remote_host "${node}")
  STARTED_REMOTE_NODES+=("${node}")
  ssh "${host}" bash -s -- "${PROJECT_ROOT}" "${DATA_ROOT}" "${RUN_ID}" \
    "${node}" "${compute_id}" "${DB_PID_FILE}" \
    "${DB_BENCH_COMMON_ARGS[@]}" <<'REMOTE'
set -Eeuo pipefail
project_root=$1
data_root=$2
run_id=$3
node=$4
compute_id=$5
pid_file=$6
shift 6
node_run_dir=${data_root}/${run_id}/node${node}
mkdir -p "${node_run_dir}"
cd "${project_root}/build"
rm -f entry.data my.prof
rm -rf -- /tmp/TimberSawtest-1000
nohup ./db_bench "$@" "--compute_node_id=${compute_id}" \
  > "${node_run_dir}/db_bench_node${node}.log" 2>&1 < /dev/null &
pid=$!
printf '%s\n' "${pid}" > "${pid_file}"
sleep 2
kill -0 "${pid}"
REMOTE
}

# 在 node7 本地启动 compute_id=0 的 db_bench，并保存 PID 供监控和清理使用。
start_local_compute() {
  local node_run_dir=${RUN_DIR}/node${LOCAL_COMPUTE_NODE}
  mkdir -p "${node_run_dir}"
  cd "${BUILD_DIR}"
  rm -f entry.data my.prof
  rm -rf -- /tmp/TimberSawtest-1000
  ./db_bench "${DB_BENCH_COMMON_ARGS[@]}" \
    "--compute_node_id=${LOCAL_COMPUTE_ID}" \
    > "${node_run_dir}/db_bench_node${LOCAL_COMPUTE_NODE}.log" 2>&1 &
  LOCAL_DB_PID=$!
  printf '%s\n' "${LOCAL_DB_PID}" > "${DB_PID_FILE}"
  LOCAL_DB_STARTED=1
  sleep 2
  kill -0 "${LOCAL_DB_PID}"
}

# -----------------------------------------------------------------------------
# 十四、运行期错误检测
# -----------------------------------------------------------------------------

# 扫描 node7 的 db_bench 日志。这里只匹配会使实验结果失效的致命错误；
# 普通进度输出以及 Iterator 到达末尾等非致命信息不会触发集群清理。
local_log_has_error() {
  local log_file=${RUN_DIR}/node${LOCAL_COMPUTE_NODE}/db_bench_node${LOCAL_COMPUTE_NODE}.log
  [[ -f ${log_file} ]] || return 1
  grep -Eiq 'Invalid MixGraph configuration|connect error|open error|failed to establish TCP connection|barrier round [0-9]+ failed|Possible RDMA HW deadlock|got bad completion|Corruption: bad entry in block|Corruption: corrupted key|Corruption: corrupted internal key|FATAL|Segmentation fault|Assertion.*failed|Aborted' "${log_file}"
}

# 在指定远端计算节点执行相同的致命错误扫描。
remote_log_has_error() {
  local node=$1
  local host log_file
  host=$(remote_host "${node}")
  log_file=${DATA_ROOT}/${RUN_ID}/node${node}/db_bench_node${node}.log
  ssh "${host}" "test -f '${log_file}' && grep -Eiq 'Invalid MixGraph configuration|connect error|open error|failed to establish TCP connection|barrier round [0-9]+ failed|Possible RDMA HW deadlock|got bad completion|Corruption: bad entry in block|Corruption: corrupted key|Corruption: corrupted internal key|FATAL|Segmentation fault|Assertion.*failed|Aborted' '${log_file}'"
}

# 任一计算节点出现致命错误即返回成功状态 0，供 main 中的 if 立即中止实验。
# 这里采用“发现错误返回 0”是为了符合 shell 的 if 命令约定。
check_any_client_error() {
  if local_log_has_error; then
    log "ERROR: node${LOCAL_COMPUTE_NODE} db_bench log contains a fatal error"
    return 0
  fi
  local spec node
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    if remote_log_has_error "${node}"; then
      log "ERROR: node${node} db_bench log contains a fatal error"
      return 0
    fi
  done
  return 1
}

# -----------------------------------------------------------------------------
# 十五、客户端存活计数和完成结果验证
# -----------------------------------------------------------------------------

# 统计仍由对应 PID 文件跟踪且正在运行的 db_bench 客户端数量。
count_live_clients() {
  local live=0 spec node
  if pid_matches_local "${DB_PID_FILE}" db_bench; then
    ((live += 1))
  fi
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    if pid_matches_remote "${node}" "${DB_PID_FILE}" db_bench; then
      ((live += 1))
    fi
  done
  printf '%s\n' "${live}"
}

# 启动健康检查期间，客户端可能在非常小的诊断负载下已经正常完成，因此这里
# 将“仍在运行”和“日志已包含完整结果”都视为健康客户端。
count_live_or_completed_clients() {
  local healthy=0 spec node
  if pid_matches_local "${DB_PID_FILE}" db_bench ||
     verify_completed_log_local >/dev/null 2>&1; then
    ((healthy += 1))
  fi
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    if pid_matches_remote "${node}" "${DB_PID_FILE}" db_bench ||
       verify_completed_log_remote "${node}" >/dev/null 2>&1; then
      ((healthy += 1))
    fi
  done
  printf '%s\n' "${healthy}"
}

# 验证 node7 日志包含配置的每个 benchmark 摘要；若包含 mixgraphshard，
# 还要求存在聚合的 Gets/Put/Seek 统计摘要。
verify_completed_log_local() {
  local log_file=${RUN_DIR}/node${LOCAL_COMPUTE_NODE}/db_bench_node${LOCAL_COMPUTE_NODE}.log
  local benchmark
  local -a expected_benchmarks
  IFS=',' read -r -a expected_benchmarks <<< "${WORKLOAD_BENCHMARKS}"
  for benchmark in "${expected_benchmarks[@]}"; do
    grep -q "${benchmark}" "${log_file}" || return 1
  done
  if [[ ${WORKLOAD_BENCHMARKS} == *mixgraphshard* ]]; then
    grep -q 'Gets:' "${log_file}" || return 1
  fi
}

# 远端节点版本的最终日志完整性检查。
verify_completed_log_remote() {
  local node=$1
  local host log_file
  host=$(remote_host "${node}")
  log_file=${DATA_ROOT}/${RUN_ID}/node${node}/db_bench_node${node}.log
  ssh "${host}" bash -s -- "${log_file}" "${WORKLOAD_BENCHMARKS}" <<'REMOTE'
set -u
log_file=$1
benchmarks=$2
IFS=',' read -r -a expected_benchmarks <<< "${benchmarks}"
for benchmark in "${expected_benchmarks[@]}"; do
  grep -q "${benchmark}" "${log_file}" || exit 1
done
if [[ ${benchmarks} == *mixgraphshard* ]]; then
  grep -q 'Gets:' "${log_file}" || exit 1
fi
REMOTE
}

# -----------------------------------------------------------------------------
# 十六、主控制流程
# -----------------------------------------------------------------------------

main() {
# 创建本次 node7 日志目录，并刷新指向当前/最近一次实验的索引文件。
  mkdir -p "${RUN_DIR}/node${LOCAL_COMPUTE_NODE}"
  ln -sfn "${RUN_ID}" "${DATA_ROOT}/latest_prefix_dist_run"
  printf '%s\n' "${RUN_ID}" > "${DATA_ROOT}/current_prefix_dist_run"

# 将最终生效的规模、拓扑、QPS 和完整 db_bench 命令写入 configuration.txt，
# 便于实验完成后准确复核参数，不依赖当时的 shell 环境变量。
  {
    printf 'run_id=%s\n' "${RUN_ID}"
    printf 'scale=%s\n' "${WORKLOAD_SCALE}"
    printf 'benchmarks=%s\n' "${WORKLOAD_BENCHMARKS}"
    printf 'topology=compute(node7,node4,node3),memory(node1)\n'
    printf 'paper_target_keys=50000000\n'
    printf 'actual_total_keys=%s\n' "$((WORKLOAD_NUM * TOTAL_COMPUTE_NODES))"
    printf 'paper_total_requests=420000000\n'
    printf 'actual_total_requests=%s\n' "$((WORKLOAD_READS * TOTAL_COMPUTE_NODES))"
    printf 'aggregate_qps=%s*sin(%s*t+%s)+%s\n' \
      "${ZIPPYDB_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
      "${ZIPPYDB_QPS_C}" "${ZIPPYDB_QPS_BASE}"
    printf 'per_compute_qps=%s*sin(%s*t+%s)+%s\n' \
      "${PER_COMPUTE_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
      "${ZIPPYDB_QPS_C}" "${PER_COMPUTE_QPS_BASE}"
    printf 'server_memory_gb=%s\n' "${SERVER_MEMORY_GB}"
    printf 'temporary_compute_config=%s\n' "${COMPUTE_CONFIG_LINE}"
    printf 'per_node_command='
    printf '%q ' "${BUILD_DIR}/db_bench" "${DB_BENCH_COMMON_ARGS[@]}"
    printf '%s\n' '--compute_node_id=<0..2>'
  } > "${RUN_DIR}/configuration.txt"

# 在改写 connection.conf 和启动 RDMA 集群前，检查四个节点是否存在冲突进程。
  log "Run ID: ${RUN_ID}"
  log "Workload: ${WORKLOAD_BENCHMARKS}; ${WORKLOAD_NUM} keys and ${WORKLOAD_READS} reads per compute"
  log "Aggregate QPS: ${ZIPPYDB_QPS_AMPLITUDE}*sin(${ZIPPYDB_QPS_B}*t+${ZIPPYDB_QPS_C})+${ZIPPYDB_QPS_BASE}"
  log "Checking the 3-compute/1-memory topology for conflicting processes"
  assert_local_process_absent db_bench
  assert_local_process_absent Server
  local spec node compute_id
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    assert_remote_process_absent "${node}" db_bench
    assert_remote_process_absent "${node}" Server
  done
  assert_remote_process_absent "${MEMORY_NODE}" Server
  assert_remote_process_absent "${MEMORY_NODE}" db_bench

# 临时安装统一的 3CN/1MN connection.conf，然后先启动内存节点。
  log "Installing the temporary node7/node4/node3 connection configuration"
  install_three_node_connection_configs

  log "Starting memory server on node${MEMORY_NODE} with ${SERVER_MEMORY_GB} GB"
  start_server
  sleep 5
  if ! pid_matches_remote "${MEMORY_NODE}" "${SERVER_PID_FILE}" Server; then
    log "ERROR: node${MEMORY_NODE} Server did not remain alive"
    return 1
  fi
# Server 存活后依次启动远端 node4、node3，最后启动本地 node7。
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    compute_id=${spec##*:}
    log "Starting db_bench on node${node} with --compute_node_id=${compute_id}"
    start_remote_compute "${node}" "${compute_id}"
    sleep 2
  done

  log "Starting db_bench on node${LOCAL_COMPUTE_NODE} with --compute_node_id=${LOCAL_COMPUTE_ID}"
  start_local_compute

# 启动后的前 30 秒每 5 秒检查一次：日志不能出现致命错误，且三个客户端必须
# 仍在运行或已经在小规模诊断模式下正常完成。
  log "All ${TOTAL_COMPUTE_NODES} clients were launched; checking startup health for 30 seconds"
  local live healthy
  for _ in $(seq 1 6); do
    sleep 5
    if check_any_client_error; then
      return 1
    fi
    live=$(count_live_clients)
    healthy=$(count_live_or_completed_clients)
    if [[ ${healthy} -ne ${TOTAL_COMPUTE_NODES} ]]; then
      log "ERROR: only ${healthy}/${TOTAL_COMPUTE_NODES} db_bench clients are alive or completed during startup (${live} still running)"
      return 1
    fi
  done

  log "Startup health check passed: all ${TOTAL_COMPUTE_NODES} db_bench clients are alive or already completed"
  log "Per-node workload: ${WORKLOAD_NUM} keys; benchmarks=${WORKLOAD_BENCHMARKS}; reads=${WORKLOAD_READS}"
  log "Expected duration: ${EXPECTED_DURATION_TEXT}"

# 正式运行期间每 30 秒扫描一次错误并统计存活客户端。多计算节点在结尾可能
# 因请求速率或同步时序不同而先后退出，因此允许最多 180 秒的收尾时间差。
  local partial_since=0 now
  while true; do
    sleep 30
    if check_any_client_error; then
      return 1
    fi
    live=$(count_live_clients)
    if [[ ${live} -eq 0 ]]; then
      break
    fi
    if [[ ${live} -lt ${TOTAL_COMPUTE_NODES} ]]; then
      now=$(date +%s)
      if [[ ${partial_since} -eq 0 ]]; then
        partial_since=${now}
        log "One or more clients have exited; allowing 180 seconds for the remaining synchronized clients"
      elif (( now - partial_since > 180 )); then
        log "ERROR: ${live}/${TOTAL_COMPUTE_NODES} clients are still alive more than 180 seconds after another client exited"
        return 1
      fi
    else
      partial_since=0
    fi
  done

# 所有客户端退出后，逐节点确认日志中存在完整 benchmark 汇总。验证通过后
# main 正常返回，EXIT trap 会停止 Server、恢复配置并回收远端日志。
  log "All db_bench processes exited; verifying final benchmark summaries"
  if ! verify_completed_log_local; then
    log "ERROR: node${LOCAL_COMPUTE_NODE} log does not contain complete fillrandomshard and mixgraphshard summaries"
    return 1
  fi
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    if ! verify_completed_log_remote "${node}"; then
      log "ERROR: node${node} log does not contain complete fillrandomshard and mixgraphshard summaries"
      return 1
    fi
  done
  log "All ${TOTAL_COMPUTE_NODES} Prefix_dist benchmark summaries are complete"
}

main "$@"
