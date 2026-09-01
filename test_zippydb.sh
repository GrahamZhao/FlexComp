#!/usr/bin/env bash

# ZippyDB Prefix_dist reproduction for dLSM.
#
# Topology:
#   compute: skv-node7, skv-node4, skv-node3
#   memory:  skv-node1
#
# The paper-wide 50 M keys, 420 M requests, and default aggregate
# QPS(t) = 1000 * sin(0.000073 * t) + 4500 are divided evenly among the
# three compute processes.  Each process therefore loads 16,666,667 local
# keys and executes 140 M top-level requests.  The aggregate QPS parameters
# below are divided by TOTAL_COMPUTE_NODES automatically.

set -Eeuo pipefail

PROJECT_ROOT=/home/kvgroup/zqy/dLSM
BUILD_DIR=${PROJECT_ROOT}/build
DATA_ROOT=${PROJECT_ROOT}/data/zippydb
# node1's /home filesystem is full on this cluster, while its root filesystem
# has ample free space.  Keep only the memory-node runtime files under /tmp.
MEMORY_DATA_ROOT=/tmp/dlsm-zippydb
MEMORY_NODE=1
REMOTE_COMPUTE_SPECS=("4:1" "3:2")
LOCAL_COMPUTE_NODE=7
LOCAL_COMPUTE_ID=0
TOTAL_COMPUTE_NODES=3
COMPUTE_CONFIG_LINE="10.0.0.67 10.0.0.64 10.0.0.63"
MEMORY_CONFIG_LINE="10.0.0.61"

# Paper-scale Prefix_dist workload.  Directly running test_zippydb.sh always
# uses these long-running values; there is no smoke mode.
WORKLOAD_NUM=16666667
WORKLOAD_READS=140000000
SERVER_MEMORY_GB=160

# Aggregate QPS curve for all three compute processes:
#   QPS(t) = amplitude * sin(b * t + c) + base
# These defaults reproduce the paper.  They may also be overridden for one run
# through environment variables, for example:
#   ZIPPYDB_QPS_AMPLITUDE=0 ZIPPYDB_QPS_BASE=9000 ./test_zippydb.sh
ZIPPYDB_QPS_AMPLITUDE=${ZIPPYDB_QPS_AMPLITUDE:-1000}
ZIPPYDB_QPS_B=${ZIPPYDB_QPS_B:-0.000073}
ZIPPYDB_QPS_C=${ZIPPYDB_QPS_C:-0}
ZIPPYDB_QPS_BASE=${ZIPPYDB_QPS_BASE:-4500}
ZIPPYDB_QPS_NOISE=${ZIPPYDB_QPS_NOISE:-0}
ZIPPYDB_QPS_INTERVAL_MS=${ZIPPYDB_QPS_INTERVAL_MS:-5000}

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

PER_COMPUTE_QPS_AMPLITUDE=$(awk -v value="${ZIPPYDB_QPS_AMPLITUDE}" \
  -v nodes="${TOTAL_COMPUTE_NODES}" \
  'BEGIN { printf "%.15g", value / nodes }')
PER_COMPUTE_QPS_BASE=$(awk -v value="${ZIPPYDB_QPS_BASE}" \
  -v nodes="${TOTAL_COMPUTE_NODES}" \
  'BEGIN { printf "%.15g", value / nodes }')
EXPECTED_MIXGRAPH_HOURS=$(awk \
  -v requests="$((WORKLOAD_READS * TOTAL_COMPUTE_NODES))" \
  -v qps="${ZIPPYDB_QPS_BASE}" \
  'BEGIN { printf "%.1f", requests / qps / 3600 }')
EXPECTED_DURATION_TEXT="approximately ${EXPECTED_MIXGRAPH_HOURS} hours for the MixGraph phase"

if [[ ${ZIPPYDB_WORKER:-0} != 1 ]]; then
  case ${1:-} in
    '')
      ;;
    -h|--help)
      printf 'Usage: %s\n' "$0"
      printf 'Runs the paper-scale Prefix_dist workload in the background:\n'
      printf '  50,000,001 keys and 420,000,000 requests across node7/4/3\n'
      printf '  aggregate QPS(t) = amplitude * sin(b * t + c) + base\n'
      printf 'Default QPS parameters: amplitude=1000 b=0.000073 c=0 base=4500\n'
      printf 'Effective aggregate QPS: %s*sin(%s*t+%s)+%s\n' \
        "${ZIPPYDB_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
        "${ZIPPYDB_QPS_C}" "${ZIPPYDB_QPS_BASE}"
      printf 'Effective per-compute QPS: %s*sin(%s*t+%s)+%s\n' \
        "${PER_COMPUTE_QPS_AMPLITUDE}" "${ZIPPYDB_QPS_B}" \
        "${ZIPPYDB_QPS_C}" "${PER_COMPUTE_QPS_BASE}"
      printf 'Environment overrides: ZIPPYDB_QPS_AMPLITUDE, ZIPPYDB_QPS_B,\n'
      printf '  ZIPPYDB_QPS_C, ZIPPYDB_QPS_BASE, ZIPPYDB_QPS_NOISE,\n'
      printf '  ZIPPYDB_QPS_INTERVAL_MS\n'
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

RUN_ID=${RUN_ID:-prefix_dist_3cn1mn_$(date +%Y%m%d_%H%M%S)}
RUN_DIR=${DATA_ROOT}/${RUN_ID}
SERVER_PID_FILE=${MEMORY_DATA_ROOT}/pid_Server_zippydb.out
DB_PID_FILE=${BUILD_DIR}/pid_db_bench_zippydb.out
MASTER_PID_FILE=${PROJECT_ROOT}/test_zippydb_master.pid
SCRIPT_PATH=${PROJECT_ROOT}/test_zippydb.sh

# A normal invocation is a lightweight launcher.  It starts a worker copy of
# this script under nohup, records all runtime metadata, prints the useful
# follow-up commands, and returns to the shell immediately.
if [[ ${ZIPPYDB_WORKER:-0} != 1 ]]; then
  short_hostname=$(hostname -s)
  if [[ ${short_hostname} != *node7* ]]; then
    printf 'ERROR: test_zippydb.sh must be launched on node7; current host is %s\n' \
      "${short_hostname}" >&2
    exit 1
  fi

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

  mkdir -p "${RUN_DIR}"
  nohup env ZIPPYDB_WORKER=1 RUN_ID="${RUN_ID}" \
    bash "${SCRIPT_PATH}" \
    > "${RUN_DIR}/master.log" 2>&1 < /dev/null &
  worker_pid=$!
  printf '%s\n' "${worker_pid}" > "${MASTER_PID_FILE}"
  printf '%s\n' "${RUN_ID}" > "${DATA_ROOT}/current_prefix_dist_run"
  ln -sfn "${RUN_ID}" "${DATA_ROOT}/latest_prefix_dist_run"

  sleep 1
  if ! kill -0 "${worker_pid}" >/dev/null 2>&1; then
    printf 'ERROR: ZippyDB test master exited during startup. Log follows:\n' >&2
    sed -n '1,160p' "${RUN_DIR}/master.log" >&2 || true
    exit 1
  fi

  printf 'ZippyDB Prefix_dist started in the background.\n'
  printf 'SCALE=paper (50,000,001 keys; 420,000,000 requests)\n'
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

SERVER_STARTED=0
LOCAL_DB_STARTED=0
LOCAL_DB_PID=""
STARTED_REMOTE_NODES=()
CONFIG_INSTALLED=0

DB_BENCH_COMMON_ARGS=(
  "--benchmarks=fillrandomshard,mixgraphshard"
  "--threads=1"
  "--num=${WORKLOAD_NUM}"
  "--reads=${WORKLOAD_READS}"
  "--key_size=48"
  "--value_size=43"
  "--compression_ratio=0.5"
  "--cache_size=268435456"
  "--bloom_bits=10"
  "--fixed_compute_shards_num=0"
  "--keyrange_dist_a=14.18"
  "--keyrange_dist_b=-2.917"
  "--keyrange_dist_c=0.0164"
  "--keyrange_dist_d=-0.08082"
  "--keyrange_num=30"
  "--key_dist_a=0.002312"
  "--key_dist_b=0.3467"
  "--value_theta=0"
  "--value_k=0.2615"
  "--value_sigma=25.45"
  "--mix_max_value_size=1024"
  "--iter_theta=0"
  "--iter_k=2.517"
  "--iter_sigma=14.236"
  "--mix_max_scan_len=10000"
  "--mix_get_ratio=0.83"
  "--mix_put_ratio=0.14"
  "--mix_seek_ratio=0.03"
  "--sine_mix_rate=1"
  "--sine_mix_rate_interval_milliseconds=${ZIPPYDB_QPS_INTERVAL_MS}"
  "--sine_mix_rate_noise=${ZIPPYDB_QPS_NOISE}"
  "--sine_a=${PER_COMPUTE_QPS_AMPLITUDE}"
  "--sine_b=${ZIPPYDB_QPS_B}"
  "--sine_c=${ZIPPYDB_QPS_C}"
  "--sine_d=${PER_COMPUTE_QPS_BASE}"
)

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*"
}

remote_host() {
  printf 'skv-node%s' "$1"
}

assert_local_process_absent() {
  local process_name=$1
  if pgrep -x "${process_name}" >/dev/null 2>&1; then
    log "ERROR: node${LOCAL_COMPUTE_NODE} already has a running ${process_name} process"
    pgrep -ax "${process_name}" || true
    return 1
  fi
}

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

install_remote_connection_config() {
  local node=$1
  local runtime_root=$2
  local host compute_token
  host=$(remote_host "${node}")
  # ssh joins command arguments into a remote shell command.  Passing the
  # space-separated compute line directly would therefore split it into
  # several positional arguments.  Use a comma-separated transport token and
  # reconstruct the exact line on the remote host.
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

on_signal() {
  log "Received a termination signal"
  exit 130
}

trap cleanup EXIT
trap on_signal INT TERM

start_server() {
  local host node_run_dir
  host=$(remote_host "${MEMORY_NODE}")
  node_run_dir=${MEMORY_DATA_ROOT}/${RUN_ID}/node${MEMORY_NODE}
  # Set the ownership flag before SSH so cleanup also handles a process that
  # starts successfully but fails the immediate post-launch health check.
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

local_log_has_error() {
  local log_file=${RUN_DIR}/node${LOCAL_COMPUTE_NODE}/db_bench_node${LOCAL_COMPUTE_NODE}.log
  [[ -f ${log_file} ]] || return 1
  grep -Eiq 'Invalid MixGraph configuration|connect error|open error|failed to establish TCP connection|barrier round [0-9]+ failed|Possible RDMA HW deadlock|got bad completion|Corruption: bad entry in block|Corruption: corrupted key|Corruption: corrupted internal key|FATAL|Segmentation fault|Assertion.*failed|Aborted' "${log_file}"
}

remote_log_has_error() {
  local node=$1
  local host log_file
  host=$(remote_host "${node}")
  log_file=${DATA_ROOT}/${RUN_ID}/node${node}/db_bench_node${node}.log
  ssh "${host}" "test -f '${log_file}' && grep -Eiq 'Invalid MixGraph configuration|connect error|open error|failed to establish TCP connection|barrier round [0-9]+ failed|Possible RDMA HW deadlock|got bad completion|Corruption: bad entry in block|Corruption: corrupted key|Corruption: corrupted internal key|FATAL|Segmentation fault|Assertion.*failed|Aborted' '${log_file}'"
}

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

verify_completed_log_local() {
  local log_file=${RUN_DIR}/node${LOCAL_COMPUTE_NODE}/db_bench_node${LOCAL_COMPUTE_NODE}.log
  grep -q 'fillrandomshard' "${log_file}" &&
    grep -q 'mixgraphshard' "${log_file}" &&
    grep -q 'Gets:' "${log_file}"
}

verify_completed_log_remote() {
  local node=$1
  local host log_file
  host=$(remote_host "${node}")
  log_file=${DATA_ROOT}/${RUN_ID}/node${node}/db_bench_node${node}.log
  ssh "${host}" "grep -q 'fillrandomshard' '${log_file}' && grep -q 'mixgraphshard' '${log_file}' && grep -q 'Gets:' '${log_file}'"
}

main() {
  mkdir -p "${RUN_DIR}/node${LOCAL_COMPUTE_NODE}"
  ln -sfn "${RUN_ID}" "${DATA_ROOT}/latest_prefix_dist_run"
  printf '%s\n' "${RUN_ID}" > "${DATA_ROOT}/current_prefix_dist_run"

  {
    printf 'run_id=%s\n' "${RUN_ID}"
    printf 'scale=paper\n'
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

  log "Run ID: ${RUN_ID}"
  log "Scale: paper (50,000,001 keys and 420,000,000 requests in aggregate)"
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

  log "Installing the temporary node7/node4/node3 connection configuration"
  install_three_node_connection_configs

  log "Starting memory server on node${MEMORY_NODE} with ${SERVER_MEMORY_GB} GB"
  start_server
  sleep 5
  if ! pid_matches_remote "${MEMORY_NODE}" "${SERVER_PID_FILE}" Server; then
    log "ERROR: node${MEMORY_NODE} Server did not remain alive"
    return 1
  fi
  for spec in "${REMOTE_COMPUTE_SPECS[@]}"; do
    node=${spec%%:*}
    compute_id=${spec##*:}
    log "Starting db_bench on node${node} with --compute_node_id=${compute_id}"
    start_remote_compute "${node}" "${compute_id}"
    sleep 2
  done

  log "Starting db_bench on node${LOCAL_COMPUTE_NODE} with --compute_node_id=${LOCAL_COMPUTE_ID}"
  start_local_compute

  log "All ${TOTAL_COMPUTE_NODES} clients were launched; checking startup health for 30 seconds"
  local live
  for _ in $(seq 1 6); do
    sleep 5
    live=$(count_live_clients)
    if [[ ${live} -ne ${TOTAL_COMPUTE_NODES} ]]; then
      log "ERROR: only ${live}/${TOTAL_COMPUTE_NODES} db_bench processes remain alive during startup"
      return 1
    fi
    if check_any_client_error; then
      return 1
    fi
  done

  log "Startup health check passed: Server and all ${TOTAL_COMPUTE_NODES} db_bench processes are alive"
  log "Per-node workload: ${WORKLOAD_NUM}-key fill followed by ${WORKLOAD_READS} Prefix_dist requests"
  log "Expected duration: ${EXPECTED_DURATION_TEXT}"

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
