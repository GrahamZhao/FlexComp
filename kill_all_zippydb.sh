#!/usr/bin/env bash

# Stop every process owned by the ZippyDB 3CN/1MN experiment.
# Run this script on skv-node7.

set -Eeuo pipefail

PROJECT_ROOT=/home/kvgroup/zqy/dLSM
BUILD_DIR=${PROJECT_ROOT}/build
DATA_ROOT=${PROJECT_ROOT}/data/zippydb
MEMORY_DATA_ROOT=/tmp/dlsm-zippydb
MASTER_PID_FILE=${PROJECT_ROOT}/test_zippydb_master.pid
DB_PID_FILE=${BUILD_DIR}/pid_db_bench_zippydb.out
SERVER_PID_FILE=${MEMORY_DATA_ROOT}/pid_Server_zippydb.out
REMOTE_COMPUTE_NODES=(4 3)
MEMORY_NODE=1

MASTER_PIDS=()
FAILED=0

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*"
}

remember_master_pids() {
  local candidates=()
  local pid
  mapfile -t candidates < <(
    {
      if [[ -r ${MASTER_PID_FILE} ]]; then
        sed -n '1p' "${MASTER_PID_FILE}"
      fi
      pgrep -x bash || true
    } | awk '/^[0-9]+$/' | sort -un
  )
  MASTER_PIDS=()
  for pid in "${candidates[@]}"; do
    if pid_is_test_master "${pid}"; then
      MASTER_PIDS+=("${pid}")
    fi
  done
}

pid_is_test_master() {
  local pid=$1
  local argv=()
  [[ ${pid} =~ ^[0-9]+$ ]] || return 1
  kill -0 "${pid}" >/dev/null 2>&1 || return 1
  [[ -r /proc/${pid}/cmdline ]] || return 1
  mapfile -d '' -t argv < "/proc/${pid}/cmdline"
  (( ${#argv[@]} >= 2 )) || return 1
  [[ ${argv[0]##*/} == bash && ${argv[1]} == "${PROJECT_ROOT}/test_zippydb.sh" ]]
}

signal_master() {
  remember_master_pids
  if (( ${#MASTER_PIDS[@]} == 0 )); then
    log "No running test_zippydb.sh master found on node7"
    return 0
  fi

  local pid
  for pid in "${MASTER_PIDS[@]}"; do
    if pid_is_test_master "${pid}"; then
      log "Sending TERM to test master PID ${pid} on node7"
      kill -TERM "${pid}" >/dev/null 2>&1 || true
    fi
  done
}

finish_master() {
  local pid alive iteration
  for iteration in $(seq 1 20); do
    alive=0
    for pid in "${MASTER_PIDS[@]}"; do
      if kill -0 "${pid}" >/dev/null 2>&1; then
        alive=1
      fi
    done
    (( alive == 0 )) && break
    sleep 0.5
  done

  for pid in "${MASTER_PIDS[@]}"; do
    if kill -0 "${pid}" >/dev/null 2>&1; then
      log "Master PID ${pid} did not exit after TERM; sending KILL"
      kill -KILL "${pid}" >/dev/null 2>&1 || true
    fi
  done
  rm -f "${MASTER_PID_FILE}"
}

stop_local_exact_processes() {
  local process_name=$1
  local pid_file=$2
  local pids=()
  local remaining=()
  local iteration pid

  mapfile -t pids < <(pgrep -x "${process_name}" || true)
  if (( ${#pids[@]} == 0 )); then
    log "No ${process_name} process found on node7"
    rm -f "${pid_file}"
    return 0
  fi

  log "Stopping ${process_name} on node7: ${pids[*]}"
  kill -TERM "${pids[@]}" >/dev/null 2>&1 || true
  for iteration in $(seq 1 20); do
    remaining=()
    for pid in "${pids[@]}"; do
      if kill -0 "${pid}" >/dev/null 2>&1; then
        remaining+=("${pid}")
      fi
    done
    (( ${#remaining[@]} == 0 )) && break
    sleep 0.5
  done

  if (( ${#remaining[@]} > 0 )); then
    log "Sending KILL to remaining ${process_name} on node7: ${remaining[*]}"
    kill -KILL "${remaining[@]}" >/dev/null 2>&1 || true
    sleep 1
  fi
  rm -f "${pid_file}"

  if pgrep -x "${process_name}" >/dev/null 2>&1; then
    log "ERROR: ${process_name} is still present on node7"
    pgrep -ax "${process_name}" || true
    return 1
  fi
}

stop_remote_exact_processes() {
  local node=$1
  local process_name=$2
  local pid_file=$3
  ssh "skv-node${node}" bash -s -- "${node}" "${process_name}" "${pid_file}" <<'REMOTE'
set -u
node=$1
process_name=$2
pid_file=$3
pids=()
remaining=()
mapfile -t pids < <(pgrep -x "${process_name}" || true)
if (( ${#pids[@]} == 0 )); then
  printf '[node%s] No %s process found\n' "${node}" "${process_name}"
  rm -f "${pid_file}"
  exit 0
fi

printf '[node%s] Stopping %s: %s\n' "${node}" "${process_name}" "${pids[*]}"
kill -TERM "${pids[@]}" >/dev/null 2>&1 || true
for iteration in $(seq 1 20); do
  remaining=()
  for pid in "${pids[@]}"; do
    if kill -0 "${pid}" >/dev/null 2>&1; then
      remaining+=("${pid}")
    fi
  done
  (( ${#remaining[@]} == 0 )) && break
  sleep 0.5
done

if (( ${#remaining[@]} > 0 )); then
  printf '[node%s] Sending KILL to remaining %s: %s\n' \
    "${node}" "${process_name}" "${remaining[*]}"
  kill -KILL "${remaining[@]}" >/dev/null 2>&1 || true
  sleep 1
fi
rm -f "${pid_file}"

if pgrep -x "${process_name}" >/dev/null 2>&1; then
  printf '[node%s] ERROR: %s is still present\n' "${node}" "${process_name}" >&2
  pgrep -ax "${process_name}" >&2 || true
  exit 1
fi
REMOTE
}

restore_connection_configs() {
  local run_id local_backup node runtime_root
  [[ -r ${DATA_ROOT}/current_prefix_dist_run ]] || return 0
  run_id=$(sed -n '1p' "${DATA_ROOT}/current_prefix_dist_run")
  [[ -n ${run_id} ]] || return 0

  local_backup=${DATA_ROOT}/${run_id}/node7/connection.conf.before_zippydb
  if [[ -r ${local_backup} ]]; then
    cp -p "${local_backup}" "${PROJECT_ROOT}/connection.conf"
    log "Restored node7 connection.conf from run ${run_id}"
  fi

  for node in "${REMOTE_COMPUTE_NODES[@]}" "${MEMORY_NODE}"; do
    if [[ ${node} -eq ${MEMORY_NODE} ]]; then
      runtime_root=${MEMORY_DATA_ROOT}
    else
      runtime_root=${DATA_ROOT}
    fi
    ssh "skv-node${node}" bash -s -- "${PROJECT_ROOT}" "${runtime_root}" \
      "${run_id}" "${node}" <<'REMOTE'
set -u
project_root=$1
runtime_root=$2
run_id=$3
node=$4
backup=${runtime_root}/${run_id}/node${node}/connection.conf.before_zippydb
if [[ -r ${backup} ]]; then
  cp -p "${backup}" "${project_root}/connection.conf"
  printf '[node%s] Restored connection.conf from run %s\n' "${node}" "${run_id}"
fi
REMOTE
  done
}

verify_cluster_is_stopped() {
  local node
  if pgrep -x db_bench >/dev/null 2>&1; then
    log "ERROR: node7 still has db_bench"
    FAILED=1
  fi
  for node in "${REMOTE_COMPUTE_NODES[@]}"; do
    if ssh "skv-node${node}" 'pgrep -x db_bench >/dev/null 2>&1'; then
      log "ERROR: node${node} still has db_bench"
      FAILED=1
    fi
  done
  if ssh "skv-node${MEMORY_NODE}" 'pgrep -x Server >/dev/null 2>&1'; then
    log "ERROR: node${MEMORY_NODE} still has Server"
    FAILED=1
  fi
}

main() {
  local short_hostname node
  short_hostname=$(hostname -s)
  if [[ ${short_hostname} != *node7* ]]; then
    log "ERROR: this script must be run on node7; current host is ${short_hostname}"
    return 1
  fi

  log "Stopping all processes from the ZippyDB 3CN/1MN experiment"
  signal_master

  stop_local_exact_processes db_bench "${DB_PID_FILE}" || FAILED=1
  for node in "${REMOTE_COMPUTE_NODES[@]}"; do
    stop_remote_exact_processes "${node}" db_bench "${DB_PID_FILE}" || FAILED=1
  done
  stop_remote_exact_processes "${MEMORY_NODE}" Server "${SERVER_PID_FILE}" || FAILED=1
  restore_connection_configs || FAILED=1
  finish_master
  verify_cluster_is_stopped

  if (( FAILED != 0 )); then
    log "ZippyDB cleanup finished with errors; inspect the messages above"
    return 1
  fi
  log "Cleanup complete: no db_bench remains on node7/4/3 and no Server remains on node1"
}

main "$@"
