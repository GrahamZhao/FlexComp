#!/bin/bash

compute_node="4 3 6"
memory_node="1"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
local_build_dir="$script_dir/build"
remote_build_dir="\$HOME/zqy/dLSM/build"
local_monitor_dir="$HOME/zqy/CpuMonitor"
remote_monitor_dir="\$HOME/zqy/CpuMonitor"

kill_pid_if_matches() {
    local pid_file="$1"
    local expected_exe="$2"
    local expected_dir="$3"
    local label="$4"

    if [[ ! -f "$pid_file" ]]; then
        echo "$label: no pid file"
        return
    fi

    local pid
    pid="$(tr -d '[:space:]' < "$pid_file")"
    if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
        echo "$label: invalid pid file content"
        rm -f "$pid_file"
        return
    fi

    if ! kill -0 "$pid" 2>/dev/null; then
        echo "$label: pid $pid is not running"
        rm -f "$pid_file"
        return
    fi

    local exe_path
    local cwd_path
    exe_path="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
    cwd_path="$(readlink -f "/proc/$pid/cwd" 2>/dev/null || true)"

    if [[ "$exe_path" == "$expected_dir/$expected_exe" ]] || \
       [[ "$cwd_path" == "$expected_dir" && "$(basename "$exe_path")" == "$expected_exe" ]]; then
        kill -9 "$pid" 2>/dev/null || true
        echo "$label: killed $expected_exe pid $pid"
        rm -f "$pid_file"
        return
    fi

    echo "$label: skip pid $pid (exe=$exe_path cwd=$cwd_path)"
}

kill_python_pid_if_matches() {
    local pid_file="$1"
    local expected_script="$2"
    local expected_dir="$3"
    local label="$4"

    if [[ ! -f "$pid_file" ]]; then
        echo "$label: no pid file"
        return
    fi

    local pid
    pid="$(tr -d '[:space:]' < "$pid_file")"
    if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
        echo "$label: invalid pid file content"
        rm -f "$pid_file"
        return
    fi

    if ! kill -0 "$pid" 2>/dev/null; then
        echo "$label: pid $pid is not running"
        rm -f "$pid_file"
        return
    fi

    local exe_path
    local cwd_path
    local cmdline
    exe_path="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
    cwd_path="$(readlink -f "/proc/$pid/cwd" 2>/dev/null || true)"
    cmdline="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"

    if [[ "$cwd_path" == "$expected_dir" && "$cmdline" == *"$expected_script"* && "$(basename "$exe_path")" == python* ]]; then
        kill -9 "$pid" 2>/dev/null || true
        echo "$label: killed $expected_script pid $pid"
        rm -f "$pid_file"
        return
    fi

    echo "$label: skip pid $pid (exe=$exe_path cwd=$cwd_path cmdline=$cmdline)"
}

kill_local_client() {
    kill_pid_if_matches "$local_build_dir/pid_Client.out" "ycsbc" "$local_build_dir" "Client:local"
}

kill_local_cpumonitor() {
    kill_python_pid_if_matches "$local_monitor_dir/pid_cpumonitor.out" "cpumonitor.py" "$local_monitor_dir" "cpumonitor:local"
}

kill_remote_client() {
    local node="$1"
    ssh skv-node"$node" '
    build_dir='"$remote_build_dir"';
    pid_file="$build_dir/pid_Client.out";
    label="Client:node'"$node"'";

    if [[ ! -f "$pid_file" ]]; then
        echo "$label: no pid file";
        exit 0;
    fi

    pid="$(tr -d '"'"'[:space:]'"'"' < "$pid_file")";
    if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
        echo "$label: invalid pid file content";
        rm -f "$pid_file";
        exit 0;
    fi

    if ! kill -0 "$pid" 2>/dev/null; then
        echo "$label: pid $pid is not running";
        rm -f "$pid_file";
        exit 0;
    fi

    exe_path="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)";
    cwd_path="$(readlink -f "/proc/$pid/cwd" 2>/dev/null || true)";
    if [[ "$exe_path" == "$build_dir/ycsbc" ]] || [[ "$cwd_path" == "$build_dir" && "$(basename "$exe_path")" == "ycsbc" ]]; then
        kill -9 "$pid" 2>/dev/null || true;
        echo "$label: killed ycsbc pid $pid";
        rm -f "$pid_file";
        exit 0;
    fi

    echo "$label: skip pid $pid (exe=$exe_path cwd=$cwd_path)";
    '
}

kill_remote_python_monitor() {
    local node="$1"
    local pid_file_name="$2"
    local expected_script="$3"
    local label_prefix="$4"

    ssh skv-node"$node" '
    monitor_dir='"$remote_monitor_dir"';
    pid_file="$monitor_dir/'"$pid_file_name"'";
    label="'"$label_prefix"':node'"$node"'";

    if [[ ! -f "$pid_file" ]]; then
        echo "$label: no pid file";
        exit 0;
    fi

    pid="$(tr -d '"'"'[:space:]'"'"' < "$pid_file")";
    if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
        echo "$label: invalid pid file content";
        rm -f "$pid_file";
        exit 0;
    fi

    if ! kill -0 "$pid" 2>/dev/null; then
        echo "$label: pid $pid is not running";
        rm -f "$pid_file";
        exit 0;
    fi

    exe_path="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)";
    cwd_path="$(readlink -f "/proc/$pid/cwd" 2>/dev/null || true)";
    cmdline="$(tr '"'"'\0'"'"' '"'"' '"'"' < "/proc/$pid/cmdline" 2>/dev/null || true)";
    if [[ "$cwd_path" == "$monitor_dir" && "$cmdline" == *'"$expected_script"'* && "$(basename "$exe_path")" == python* ]]; then
        kill -9 "$pid" 2>/dev/null || true;
        echo "$label: killed '"$expected_script"' pid $pid";
        rm -f "$pid_file";
        exit 0;
    fi

    echo "$label: skip pid $pid (exe=$exe_path cwd=$cwd_path cmdline=$cmdline)";
    '
}

kill_remote_server() {
    local node="$1"
    ssh skv-node"$node" '
    build_dir='"$remote_build_dir"';
    pid_file="$build_dir/pid_Server.out";
    label="Server:node'"$node"'";

    if [[ ! -f "$pid_file" ]]; then
        echo "$label: no pid file";
        exit 0;
    fi

    pid="$(tr -d '"'"'[:space:]'"'"' < "$pid_file")";
    if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
        echo "$label: invalid pid file content";
        rm -f "$pid_file";
        exit 0;
    fi

    if ! kill -0 "$pid" 2>/dev/null; then
        echo "$label: pid $pid is not running";
        rm -f "$pid_file";
        exit 0;
    fi

    exe_path="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)";
    cwd_path="$(readlink -f "/proc/$pid/cwd" 2>/dev/null || true)";
    if [[ "$exe_path" == "$build_dir/Server" ]] || [[ "$cwd_path" == "$build_dir" && "$(basename "$exe_path")" == "Server" ]]; then
        kill -9 "$pid" 2>/dev/null || true;
        echo "$label: killed Server pid $pid";
        rm -f "$pid_file";
        exit 0;
    fi

    echo "$label: skip pid $pid (exe=$exe_path cwd=$cwd_path)";
    '
}

echo "Killing recorded ycsbc and monitor tasks on all compute nodes"
kill_local_client
kill_local_cpumonitor

for n in $compute_node; do
    sleep 1
    kill_remote_client "$n"
    kill_remote_python_monitor "$n" "pid_cpumonitor.out" "cpumonitor.py" "cpumonitor"
done

echo "Killing recorded Server and monitor tasks on all memory nodes"
for n in $memory_node; do
    sleep 1
    kill_remote_server "$n"
    kill_remote_python_monitor "$n" "pid_cpumonitor.out" "cpumonitor.py" "cpumonitor"
    kill_remote_python_monitor "$n" "pid_rdma_bw_monitor.out" "rdma_bw_monitor.py" "rdma_bw_monitor"
done

echo "Finished"
