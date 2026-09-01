#!/bin/bash

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
build_dir="$script_dir/build"
pid_file="$build_dir/pid_Server.out"

if [[ ! -f "$pid_file" ]]; then
    echo "Server: no pid file"
    exit 0
fi

pid="$(tr -d '[:space:]' < "$pid_file")"
if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
    echo "Server: invalid pid file content"
    rm -f "$pid_file"
    exit 0
fi

if ! kill -0 "$pid" 2>/dev/null; then
    echo "Server: pid $pid is not running"
    rm -f "$pid_file"
    exit 0
fi

exe_path="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
cwd_path="$(readlink -f "/proc/$pid/cwd" 2>/dev/null || true)"

if [[ "$exe_path" == "$build_dir/Server" ]] || [[ "$cwd_path" == "$build_dir" && "$(basename "$exe_path")" == "Server" ]]; then
    kill -9 "$pid" 2>/dev/null || true
    echo "Server: killed Server pid $pid"
    rm -f "$pid_file"
    exit 0
fi

echo "Server: skip pid $pid (exe=$exe_path cwd=$cwd_path)"
