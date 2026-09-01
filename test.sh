#!/bin/bash

cores="1"
threads="10 20 40 60 80"
workloads="insert-only" # ycsb-a ycsb-b ycsb-c ycsb-d ycsb-e ycsb-f
value_sizes="400"
# value_sizes="8 40 104 232"

perload_ops=100000000
tran_ops="100000000"
distributions="zipfian"
system="funcLSM"
compute_nodes="6 4 3"
memory_nodes="1"

for value_size in $value_sizes; do
    for core in $cores; do
        for distribution in $distributions; do
            for workload in $workloads; do
                for thread in $threads; do
                    compute_node_id=1

                    #计算kvsize和ops
                    kv_size=$((24 + value_size))
                    if [ "$workload" = "ycsb-e" ] || [ "$workload" = "scan-only" ]; then
                        tran_ops="100000"
                    fi
                    # perload_ops=$((perload_ops * 400 / kv_size))
                    # tran_ops=$((tran_ops * 400 / kv_size))

                    #保存路径
                    save_path=~/zqy/dLSM/data/kvsize-impact/thread"${thread}"B_"$distribution"_"$system"_"$workload".txt

                    #计算物理核编号
                    generate_physcpubind() {
                        local n=$1
                        local result=""

                        for i in $(seq 0 $((n-1))); do
                            local cpu=$((i))
                            if [ $i -eq 0 ]; then
                                result="$cpu"
                            else
                                result="${result},${cpu}"
                            fi
                        done

                        echo "$result"
                    }

                    echo "Running Redis with for $distribution-$workload thread $thread"
                    sleep 2

                    physcpubind=$(generate_physcpubind "$core")
                    echo "Generated physcpubind: ${physcpubind}"

                    ssh skv-node$memory_nodes "cd ~/zqy/CpuMonitor;
                    nohup python3 cpumonitor.py Server > ./test_results/cpumonitor_"$distribution"_"$system"_"$workload".out 2>&1 & echo \$! > pid_cpumonitor.out;
                    nohup python3 rdma_bw_monitor.py > ./test_results/rdma_bw_monitor_"$distribution"_"$system"_"$workload".out 2>&1 & echo \$! > pid_rdma_bw_monitor.out;
                    cd ~/zqy/dLSM/build;
                    nohup numactl --physcpubind=${physcpubind} ./Server 19843 160 0 > log.out 2>&1 & echo \$! > pid_Server.out;
                    echo Server:node$memory_nodes;
                    exit"

                    for n in $compute_nodes; do
                        sleep 2
                        ssh skv-node$n "cd ~/zqy/CpuMonitor;
                        nohup python3 cpumonitor.py ycsbc > ./test_results/cpumonitor_"$distribution"_"$system"_"$workload".out 2>&1 & echo \$! > pid_cpumonitor.out;
                        cd ~/zqy/dLSM/build;
                        rm -f entry.data;
                        rm -rf /tmp/TimberSawtest-1000;
                        rm -f my.prof;
                        mkdir -p \"\$(dirname \"$save_path\")\";
                        nohup ./ycsbc $thread 4 $workload $distribution $perload_ops $tran_ops $compute_node_id $value_size > $save_path 2>&1 & echo \$! > pid_Client.out;
                        exit;"
                        echo "Client:node$n"
                        compute_node_id=$((compute_node_id + 2))
                    done

                    sleep 2
                    cd ~/zqy/CpuMonitor;
                    nohup python3 cpumonitor.py ycsbc > ./test_results/cpumonitor_"$distribution"_"$system"_"$workload".out 2>&1 & echo $! > pid_cpumonitor.out;
                    cd ~/zqy/dLSM/build
                    rm -f entry.data
                    rm -rf /tmp/TimberSawtest-1000
                    rm -f my.prof
                    mkdir -p "$(dirname "$save_path")"
                    nohup ./ycsbc "$thread" 4 "$workload" "$distribution" "$perload_ops" "$tran_ops" "$compute_node_id" "$value_size" > "$save_path" 2>&1 & echo $! > pid_Client.out


                    wait
                    sleep 10
                    cd ~/zqy/dLSM
                    sh ./kill_cluster.sh
                    echo "Finish $workload"

                    wait
                    echo "Finish $thread"
                    sleep 30
                done
            done
        done
    done
done