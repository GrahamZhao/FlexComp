#!/bin/bash

core="1"
threads="64"
workloads="read-only insert-only update-only scan-only" # ycsb-a ycsb-b ycsb-c ycsb-d ycsb-e ycsb-f
perload_ops="100000000"
tran_ops="100000000"
distributions="zipfian"
compute_nodes="4 3"
memory_nodes="1"

for distribution in $distributions; do
    for workload in $workloads; do
        if [ "$workload" = "ycsb-e" ] || [ "$workload" = "scan-only" ]; then
            tran_ops="100000"
        fi
        for thread in $threads; do
            compute_node_id=1
            save_path=~/zqy/dLSM/data/exp0427-extra/breakdown_dc_"$distribution"_funcLSM_"$workload".txt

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

            ssh skv-node$memory_nodes "cd ~/zqy/dLSM/build;
            nohup numactl --physcpubind=${physcpubind} ./Server 19843 160 0 > log.out 2>&1 & echo \$! > pid_Server.out;
            echo Server:node$memory_nodes;
            exit"

            for n in $compute_nodes; do
                sleep 2
                ssh skv-node$n "cd ~/zqy/dLSM/build;
                rm -f entry.data;
                rm -rf /tmp/TimberSawtest-1000;
                rm -f my.prof;
                mkdir -p \"\$(dirname \"$save_path\")\";
                nohup ./ycsbc $thread 4 $workload $distribution $perload_ops $tran_ops $compute_node_id > $save_path 2>&1 & echo \$! > pid_Client.out;
                exit;"
                echo "Client:node$n"
                compute_node_id=$((compute_node_id + 2))
            done

            sleep 2
            cd ~/zqy/dLSM/build || exit 1
            rm -f entry.data
            rm -rf /tmp/TimberSawtest-1000
            rm -f my.prof
            mkdir -p "$(dirname "$save_path")"
            nohup ./ycsbc "$thread" 4 "$workload" "$distribution" "$perload_ops" "$tran_ops" "$compute_node_id" > "$save_path" 2>&1 & echo $! > pid_Client.out


            wait
            sleep 10
            cd ~/zqy/dLSM || exit 1
            sh ./kill_cluster.sh
            echo "Finish $workload"

            wait
            echo "Finish $thread"
            sleep 30
        done
    done
done
