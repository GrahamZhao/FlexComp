#/bin/bash

trap 'kill $(jobs -p)' SIGINT

cores="40"
threads="1"
workloads="insert-only"
distribution="zipfian"
node=""

# 根据核心数生成physcpubind参数
# 核心数为2时：0,2
# 核心数为4时：0,2,4,6
# 核心数为8时：0,2,4,6,8,10,12,14
generate_physcpubind() {
    local n=$1
    local result=""
    
    # 生成从0开始的连续偶数序列
    for i in $(seq 0 $((n-1))); do
        local cpu=$((i * 2))
        if [ $i -eq 0 ]; then
            result="$cpu"
        else
            result="${result},${cpu}"
        fi
    done
    
    echo $result
}


for core in $cores; do
    for thread in $threads; do
        for dis in $distribution; do
            for file_name in $workloads; do
                echo "Running Redis with for $dis-$file_name thread $thread"
                sleep 60

                # 生成physcpubind参数
                physcpubind=$(generate_physcpubind $core)
                # 输出physcpubind的值以便调试
                echo "Generated physcpubind: ${physcpubind}"
                num=$((640000/thread))

                # memory node Server
                ssh skv-node3 "cd ./zqy/dLSM/build;
                nohup mpstat -P ${physcpubind} 1 > ../data/exp1/exp16_dlsm_$file_name-$dis-thread${thread}-core${core}-cpu.out 2>&1 & echo \$! > pid_mpstat.out;
                nohup numactl --physcpubind=${physcpubind} ./Server 19843 80 0 > log.out 2>&1 & echo \$! > pid_Server.out;
                echo "server";
                exit"

                # compute node Client
                echo "run node"

                sleep 2
                ./db_bench --benchmarks=fillrandom --threads=$thread --value_size=100 --num=$num --bloom_bits=10 --compute_node_id=0 --fixed_compute_shards_num=0 \
                >../data/exp1/exp16_dlsm_$file_name-$dis-thread$thread-core$core.txt 2>&1 & echo $! > pid_db_bench.out;
                echo "node 7"

                compute_node_id=1
                for n in $node; do
                    sleep 2
                    # ycsb
                    # ssh skv-node$n "cd ./zqy/dLSM/build; rm entry.data; nohup ./ycsbc $thread 4 $file_name $dis>../data/exp9_dlsm_$file_name-$dis-thread$thread-core$core.txt 2>&1 &; exit;"
                    # db_bench
                    ssh skv-node$n "cd ./zqy/dLSM/build;
                    rm entry.data;
                    nohup ./db_bench --benchmarks=fillrandom --threads=$thread --value_size=100 --num=$num --bloom_bits=10 --compute_node_id=$compute_node_id --fixed_compute_shards_num=0 \
                    >../data/exp1/exp16_dlsm_$file_name-$dis-thread$thread-core$core.txt 2>&1 & echo \$! > pid_db_bench.out;
                    echo "client";
                    exit"
                    echo "node $n"

                    compute_node_id=$((compute_node_id+1))
                done
               
                wait
                # sleep 60
                ssh skv-node3 "cd ./zqy/dLSM/build && ./kill_server.sh;
                exit;"
                echo "Finish $file_name"
                wait
            done
        done
    done
done

echo "Finished"

#kill compute node db_bench
# for n in $node; do
#     sleep 2
#     # ycsb
#     # ssh skv-node$n "cd ./zqy/dLSM/build; rm entry.data; nohup ./ycsbc $thread 4 $file_name $dis>../data/exp9_dlsm_$file_name-$dis-thread$thread-core$core.txt 2>&1 &; exit;"
#     # db_bench
#     ssh skv-node$n "cd ./zqy/dLSM/build && ./kill_client.sh;
#     echo "skv-node$n db_bench killed"
#     exit"
# done

# cd ~/zqy/dLSM/build && ./kill_client.sh