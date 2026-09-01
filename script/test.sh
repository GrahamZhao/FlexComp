

#/bin/bash

trap 'kill $(jobs -p)' SIGINT

workloads="insert-only"
threads="1"
distribution="zipfian"
node=""

for thread in $threads; do
    for dis in $distribution; do
        for file_name in $workloads; do
            echo "Running Redis with for $dis-$file_name thread $thread"
            sleep 30
            # memory node Server
            ssh skv-node1 "/bin/bash -c 'cd ./zqy/dLSM/build-asan && sh ./run_client.sh'; exit;"
            echo "run node"
            # compute node Client
            for n in $node; do
                sleep 2
                ssh skv-node$n "cd ./zqy/dLSM/build; rm entry.data; nohup ./ycsbc $thread 4 $file_name $dis>../data/exp7_dlsm_$file_name-$dis-thread$thread-core2.txt 2>&1 &; exit;"
                echo "node $n"
            done
            sleep 2
            rm entry.data
            ./ycsbc $thread 4 $file_name $dis>../data/exp8_dlsm_$file_name-$dis-thread$thread-core2.txt 2>&1;
            echo "node 7"
            # sleep 30
            ssh skv-node1 "/bin/bash -c 'cd ./zqy/dLSM/build-asan && sh ./kill_client.sh'; exit;"
            echo "Finish $file_name"
            wait
        done
    done
done

echo "Finished"