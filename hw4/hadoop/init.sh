#!/bin/sh
set -eu

# Дожидаемся всех трёх DataNode, чтобы каждый блок сразу получил три реплики.
attempt=0
until hdfs dfsadmin -report -live | grep -q '^Live datanodes (3):'; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 60 ]; then
        echo 'Три DataNode не зарегистрировались' >&2
        exit 1
    fi
    sleep 2
done

hdfs dfsadmin -safemode wait
input=/events/events.csv
if hdfs dfs -test -e "$input"; then
    hdfs dfs -ls "$input"
    exit 0
fi

file=$(mktemp)
trap 'rm -f "$file"' EXIT
/opt/hw4/events generate > "$file"
hdfs dfs -mkdir -p /events /results
hdfs dfs -put "$file" "$input"
hdfs dfs -ls "$input"
