#!/bin/sh
set -eu

mode=${1:?Укажи with-combiner или without-combiner}
output=${2:?Укажи новый каталог результатов в HDFS}
case "$mode" in
    with-combiner) set -- -combiner '/opt/hw4/events aggregate' ;;
    without-combiner) set -- ;;
    *) echo "Неизвестный режим: $mode" >&2; exit 1 ;;
esac

exec hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.framework.name=local \
    -D mapreduce.job.name="hw4-$mode" \
    -input /events/events.csv \
    -output "$output" \
    -mapper '/opt/hw4/events map' \
    -reducer '/opt/hw4/events aggregate' \
    -numReduceTasks 1 \
    "$@"
