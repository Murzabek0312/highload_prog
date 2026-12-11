#!/usr/bin/env bash
set -euo pipefail

input=/events/events.csv
compose=(docker)
if [[ -n "${2:-}" ]]; then
    compose+=(--context "$2")
fi
compose+=(compose)

hdfs() {
    "${compose[@]}" exec -T namenode hdfs "$@"
}

run_job() {
    local mode=$1 output=$2 log=$3
    printf '\nMapReduce: %s\n' "$mode"
    if ! "${compose[@]}" run --rm --no-deps -T --entrypoint /bin/sh hdfs-init \
        /opt/hw4/job.sh "$mode" "$output" > "$log" 2>&1; then
        tail -n 100 "$log" >&2
        return 1
    fi
    grep -E '^[[:space:]]*(Map output records|Reduce input records|Combine (input|output) records|Bad rows)=' "$log" |
        awk -F= '
            { sub(/^[[:space:]]+/, "", $1); counters[$1] = $2 }
            END { for (key in counters) print key "=" counters[key] }
        ' |
        LC_ALL=C sort
}

replication_report() {
    local report
    if ! report=$(hdfs fsck "$input" -files -blocks -locations 2>&1); then
        printf '%s\n' "$report" >&2
        return 1
    fi
    grep -E 'Status:|Under-replicated blocks:|Number of data-nodes:|replication=|Live_repl=' <<< "$report"
}

wait_for_replication() {
    local expected=$1 attempt report under_replicated
    for ((attempt = 0; attempt < 30; attempt++)); do
        report=$(replication_report)
        under_replicated=$(awk '/Under-replicated blocks:/ {print $3}' <<< "$report")
        if [[ "$under_replicated" =~ ^[0-9]+$ ]]; then
            if [[ "$expected" == degraded && "$under_replicated" -gt 0 ]] ||
                [[ "$expected" == restored && "$under_replicated" -eq 0 ]]; then
                grep -v 'Live_repl=' <<< "$report"
                return
            fi
        fi
        sleep 2
    done
    printf '%s\n' "$report" >&2
    return 1
}

case "${1:-}" in
    fsck)
        printf 'DataNode и адреса реплик\n'
        hdfs dfsadmin -report -live | grep -E '^Live datanodes|^Name:|^Hostname:'
        printf '\nКоманда: hdfs fsck %s -files -blocks -locations\n\n' "$input"
        replication_report | sed -E 's/DatanodeInfoWithStorage\[([^,]+),[^]]+\]/\1/g'
        ;;
    combiner)
        logs=$(mktemp -d)
        trap 'rm -f "$logs"/{with.log,without.log,with.tsv,without.tsv}; rmdir "$logs"' EXIT
        suffix=${logs##*/}
        without=/results/without-"$suffix"
        with=/results/with-"$suffix"
        run_job without-combiner "$without" "$logs/without.log"
        run_job with-combiner "$with" "$logs/with.log"
        hdfs dfs -cat "$without/part-00000" > "$logs/without.tsv"
        hdfs dfs -cat "$with/part-00000" > "$logs/with.tsv"
        diff -u "$logs/without.tsv" "$logs/with.tsv"
        printf '\nРезультаты совпали\nТип\tКоличество\tСумма в сотых долях\n'
        cat "$logs/with.tsv"
        ;;
    outage)
        log=$(mktemp)
        trap 'rm -f "$log"' EXIT
        printf 'До отключения\n'
        wait_for_replication restored
        printf '\nОстанавливаем datanode-3\n'
        "${compose[@]}" stop datanode-3
        trap '"${compose[@]}" start datanode-3 >/dev/null; rm -f "$log"' EXIT
        wait_for_replication degraded

        bytes=$(hdfs dfs -cat "$input" | wc -c)
        expected=$(hdfs dfs -stat '%b' "$input")
        [[ "$bytes" -eq "$expected" ]]
        printf 'HDFS прочитал весь файл: %s байт\n' "$expected"
        run_job with-combiner "/results/outage-${log##*/}" "$log"

        printf '\nВозвращаем datanode-3\n'
        "${compose[@]}" start datanode-3
        trap 'rm -f "$log"' EXIT
        wait_for_replication restored
        ;;
    *)
        echo 'Использование: bash hadoop/verify.sh fsck|combiner|outage [docker-context]' >&2
        exit 1
        ;;
esac
