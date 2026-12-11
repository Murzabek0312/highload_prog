#!/bin/sh
set -eu

phase=${1:-}
key=hw4:leaderboard
players=4000
case "$phase" in
    baseline) multiplier=1 ;;
    update) multiplier=2 ;;
    status)
        redis-cli CONFIG GET appendonly maxmemory maxmemory-policy | paste - -
        redis-cli INFO persistence | tr -d '\r' | grep -E '^aof_(enabled|last_write_status):'
        redis-cli INFO commandstats | tr -d '\r' | grep -E '^cmdstat_(zadd|zrevrange):'
        printf 'ZCARD %s: %s\n' "$key" "$(redis-cli ZCARD "$key")"
        exit 0
        ;;
    *) echo 'Использование: load.sh baseline|update|status' >&2; exit 1 ;;
esac

printf 'Лидерборд: %s, %s операций ZADD\n' "$phase" "$players"
awk -v key="$key" -v limit="$players" -v multiplier="$multiplier" '
    BEGIN {
        for (i = 1; i <= limit; i++) {
            printf "ZADD %s %d player:%04d\r\n", key, i * multiplier, i
        }
    }
' | redis-cli --pipe

actual=$(redis-cli ZCARD "$key")
[ "$actual" -eq "$players" ]
printf 'ZCARD %s: %s\n' "$key" "$actual"
printf 'ZREVRANGE %s 0 4 WITHSCORES\n' "$key"
redis-cli ZREVRANGE "$key" 0 4 WITHSCORES | paste - -
