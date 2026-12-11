#!/usr/bin/env bash
set -euo pipefail

compose=(docker)
if [[ -n "${2:-}" ]]; then
    compose+=(--context "$2")
fi
compose+=(compose)

analyst() {
    "${compose[@]}" exec -T clickhouse clickhouse-client \
        --user analyst_ro --password hw4-local-analyst "$@"
}

admin() {
    "${compose[@]}" exec -T clickhouse sh -ec \
        'exec clickhouse-client --user default --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"
}

case "${1:-}" in
    hourly)
        sql=clickhouse/queries/01_hourly.sql
        result=$(mktemp)
        trap 'rm -f "$result"' EXIT
        cat "$sql"
        printf '\nПервые 12 строк результата\n'
        analyst --format TSVWithNames < "$sql" > "$result"
        head -n 13 "$result"
        printf 'Всего групп: %s\n' "$(( $(wc -l < "$result") - 1 ))"
        ;;
    top)
        sql=clickhouse/queries/02_top_buyers.sql
        cat "$sql"
        analyst --format PrettyCompact < "$sql"
        ;;
    quantiles)
        sql=clickhouse/queries/03_quantiles.sql
        cat "$sql"
        analyst --format PrettyCompact < "$sql"
        ;;
    check)
        admin --query "
            select count() as events, min(event_time), max(event_time),
                min(user_id), max(user_id), countIf(event_type in ('view', 'click') and amount != 0)
            from events
            format Vertical
        "
        admin --query 'select event_type, count(), min(amount), max(amount) from events group by event_type order by event_type'
        analyst --query "select name, value from system.settings where name in ('readonly', 'max_memory_usage', 'max_execution_time')"
        admin --query 'show create quota analyst_hourly'
        if write_result=$(analyst --query 'insert into events select * from events limit 0' 2>&1); then
            echo 'analyst_ro получил право записи' >&2
            exit 1
        fi
        grep -E 'READONLY|ACCESS_DENIED' <<< "$write_result"
        ;;
    *)
        echo 'Использование: bash clickhouse/verify.sh hourly|top|quantiles|check [docker-context]' >&2
        exit 1
        ;;
esac
