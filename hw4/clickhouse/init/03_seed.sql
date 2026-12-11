insert into events (event_time, event_type, user_id, country, amount)
with
    toDateTime('2026-09-01 00:00:00', 'UTC') as period_start,
    toDateTime('2026-12-01 00:00:00', 'UTC') as period_end,
    rand(1) % 100 as event_roll,
    rand(5) % 10000 as amount_roll
select
    period_start + rand(2) % dateDiff('second', period_start, period_end),
    multiIf(
        event_roll < 50, 'view',
        event_roll < 75, 'click',
        event_roll < 88, 'add_to_cart',
        event_roll < 98, 'purchase',
        'refund'
    ) as event_type,
    1 + rand(3) % 100000,
    ['RU', 'KZ', 'AM', 'BY', 'UZ'][1 + rand(4) % 5],
    toDecimal64(
        if(event_type in ('view', 'click'), 0, 100 + intDiv(amount_roll * amount_roll, 10000)),
        2
    ) / 100
from numbers(10000000)
settings max_threads = 2;
