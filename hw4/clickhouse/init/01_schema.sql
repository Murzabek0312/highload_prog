create table events (
    event_time DateTime,
    event_type LowCardinality(String),
    user_id UInt64,
    country LowCardinality(String),
    amount Decimal(12, 2)
)
engine = MergeTree
partition by toYYYYMM(event_time)
order by (event_type, event_time, user_id);
