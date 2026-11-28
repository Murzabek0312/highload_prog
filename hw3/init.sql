create table if not exists processed_events (
    event_id uuid not null,
    user_id text not null,
    seq bigint not null,
    consumer_id text not null,
    topic text not null,
    partition_id integer not null,
    kafka_offset bigint not null,
    stored_at timestamptz not null default clock_timestamp()
);

alter table processed_events
    add column if not exists store_order bigint generated always as identity;

create unique index if not exists processed_events_event_id_idx on processed_events (event_id);

create table if not exists processing_stats (
    id boolean primary key check (id),
    dropped_duplicates bigint not null default 0
);

insert into processing_stats (id) values (true) on conflict do nothing;
