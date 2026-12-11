create user analyst_ro identified with sha256_hash by '02f4080985353ef0527566dccf42c2a09cda0a6cb1795a0e8f75609d7bc80b93';

grant select on default.events to analyst_ro;

create settings profile analyst_limits
    settings readonly = 1, max_memory_usage = 2000000000, max_execution_time = 30
    to analyst_ro;

create quota analyst_hourly
    for interval 1 hour max queries = 100
    to analyst_ro;
