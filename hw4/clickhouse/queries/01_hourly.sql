select
    event_type,
    toStartOfHour(event_time) as event_hour,
    count() as events
from events
group by event_type, event_hour
order by event_hour, event_type;
