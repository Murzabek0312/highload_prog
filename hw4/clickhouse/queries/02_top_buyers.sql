select user_id, sum(amount) as total_amount
from events
where event_type = 'purchase'
group by user_id
order by total_amount desc, user_id
limit 10;
