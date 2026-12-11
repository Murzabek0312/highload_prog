select country, quantiles(0.5, 0.9, 0.99)(amount) as amount_quantiles
from events
group by country
order by country;
