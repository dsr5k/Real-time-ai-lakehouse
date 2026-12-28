select * from {{ ref('city_metrics') }}
where demand <= 0 or cancellation_pct not between 0 and 100
   or revenue_cents < 0 or (demand > cancellations and coalesce(avg_minutes,0) <= 0)
