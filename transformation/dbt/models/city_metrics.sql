with totals as (
    select city, sum(demand)::bigint as demand,
           sum(cancellations)::bigint as cancellations,
           sum(revenue_cents)::bigint as revenue_cents,
           sum(trip_minutes)::bigint as trip_minutes
    from {{ ref('hourly') }}
    group by city
)
select *, round(100.0 * cancellations / demand, 2) as cancellation_pct,
       round(trip_minutes / nullif(demand - cancellations, 0), 2) as avg_minutes
from totals
