{{ config(
    materialized='table',
    schema='marts',
    order_by=['organization_id', 'location_id', 'session_date']
) }}

-- Per-Organization daily GA4 fact, rolled up to location + source/medium.
-- Rails dashboards query this table filtered by organization_id.
select
    organization_id,
    location_id,
    session_date,
    source,
    medium,
    sum(sessions) as sessions,
    sum(new_users) as new_users,
    sum(total_users) as total_users,
    sum(page_views) as page_views,
    avg(bounce_rate) as bounce_rate,
    avg(avg_session_duration) as avg_session_duration,
    avg(page_views_per_session) as page_views_per_session
from {{ ref('int_ga4__sessions_with_location') }}
group by
    organization_id,
    location_id,
    session_date,
    source,
    medium
