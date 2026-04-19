{{ config(materialized='view') }}

-- Stage GA4 traffic_sources: parse YYYYMMDD date strings into proper dates,
-- drop Airbyte metadata columns, keep the minimal shape downstream joins expect.
select
    toDate(concat(substring(date, 1, 4), '-', substring(date, 5, 2), '-', substring(date, 7, 2))) as session_date,
    property_id,
    sessionSource as source,
    sessionMedium as medium,
    sessions,
    newUsers as new_users,
    totalUsers as total_users,
    screenPageViews as page_views,
    bounceRate as bounce_rate,
    sessionsPerUser as sessions_per_user,
    averageSessionDuration as avg_session_duration,
    screenPageViewsPerSession as page_views_per_session,
    _airbyte_extracted_at as ingested_at
from {{ source('raw_ga4', 'traffic_sources') }}
