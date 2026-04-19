{{ config(materialized='view') }}

-- Attach organization_id + location_id to each GA4 row via the
-- Rails-replicated property→location mapping. Rails stores the full resource
-- name ("properties/325658320"); Airbyte lands just the numeric ID, so we
-- strip the prefix for the join.
select
    s.session_date,
    s.property_id,
    m.organization_id,
    m.location_id,
    s.source,
    s.medium,
    s.sessions,
    s.new_users,
    s.total_users,
    s.page_views,
    s.bounce_rate,
    s.sessions_per_user,
    s.avg_session_duration,
    s.page_views_per_session
from {{ ref('stg_ga4__traffic_sources') }} as s
inner join {{ source('rails_mirror', 'ga4_property_location_mappings') }} as m
    on s.property_id = replaceOne(m.ga4_property, 'properties/', '')
