-- Databases for the MLAP pipeline.
-- raw_*   — Airbyte-landed tables (one schema per source)
-- stg_*   — dbt staging layer (typed, cleaned)
-- int_*   — dbt intermediate layer (joined to mapping tables)
-- mart_*  — dbt marts (per-Organization, queried by Rails)

CREATE DATABASE IF NOT EXISTS raw_ga4;
CREATE DATABASE IF NOT EXISTS raw_google_ads;
CREATE DATABASE IF NOT EXISTS raw_gsc;
CREATE DATABASE IF NOT EXISTS stg;
CREATE DATABASE IF NOT EXISTS intermediate;
CREATE DATABASE IF NOT EXISTS marts;

-- Rails-replicated mapping tables live here (populated by a dbt source or
-- a small Dagster asset that reads from Rails Postgres).
CREATE DATABASE IF NOT EXISTS rails_mirror;
