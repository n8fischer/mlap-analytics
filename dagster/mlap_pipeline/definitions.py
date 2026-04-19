import os

from dagster import Definitions, EnvVar, load_assets_from_modules

from mlap_pipeline.assets import (
    airbyte_bootstrap,
    clickhouse_load,
    ga4_onboarding,
    rails_mirror,
)
from mlap_pipeline.resources import (
    AirbyteAPIResource,
    ClickHouseResource,
    RailsCredentialsResource,
    RailsPostgresResource,
)

all_assets = load_assets_from_modules(
    [airbyte_bootstrap, clickhouse_load, ga4_onboarding, rails_mirror]
)

defs = Definitions(
    assets=all_assets,
    resources={
        "airbyte": AirbyteAPIResource(
            api_url=EnvVar("AIRBYTE_API_URL"),
            token_url=EnvVar("AIRBYTE_TOKEN_URL"),
            client_id=EnvVar("AIRBYTE_CLIENT_ID"),
            client_secret=EnvVar("AIRBYTE_CLIENT_SECRET"),
            workspace_id=EnvVar("AIRBYTE_WORKSPACE_ID"),
            # Connection creation does synchronous schema discovery that can
            # exceed 60s on larger properties. Keep well above that so we don't
            # client-side-timeout while Airbyte actually creates the connection
            # (which caused duplicate orphan connections in earlier runs).
            timeout_seconds=180,
        ),
        "rails_credentials": RailsCredentialsResource(
            api_url=EnvVar("RAILS_INTERNAL_API_URL"),
            api_token=EnvVar("RAILS_INTERNAL_API_TOKEN"),
        ),
        "rails_pg": RailsPostgresResource(
            host=EnvVar("RAILS_PG_HOST"),
            port=EnvVar.int("RAILS_PG_PORT"),
            user=EnvVar("RAILS_PG_USER"),
            password=EnvVar("RAILS_PG_PASSWORD"),
            database=EnvVar("RAILS_PG_DB"),
        ),
        "clickhouse": ClickHouseResource(
            host=EnvVar("CLICKHOUSE_HOST"),
            port=EnvVar.int("CLICKHOUSE_PORT"),
            user=EnvVar("CLICKHOUSE_USER"),
            password=EnvVar("CLICKHOUSE_PASSWORD"),
        ),
    },
)
