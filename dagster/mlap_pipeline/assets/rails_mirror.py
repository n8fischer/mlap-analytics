"""Replicates Rails mapping tables into ClickHouse `rails_mirror` database.

dbt intermediate models join to these tables to attach location/organization
metadata to raw GA4 rows. Runs on a schedule (e.g., hourly) since mappings
change infrequently.
"""

from dagster import AssetExecutionContext, asset

from mlap_pipeline.resources import ClickHouseResource, RailsPostgresResource


@asset(
    group_name="rails_mirror",
    description="Mirror ga4_property_location_mappings from Rails Postgres to ClickHouse.",
)
def mirror_ga4_property_mappings(
    context: AssetExecutionContext,
    rails_pg: RailsPostgresResource,
    clickhouse: ClickHouseResource,
) -> None:
    rows = rails_pg.fetch_all(
        """
        SELECT m.id,
               m.organization_id,
               m.organizations_location_id AS location_id,
               p.property_id AS ga4_property,
               ga.email       AS google_account_email,
               m.airbyte_source_id,
               m.airbyte_connection_id,
               m.created_at,
               m.updated_at
        FROM mlap_ga4_property_location_mappings AS m
        INNER JOIN ga4_properties AS p  ON p.id  = m.ga4_property_id
        INNER JOIN google_accounts AS ga ON ga.id = p.google_account_id
        """,
    )
    context.log.info(f"Mirroring {len(rows)} mapping row(s) to ClickHouse")

    with clickhouse.client() as c:
        c.command(
            """
            CREATE TABLE IF NOT EXISTS rails_mirror.ga4_property_location_mappings (
              id UInt64,
              organization_id UInt64,
              location_id UInt64,
              ga4_property String,
              google_account_email String,
              airbyte_source_id Nullable(String),
              airbyte_connection_id Nullable(String),
              created_at DateTime,
              updated_at DateTime
            ) ENGINE = ReplacingMergeTree(updated_at)
            ORDER BY (organization_id, id)
            """
        )
        c.command("TRUNCATE TABLE rails_mirror.ga4_property_location_mappings")
        if rows:
            c.insert(
                "rails_mirror.ga4_property_location_mappings",
                data=[
                    [
                        r["id"],
                        r["organization_id"],
                        r["location_id"],
                        r["ga4_property"],
                        r["google_account_email"],
                        r.get("airbyte_source_id"),
                        r.get("airbyte_connection_id"),
                        r["created_at"],
                        r["updated_at"],
                    ]
                    for r in rows
                ],
                column_names=[
                    "id",
                    "organization_id",
                    "location_id",
                    "ga4_property",
                    "google_account_email",
                    "airbyte_source_id",
                    "airbyte_connection_id",
                    "created_at",
                    "updated_at",
                ],
            )
