"""Provisions Airbyte sources + connections for GA4 property mappings.

Flow:
  1. Read `ga4_property_location_mappings` from Rails Postgres.
  2. For each mapping missing an `airbyte_connection_id`:
     a. Fetch fresh Google OAuth credentials from Rails' internal API.
     b. Create (or update) an Airbyte Source for this GA4 property.
     c. Create (or reuse) the S3 destination pointing at MinIO.
     d. Create the Source→Destination Connection with incremental sync.
     e. Write `airbyte_source_id` + `airbyte_connection_id` back to Rails.
  3. Trigger the initial sync.

This asset is idempotent: running it multiple times reconciles missing
Airbyte config without duplicating.
"""

from typing import Optional

from dagster import AssetExecutionContext, AssetKey, Config, asset

from mlap_pipeline.assets.airbyte_bootstrap import DESTINATION_NAME
from mlap_pipeline.resources import (
    AirbyteAPIResource,
    RailsCredentialsResource,
    RailsPostgresResource,
)

# GA4 source definition ID is stable across Airbyte releases. Airbyte's
# catalog uses UUIDs keyed by source type; GA4 Data API's is this one.
# Verify post-install: curl $AIRBYTE_API_URL/source_definitions | jq .
GA4_SOURCE_DEFINITION_ID = "3cc2eafd-84aa-4dca-93af-322d9dfeec1a"

# Default custom reports configuration for GA4 — dimensions + metrics we pull.
# Expand as product requirements grow (add landing_page, device_category, etc.).
DEFAULT_CUSTOM_REPORTS = [
    {
        "name": "daily_sessions",
        "dimensions": ["date", "sessionSourceMedium", "deviceCategory"],
        "metrics": ["sessions", "activeUsers", "screenPageViews", "conversions"],
    },
]


class GA4OnboardingConfig(Config):
    organization_id: Optional[int] = None  # None = provision all unmapped orgs
    dry_run: bool = False


@asset(
    group_name="onboarding",
    description="Create/update Airbyte sources + connections for GA4 property mappings in Rails.",
    deps=[AssetKey("airbyte_s3_destination")],
)
def ga4_airbyte_connections(
    context: AssetExecutionContext,
    config: GA4OnboardingConfig,
    airbyte: AirbyteAPIResource,
    rails_credentials: RailsCredentialsResource,
    rails_pg: RailsPostgresResource,
) -> None:
    where = "WHERE m.airbyte_connection_id IS NULL"
    params: tuple = ()
    if config.organization_id is not None:
        where += " AND m.organization_id = %s"
        params = (config.organization_id,)

    # `mlap_ga4_property_location_mappings.ga4_property_id` is a FK to
    # `ga4_properties.id`; the actual Google-side property string lives on
    # `ga4_properties.property_id`. `google_accounts.email` identifies which
    # connected account owns the property — the credentials API looks that up.
    mappings = rails_pg.fetch_all(
        f"""
        SELECT m.id,
               m.organization_id,
               m.organizations_location_id AS location_id,
               m.airbyte_source_id,
               p.property_id AS ga4_property,
               ga.email       AS google_account_email
        FROM mlap_ga4_property_location_mappings AS m
        INNER JOIN ga4_properties AS p  ON p.id  = m.ga4_property_id
        INNER JOIN google_accounts AS ga ON ga.id = p.google_account_id
        {where}
        """,
        params,
    )
    context.log.info(f"Found {len(mappings)} mapping(s) needing Airbyte config")

    if config.dry_run:
        context.log.info("dry_run=True — skipping Airbyte API calls")
        return

    if not mappings:
        return

    # Shared S3 destination — the `airbyte_s3_destination` bootstrap asset
    # guarantees it exists by the time this runs.
    destinations = [d for d in airbyte.list_destinations() if d.get("name") == DESTINATION_NAME]
    if not destinations:
        raise RuntimeError(
            f"Destination '{DESTINATION_NAME}' missing — materialize airbyte_s3_destination first."
        )
    destination_id = destinations[0]["destinationId"]

    for m in mappings:
        source_id = m["airbyte_source_id"]

        if not source_id:
            creds = rails_credentials.fetch_google_credentials(
                organization_id=m["organization_id"],
                google_account_email=m["google_account_email"],
            )

            # Rails stores the full resource name ("properties/123456"); Airbyte's
            # GA4 source validates property_ids against /^[0-9]*$/ and rejects the
            # prefix. Strip it before passing through.
            property_id_numeric = m["ga4_property"].split("/")[-1]

            source_payload = {
                "name": f"GA4 Org {m['organization_id']} Property {property_id_numeric}",
                "workspaceId": airbyte.workspace_id,
                "definitionId": GA4_SOURCE_DEFINITION_ID,
                "configuration": {
                    "sourceType": "google-analytics-data-api",
                    "property_ids": [property_id_numeric],
                    "date_ranges_start_date": "2024-01-01",
                    "credentials": {
                        "auth_type": "Client",
                        "client_id": creds["client_id"],
                        "client_secret": creds["client_secret"],
                        "refresh_token": creds["refresh_token"],
                    },
                    "custom_reports_array": DEFAULT_CUSTOM_REPORTS,
                },
            }
            source = airbyte.create_source(source_payload)
            source_id = source["sourceId"]
            context.log.info(f"Created source {source_id} for mapping {m['id']}")

            with rails_pg.connection() as conn, conn.cursor() as cur:
                cur.execute(
                    "UPDATE mlap_ga4_property_location_mappings "
                    "SET airbyte_source_id = %s, updated_at = now() WHERE id = %s",
                    (source_id, m["id"]),
                )
                conn.commit()

        connection_payload = {
            "name": f"GA4 Org {m['organization_id']} → S3 (mapping {m['id']})",
            "sourceId": source_id,
            "destinationId": destination_id,
            # Per-mapping namespace keeps one S3 prefix per location/property.
            "namespaceDefinition": "custom_format",
            "namespaceFormat": f"ga4/org_{m['organization_id']}/loc_{m['location_id']}",
            "schedule": {"scheduleType": "manual"},
        }
        connection = airbyte.create_connection(connection_payload)
        connection_id = connection["connectionId"]
        context.log.info(f"Created connection {connection_id} for mapping {m['id']}")

        with rails_pg.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE mlap_ga4_property_location_mappings "
                "SET airbyte_connection_id = %s, updated_at = now() WHERE id = %s",
                (connection_id, m["id"]),
            )
            conn.commit()
