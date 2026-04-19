"""Bootstrap Airbyte with the shared S3 destination pointing at MinIO.

Idempotent: on each run we look up a destination named ``S3 (MLAP MinIO)`` and
create it if missing. All GA4 (and future) sources use this one destination
with per-source namespace paths, so the bucket layout stays tidy:

    mlap-data-dev/
      raw/
        ga4/
          <airbyte_source_namespace>/...

From Airbyte pods (running in the kind cluster) MinIO is reachable at
``host.docker.internal:9001`` — kind's network bridges back through the docker
host. From ClickHouse (in the compose network) it's ``minio:9000``.
"""

from dagster import AssetExecutionContext, Config, MaterializeResult, asset

from mlap_pipeline.resources import AirbyteAPIResource

S3_DESTINATION_DEFINITION_ID = "4816b78f-1489-44c1-9060-4b19d5fa9362"  # airbyte/destination-s3
DESTINATION_NAME = "S3 (MLAP MinIO)"


class AirbyteBootstrapConfig(Config):
    bucket: str = "mlap-data-dev"
    s3_endpoint_from_airbyte: str = "http://host.docker.internal:9001"
    access_key: str = "mlap"
    secret_key: str = "dev_password"


@asset(
    group_name="bootstrap",
    description="Ensure the shared MinIO S3 destination exists in Airbyte; returns the destinationId.",
)
def airbyte_s3_destination(
    context: AssetExecutionContext,
    config: AirbyteBootstrapConfig,
    airbyte: AirbyteAPIResource,
) -> MaterializeResult:
    existing = [d for d in airbyte.list_destinations() if d.get("name") == DESTINATION_NAME]

    if existing:
        destination_id = existing[0]["destinationId"]
        context.log.info(f"Found existing S3 destination {destination_id}")
        return MaterializeResult(metadata={"destinationId": destination_id, "created": False})

    payload = {
        "name": DESTINATION_NAME,
        "workspaceId": airbyte.workspace_id,
        "definitionId": S3_DESTINATION_DEFINITION_ID,
        "configuration": {
            "destinationType": "s3",
            "s3_bucket_name": config.bucket,
            "s3_bucket_path": "raw",
            "s3_bucket_region": "us-east-1",
            "s3_endpoint": config.s3_endpoint_from_airbyte,
            "s3_path_format": "${NAMESPACE}/${STREAM_NAME}/${YEAR}_${MONTH}_${DAY}_${EPOCH}_",
            "access_key_id": config.access_key,
            "secret_access_key": config.secret_key,
            "format": {
                "format_type": "Parquet",
                "compression_codec": "SNAPPY",
            },
        },
    }
    created = airbyte.create_destination(payload)
    destination_id = created.get("destinationId")
    context.log.info(f"Created S3 destination {destination_id}")
    return MaterializeResult(metadata={"destinationId": destination_id, "created": True})
