"""Load Airbyte-landed Parquet from MinIO into ClickHouse raw_ga4 tables.

ClickHouse reads Parquet directly from S3/MinIO with the ``s3()`` table
function, so no Python data transfer happens — ClickHouse pulls the files
itself. We stage into MergeTree tables keyed on ``(property_id, date)`` plus
the stream's dimensions so downstream dbt models can scan efficiently.

One asset per GA4 stream, generated from the ``STREAMS`` registry below.
Add a new entry to ship another stream; no new asset function needed.
"""

from dataclasses import dataclass, field

from dagster import AssetExecutionContext, Config, asset

from mlap_pipeline.resources import ClickHouseResource


class GA4LoadConfig(Config):
    minio_internal_endpoint: str = "http://minio:9000"
    minio_access_key: str = "mlap"
    minio_secret_key: str = "dev_password"
    bucket: str = "mlap-data-dev"
    # Airbyte writes each stream under its own path under the connection's
    # namespace (``ga4/org_<id>/loc_<id>/<stream>/*.parquet``).
    ga4_prefix: str = "raw/ga4"


# Metrics that are floats (rates, durations, per-x ratios). Everything else
# that's a metric is an Int64 count.
FLOAT_METRICS = frozenset(
    {
        "bounceRate",
        "sessionsPerUser",
        "averageSessionDuration",
        "screenPageViewsPerSession",
    }
)


@dataclass(frozen=True)
class StreamConfig:
    name: str
    dimensions: tuple[str, ...] = field(default_factory=tuple)
    metrics: tuple[str, ...] = field(default_factory=tuple)


# GA4 default streams from Airbyte's google-analytics-data-api source.
# All streams also get ``date`` + ``property_id`` plus Airbyte metadata columns
# automatically; only list the stream-specific dimensions and metrics here.
STREAMS: tuple[StreamConfig, ...] = (
    StreamConfig(
        name="traffic_sources",
        dimensions=("sessionSource", "sessionMedium"),
        metrics=(
            "sessions",
            "newUsers",
            "totalUsers",
            "screenPageViews",
            "bounceRate",
            "sessionsPerUser",
            "averageSessionDuration",
            "screenPageViewsPerSession",
        ),
    ),
    StreamConfig(
        name="devices",
        dimensions=("deviceCategory", "operatingSystem", "browser"),
        metrics=(
            "sessions",
            "newUsers",
            "totalUsers",
            "screenPageViews",
            "bounceRate",
            "sessionsPerUser",
            "averageSessionDuration",
            "screenPageViewsPerSession",
        ),
    ),
    StreamConfig(
        name="locations",
        dimensions=("country", "region", "city"),
        metrics=(
            "sessions",
            "newUsers",
            "totalUsers",
            "screenPageViews",
            "bounceRate",
            "sessionsPerUser",
            "averageSessionDuration",
            "screenPageViewsPerSession",
        ),
    ),
    StreamConfig(
        name="website_overview",
        metrics=(
            "sessions",
            "newUsers",
            "totalUsers",
            "screenPageViews",
            "bounceRate",
            "sessionsPerUser",
            "averageSessionDuration",
            "screenPageViewsPerSession",
        ),
    ),
    StreamConfig(
        name="pages",
        dimensions=("hostName", "pagePathPlusQueryString"),
        metrics=("screenPageViews", "bounceRate"),
    ),
    StreamConfig(name="daily_active_users", metrics=("active1DayUsers",)),
    StreamConfig(name="weekly_active_users", metrics=("active7DayUsers",)),
    StreamConfig(name="four_weekly_active_users", metrics=("active28DayUsers",)),
)


def _column_ddl(stream: StreamConfig) -> str:
    """Build the column list for the MergeTree table definition."""
    lines = ['date String', 'property_id String']
    for dim in stream.dimensions:
        lines.append(f"{dim} String")
    for metric in stream.metrics:
        kind = "Float64" if metric in FLOAT_METRICS else "Int64"
        lines.append(f"{metric} {kind}")
    lines.append("_airbyte_raw_id Nullable(String)")
    lines.append("_airbyte_extracted_at Nullable(DateTime64(3, 'UTC'))")
    return ",\n              ".join(lines)


def _select_expr(stream: StreamConfig) -> str:
    """Build the SELECT list that coerces NULLs to defaults before INSERT."""
    parts = ["ifNull(date, '')", "ifNull(property_id, '')"]
    for dim in stream.dimensions:
        parts.append(f"ifNull({dim}, '')")
    for metric in stream.metrics:
        default = "0.0" if metric in FLOAT_METRICS else "0"
        parts.append(f"ifNull({metric}, {default})")
    parts.append("_airbyte_raw_id")
    parts.append("_airbyte_extracted_at")
    return ",\n              ".join(parts)


def _order_by(stream: StreamConfig) -> str:
    keys = ["property_id", "date", *stream.dimensions]
    return f"({', '.join(keys)})"


def _build_asset(stream: StreamConfig):
    @asset(
        name=f"raw_ga4_{stream.name}",
        group_name="clickhouse_load",
        description=f"Read GA4 {stream.name} Parquet from MinIO into raw_ga4.{stream.name}.",
    )
    def _load(
        context: AssetExecutionContext,
        config: GA4LoadConfig,
        clickhouse: ClickHouseResource,
    ) -> None:
        s3_url = (
            f"{config.minio_internal_endpoint}/{config.bucket}/"
            f"{config.ga4_prefix}/**/{stream.name}/*.parquet"
        )
        context.log.info(f"Loading from {s3_url}")

        with clickhouse.client() as c:
            c.command("CREATE DATABASE IF NOT EXISTS raw_ga4")
            c.command(
                f"""
                CREATE TABLE IF NOT EXISTS raw_ga4.{stream.name} (
                  {_column_ddl(stream)}
                ) ENGINE = MergeTree
                ORDER BY {_order_by(stream)}
                """
            )

            # Truncate+reload for now. Switch to incremental via a tracked
            # watermark once Airbyte's CDC metadata columns stabilize.
            c.command(f"TRUNCATE TABLE raw_ga4.{stream.name}")

            c.command(
                f"""
                INSERT INTO raw_ga4.{stream.name}
                SELECT
                  {_select_expr(stream)}
                FROM s3(
                  '{s3_url}',
                  '{config.minio_access_key}',
                  '{config.minio_secret_key}',
                  'Parquet'
                )
                """
            )

            count = c.query(f"SELECT count() FROM raw_ga4.{stream.name}").result_rows[0][0]
            context.log.info(f"Loaded {count} row(s) into raw_ga4.{stream.name}")

    return _load


# Materialize one asset per stream and bind each to a module-level name so
# ``load_assets_from_modules`` discovers them.
for _stream in STREAMS:
    globals()[f"raw_ga4_{_stream.name}"] = _build_asset(_stream)
