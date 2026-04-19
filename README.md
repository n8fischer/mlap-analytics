# mlap-data-platform

Local development environment for the MLAP data pipeline.

**Architecture**: Rails owns OAuth and user-facing credentials. Airbyte is a
programmatically-managed extractor that receives refresh tokens from Rails (via
Dagster). Parquet files land in MinIO (S3 in prod), are loaded into ClickHouse
with the `s3()` table function, and dbt transforms them into per-Organization
marts that Rails queries for dashboards.

```
Rails (OAuth, property mapping UI)
  │
  └──▶ Dagster ──▶ Airbyte API ──▶ Airbyte worker ──▶ MinIO (Parquet)
                                                         │
                                                         ▼
                                    ClickHouse raw ──▶ dbt stg/int/marts
                                                         │
                                                         ▼
                                                     Rails dashboards
```

## Services & ports

| Service          | Host port | Internal port | URL / notes                                 |
| ---------------- | --------- | ------------- | ------------------------------------------- |
| ClickHouse HTTP  | 8123      | 8123          | http://localhost:8123                       |
| ClickHouse TCP   | 9000      | 9000          | native protocol                             |
| MinIO API        | 9001      | 9000          | http://localhost:9001 (S3 endpoint)         |
| MinIO Console    | 9002      | 9001          | http://localhost:9002                       |
| Dagster Postgres | 5433      | 5432          | `psql -h localhost -p 5433 -U dagster`      |
| Airbyte UI       | 8000      | 8000          | http://localhost:8000 (separate stack)      |
| Airbyte API      | 8001      | 8001          | http://localhost:8001/api/public/v1         |

Dagster + dbt run locally (not in compose) pointing at these services.

## First-time setup

```sh
cp .env.example .env
# (edit .env if you want to change passwords)
docker compose up -d
docker compose ps
```

Wait ~30s for health checks. Then verify:

```sh
# ClickHouse
curl -u "$CLICKHOUSE_USER:$CLICKHOUSE_PASSWORD" "http://localhost:8123/?query=SHOW+DATABASES"

# MinIO (bucket should exist after minio-init ran)
open http://localhost:9002  # login with $MINIO_ROOT_USER / $MINIO_ROOT_PASSWORD

# Dagster Postgres
PGPASSWORD=$POSTGRES_PASSWORD psql -h localhost -p 5433 -U $POSTGRES_USER -d $POSTGRES_DB -c '\l'
```

## Starting Airbyte

Airbyte runs as a separate docker-compose stack in `airbyte/` that joins the
shared `mlap-net` network so it can reach `minio:9000` by hostname.

```sh
cd airbyte && ./install.sh   # one-time: fetches airbyte-platform compose
docker compose up -d
```

See `airbyte/README.md` for details.

## Starting Dagster

Dagster runs locally (not containerised in dev) for fast iteration:

```sh
cd dagster
uv sync   # or: python -m venv .venv && .venv/bin/pip install -e .
DAGSTER_HOME=$(pwd)/.dagster_home uv run dagster dev
```

Dagster UI at http://localhost:3000.

## Running dbt

```sh
cd dbt
uv run dbt deps
uv run dbt debug     # confirms ClickHouse connection
uv run dbt build
```

## Teardown

```sh
docker compose down          # stops, keeps volumes
docker compose down -v       # stops and wipes all data
```

## Layout

```
mlap-data-platform/
├── docker-compose.yml      # core stack: ClickHouse, MinIO, Dagster Postgres
├── init/
│   ├── clickhouse/         # *.sql auto-applied on first boot
│   └── minio/              # bucket bootstrap
├── airbyte/                # Airbyte compose stack (separate lifecycle)
├── dagster/                # Dagster Python project
└── dbt/                    # dbt-clickhouse project
```
