# mlap dbt project

Transforms Airbyte-landed GA4 raw tables into per-Organization marts that
Rails queries for dashboards.

## Layout

```
models/
├── staging/       stg_<source>__<stream>  (view, typed)
├── intermediate/  int_<source>__<grain>   (view, joined to rails_mirror mappings)
└── marts/         fct_ / dim_             (table, per-Organization schema)
```

Marts use the `generate_schema_name` macro in `macros/` so any model with
`organization_id` in its config lands in `mart_organization_{id}`. Models
without that config land in `marts` (shared).

## Run

```sh
cd dbt
export CLICKHOUSE_HOST=localhost CLICKHOUSE_PORT=8123 \
       CLICKHOUSE_USER=mlap CLICKHOUSE_PASSWORD=dev_password
uv run dbt debug      # verify connection
uv run dbt build      # build everything + run tests
uv run dbt build --select fct_ga4_daily+  # build just this model's downstream
```

`profiles.yml` lives in the project directory (not `~/.dbt/`) — dbt picks it
up via `--profiles-dir .` or the default project lookup when run from here.
