# Airbyte (local)

Airbyte runs via `abctl` — Airbyte's official local installer. It creates its
own kind (Kubernetes in Docker) cluster named `airbyte-abctl`. That cluster is
separate from the `mlap-net` docker network but on the same docker host, so
Airbyte reaches our other services via `host.docker.internal`.

## Install

```sh
brew install airbytehq/tap/abctl
abctl local install --port 8000
```

First run takes 5–15 minutes (downloads ~5GB of images). Subsequent `abctl
local install` invocations are idempotent.

Afterwards:

- UI: http://localhost:8000
- API: http://localhost:8000/api/public/v1 (yes, same port — abctl terminates
  both UI and API on 8000; Airbyte's older docker-compose split them onto 8001,
  abctl does not)
- Get initial admin credentials: `abctl local credentials`

## Networking to MinIO / Rails

From inside Airbyte pods, our other services are reachable as:

| Service     | URL from Airbyte                           |
| ----------- | ------------------------------------------ |
| MinIO (S3)  | `http://host.docker.internal:9001`         |
| ClickHouse  | `http://host.docker.internal:8123`         |
| Rails app   | `http://host.docker.internal:3000`         |

Configure Airbyte's S3 destination with:

- Endpoint: `http://host.docker.internal:9001`
- Access key / secret: `$MINIO_ROOT_USER` / `$MINIO_ROOT_PASSWORD` (see `../.env`)
- Bucket: `mlap-data-dev`
- S3 path format: `raw/${SOURCE_NAMESPACE}/${STREAM_NAME}/`
- Format: Parquet

## Lifecycle

```sh
abctl local install    # install / upgrade
abctl local uninstall  # remove Airbyte, keep the kind cluster
abctl local status     # show pod health
abctl local credentials
```

To wipe everything (including the kind cluster):

```sh
abctl local uninstall
docker rm -f airbyte-abctl-control-plane 2>/dev/null || true
```

## Why not docker-compose?

Airbyte removed their `docker-compose.yaml` from the airbyte-platform repo in
late 2024. abctl (which wraps kind + helm) is the only officially supported
local install path now.
