"""ClickHouse client resource (HTTP interface via clickhouse-connect)."""

from __future__ import annotations

from typing import Any

import clickhouse_connect
from dagster import ConfigurableResource
from pydantic import Field


class ClickHouseResource(ConfigurableResource):
    host: str = Field(default="localhost")
    port: int = Field(default=8123)
    user: str = Field(default="mlap")
    password: str = Field(default="")
    database: str = Field(default="default")

    def client(self) -> Any:
        return clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            username=self.user,
            password=self.password,
            database=self.database,
        )

    def command(self, sql: str) -> Any:
        with self.client() as c:
            return c.command(sql)

    def query(self, sql: str) -> Any:
        with self.client() as c:
            return c.query(sql).result_rows
