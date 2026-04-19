"""Read-only access to Rails' Postgres — used to read property mappings."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

import psycopg
from dagster import ConfigurableResource
from pydantic import Field


class RailsPostgresResource(ConfigurableResource):
    host: str = Field(default="localhost")
    port: int = Field(default=5432)
    user: str = Field(default="postgres")
    password: str = Field(default="")
    database: str = Field(default="gmbmanager_development")

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        conn = psycopg.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            dbname=self.database,
        )
        try:
            yield conn
        finally:
            conn.close()

    def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self.connection() as conn, conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
            cur.execute(sql, params)
            return cur.fetchall()
