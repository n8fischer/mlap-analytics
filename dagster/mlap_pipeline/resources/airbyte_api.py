"""Airbyte API client resource.

Airbyte OSS installed via abctl doesn't expose "create application" in the UI
— it auto-provisions one and exposes its credentials via
`abctl local credentials` (Client-Id + Client-Secret). We exchange those for
a short-lived bearer token at `/api/v1/applications/token` and cache it until
just before it expires.

We use the public v1 API (`/api/public/v1`) for reads/writes; token exchange
uses the legacy `/api/v1/applications/token` which is the only endpoint that
accepts client credentials.
"""

import time
from typing import Any

import requests
from dagster import ConfigurableResource
from pydantic import Field, PrivateAttr


class AirbyteAPIResource(ConfigurableResource):
    api_url: str = Field(
        default="http://localhost:8000/api/public/v1",
        description="Base URL for the Airbyte public API (no trailing slash).",
    )
    token_url: str = Field(
        default="http://localhost:8000/api/v1/applications/token",
        description="Client-credentials token exchange endpoint.",
    )
    client_id: str = Field(
        default="",
        description="Airbyte application Client-Id (from `abctl local credentials`).",
    )
    client_secret: str = Field(
        default="",
        description="Airbyte application Client-Secret (from `abctl local credentials`).",
    )
    workspace_id: str = Field(
        default="",
        description="Airbyte workspace ID (UUID). Read from the UI URL after login.",
    )
    timeout_seconds: int = 30

    _cached_token: str = PrivateAttr(default="")
    _token_expires_at: float = PrivateAttr(default=0.0)

    def _access_token(self) -> str:
        # Refresh 30s before expiry so in-flight requests don't hit 401.
        if self._cached_token and time.time() < self._token_expires_at - 30:
            return self._cached_token

        resp = requests.post(
            self.token_url,
            json={
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "grant-type": "client_credentials",
            },
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        body = resp.json()
        self._cached_token = body["access_token"]
        # Airbyte tokens are 60 min by default; fall back defensively if expires_in missing.
        self._token_expires_at = time.time() + body.get("expires_in", 3600)
        return self._cached_token

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._access_token()}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        url = f"{self.api_url.rstrip('/')}{path}"
        response = requests.request(
            method,
            url,
            headers=self._headers(),
            timeout=self.timeout_seconds,
            **kwargs,
        )
        if not response.ok:
            # Surface Airbyte's validation message; raise_for_status only gives the status line.
            body = response.text[:2000] if response.content else ""
            raise requests.HTTPError(
                f"{response.status_code} {method} {path}: {body}",
                response=response,
            )
        return response.json() if response.content else {}

    def list_sources(self) -> list[dict[str, Any]]:
        data = self._request("GET", f"/sources?workspaceId={self.workspace_id}&limit=100")
        return data.get("data", [])

    def create_source(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/sources", json=payload)

    def update_source(self, source_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("PATCH", f"/sources/{source_id}", json=payload)

    def delete_source(self, source_id: str) -> None:
        self._request("DELETE", f"/sources/{source_id}")

    def list_destinations(self) -> list[dict[str, Any]]:
        data = self._request("GET", f"/destinations?workspaceId={self.workspace_id}&limit=100")
        return data.get("data", [])

    def create_destination(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/destinations", json=payload)

    def list_connections(self) -> list[dict[str, Any]]:
        data = self._request("GET", f"/connections?workspaceId={self.workspace_id}&limit=100")
        return data.get("data", [])

    def create_connection(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/connections", json=payload)

    def trigger_sync(self, connection_id: str) -> dict[str, Any]:
        return self._request(
            "POST",
            "/jobs",
            json={"connectionId": connection_id, "jobType": "sync"},
        )

    def get_job(self, job_id: int) -> dict[str, Any]:
        return self._request("GET", f"/jobs/{job_id}")
