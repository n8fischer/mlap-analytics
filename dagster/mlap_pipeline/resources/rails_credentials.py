"""Fetches fresh OAuth credentials from Rails.

Rails is the source of truth for Google OAuth tokens. When Dagster needs to
configure an Airbyte source, it calls Rails' internal credentials API, which
refreshes the access token if needed and returns the current refresh_token +
OAuth client id/secret.

The endpoint is service-token-authed (shared secret) and only accessible on
the internal network in prod. In dev the token lives in .env.
"""

from __future__ import annotations

from typing import Any

import requests
from dagster import ConfigurableResource
from pydantic import Field


class GoogleCredentials(dict):
    """Return shape of the Rails credentials API."""

    client_id: str
    client_secret: str
    refresh_token: str
    access_token: str
    expires_at: str  # ISO8601
    google_account_email: str


class RailsCredentialsResource(ConfigurableResource):
    api_url: str = Field(description="Base URL of Rails' internal credentials endpoint.")
    api_token: str = Field(description="Shared service token for internal auth.")
    timeout_seconds: int = 15

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.api_token}",
            "Accept": "application/json",
        }

    def fetch_google_credentials(
        self,
        organization_id: int,
        google_account_email: str,
    ) -> GoogleCredentials:
        """Return fresh Google OAuth credentials for the given Organization+account."""
        response = requests.get(
            f"{self.api_url.rstrip('/')}/google",
            headers=self._headers(),
            params={
                "organization_id": organization_id,
                "google_account_email": google_account_email,
            },
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        payload: dict[str, Any] = response.json()
        return GoogleCredentials(**payload)
