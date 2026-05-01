"""
Shared HRMS API client for Airflow DAGs.

Provides a TenantClient class for multi-tenant deployments and
backward-compatible module-level functions for single-tenant use.
All calls are authenticated via X-Scheduler-API-Key.
"""

from __future__ import annotations

import os
import logging

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)

_DEFAULT_BASE_URL = os.environ.get("HRMS_API_BASE_URL", "http://host.docker.internal:3000")
_DEFAULT_API_KEY = os.environ.get("SCHEDULER_API_KEY", "")
_DEFAULT_API_VERSION = os.environ.get("HRMS_API_VERSION", "v1")


class TenantClient:
    """HTTP client scoped to a single tenant's HRMS API."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        api_version: str = "v1",
    ):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.api_version = api_version
        self._session = self._build_session()

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET", "POST", "PUT"],
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update({
            "Content-Type": "application/json",
            "X-Scheduler-API-Key": self.api_key,
        })
        return session

    def _url(self, path: str) -> str:
        return f"{self.base_url}/api/{self.api_version}{path}"

    def get_pending_credits(self, frequency: str) -> list[dict]:
        resp = self._session.get(
            self._url("/leaves/scheduler/pending-credits"),
            params={"frequency": frequency},
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()
        log.info("Fetched %d pending %s credits", len(data), frequency)
        return data

    def credit_leave(self, payload: dict) -> dict:
        resp = self._session.post(
            self._url("/leaves/scheduler/credit"), json=payload, timeout=30,
        )
        resp.raise_for_status()
        return resp.json()

    def get_pending_carryforward(self) -> list[dict]:
        resp = self._session.get(
            self._url("/leaves/scheduler/pending-carryforward"), timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()
        log.info("Fetched %d pending carryforward entries", len(data))
        return data

    def carryforward_leave(self, payload: dict) -> dict:
        resp = self._session.post(
            self._url("/leaves/scheduler/carryforward"), json=payload, timeout=30,
        )
        resp.raise_for_status()
        return resp.json()

    def get_org_leave_year(self) -> dict:
        resp = self._session.get(self._url("/org/leave-year"), timeout=30)
        resp.raise_for_status()
        return resp.json()


# ---------------------------------------------------------------------------
# Backward-compatible module-level functions (delegate to a default client)
# ---------------------------------------------------------------------------

_default_client: TenantClient | None = None


def _get_default_client() -> TenantClient:
    global _default_client
    if _default_client is None:
        _default_client = TenantClient(
            base_url=_DEFAULT_BASE_URL,
            api_key=_DEFAULT_API_KEY,
            api_version=_DEFAULT_API_VERSION,
        )
    return _default_client


def get_pending_credits(frequency: str) -> list[dict]:
    return _get_default_client().get_pending_credits(frequency)


def credit_leave(payload: dict) -> dict:
    return _get_default_client().credit_leave(payload)


def get_pending_carryforward() -> list[dict]:
    return _get_default_client().get_pending_carryforward()


def carryforward_leave(payload: dict) -> dict:
    return _get_default_client().carryforward_leave(payload)


def get_org_leave_year() -> dict:
    return _get_default_client().get_org_leave_year()
