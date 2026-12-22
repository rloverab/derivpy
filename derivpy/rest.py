"""Deriv REST client (``https://api.derivws.com``).

Implemented with the stdlib :mod:`urllib` and executed in a separate thread
via :func:`asyncio.to_thread`, so it never blocks the event loop and adds no
dependencies.

Authentication (per https://developers.deriv.com/llms/authentication.md):

* ``Authorization: Bearer <token>`` — OAuth2 token **or** PAT.
* ``Deriv-App-ID: <app_id>`` — required when using a PAT.
"""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from . import _constants as C
from .exceptions import DerivAPIError, DerivAuthError, DerivConnectionError, DerivRateLimitError
from .models import Account

_AUTH_CODES = {"InvalidToken", "Unauthorized", "AccessDenied", "AuthorizationRequired"}
"""WebSocket/REST error codes that indicate authentication issues."""

def _raise_for_api_error(code: str | None, message: str, status: int | None) -> None:
    """Translate an API error into the corresponding derivpy exception."""
    if code in _AUTH_CODES or status in (401, 403):
        raise DerivAuthError(code, message, status)
    if code == "RateLimit" or status == 429:
        raise DerivRateLimitError(code, message, status)
    raise DerivAPIError(code, message, status)


class RestClient:
    """Internal synchronous HTTP client. Use :meth:`request` (thread-safe).

    Args:
        token: OAuth2 access token or Personal Access Token (PAT).
        app_id: application ID; required if ``token`` is a PAT.
        base_url: allows pointing to a different environment if needed.
        timeout: per-request timeout in seconds.
    """

    def __init__(
        self,
        token: str | None = None,
        app_id: str | None = None,
        base_url: str = C.REST_BASE_URL,
        timeout: float = 30.0,
    ) -> None:
        self.token = token
        self.app_id = app_id
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # ------------------------------------------------------------------ #
    # Core
    # ------------------------------------------------------------------ #
    def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> Any:
        """Execute a REST request and return the decoded JSON.

        Args:
            method: HTTP method (GET, POST…).
            path: endpoint path, e.g. ``/trading/v1/options/accounts``.
            params: optional query-string parameters.
            body: optional JSON body (sent as ``application/json``).

        Returns:
            Decoded JSON (``{}`` for empty bodies, e.g. reset-demo-balance).

        Raises:
            DerivAuthError: invalid/expired token or missing scope (401/403).
            DerivRateLimitError: rate limit exceeded (429).
            DerivAPIError: any other structured API error.
            DerivConnectionError: network failure.
        """
        url = f"{self.base_url}{path}"
        if params:
            url += "?" + urllib.parse.urlencode(params)

        data = json.dumps(body).encode() if body is not None else None
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if self.app_id:
            headers["Deriv-App-ID"] = self.app_id

        req = urllib.request.Request(url, data=data, headers=headers, method=method.upper())
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw_data = resp.read().decode()
                if not raw_data:
                    return {}
                
                try:
                    payload = json.loads(raw_data)
                except:
                    return raw_data
        except urllib.error.HTTPError as exc:
            self._handle_http_error(exc)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise DerivConnectionError(f"Fallo de red contra {url}: {exc}") from exc

        # Algunas respuestas incluyen un array "errors" incluso con 200.
        errors = payload.get("errors")
        if errors:
            first = errors[0]
            _raise_for_api_error(first.get("code"), first.get("message", ""), first.get("status"))
        return payload

    @staticmethod
    def _handle_http_error(exc: urllib.error.HTTPError) -> None:
        """Convert an HTTPError into the appropriate derivpy exception."""
        try:
            payload = json.loads(exc.read().decode() or "{}")
            first = (payload.get("errors") or [{}])[0]
            _raise_for_api_error(first.get("code"), first.get("message", exc.reason), exc.code)
        except DerivAPIError:
            raise
        except Exception:
            _raise_for_api_error(None, str(exc.reason), exc.code)

    # ------------------------------------------------------------------ #
    # Concrete endpoints
    # ------------------------------------------------------------------ #
    async def arequest(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        """Async version of :meth:`request` (runs in a thread)."""
        return await asyncio.to_thread(self.request, method, path, **kwargs)

    async def list_accounts(self) -> list[Account]:
        """``GET /trading/v1/options/accounts`` — the token holder's accounts."""
        payload = await self.arequest("GET", "/trading/v1/options/accounts")
        data = payload.get("data", [])
        return [Account.model_validate(d) for d in data]

    async def get_otp_ws_url(self, account_id: str) -> str:
        """``POST /trading/v1/options/accounts/{accountId}/otp``.

        Return the one-time-password (OTP) WebSocket URL for trading on that
        account (``ws/demo`` or ``ws/real`` gateway depending on the account type).
        """
        payload = await self.arequest(
            "POST", f"/trading/v1/options/accounts/{account_id}/otp"
        )
        url = (payload.get("data") or {}).get("url")
        if not url:
            raise DerivAPIError(None, f"La respuesta de OTP no contiene 'data.url': {payload}")
        return url

    async def health(self) -> dict[str, Any]:
        """``GET /v1/health`` — simple availability check."""
        return await self.arequest("GET", "/v1/health")

    async def reset_demo_balance(self, account_id: str) -> None:
        """``POST /trading/v1/options/accounts/{account_id}/reset-demo-balance``.

        Reset a DEMO Options account balance to the default amount (10,000 USD).
        Requires the ``trade`` scope. 200 with no body; 400 if the account is not demo.
        """
        await self.arequest(
            "POST", f"/trading/v1/options/accounts/{account_id}/reset-demo-balance"
        )
