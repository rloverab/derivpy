"""OAuth2 utilities (Authorization Code + PKCE) to obtain a Bearer token.

Reference: https://developers.deriv.com/llms/oauth.md

Typical flow for a personal bot::

    url, verifier = build_authorize_url(client_id, redirect_uri, scopes=["trade"])
    # 1. Open `url` in the browser; the user authorizes and Deriv redirects to
    #    `redirect_uri?code=...&state=...`
    # 2. Capture `code` (e.g. with a tiny local server, or by copying it
    #    from the browser address bar).
    token = await exchange_code(client_id, redirect_uri, code, verifier)

Note: Deriv **does not issue refresh tokens**; when the access token expires you
must repeat the login flow. For a personal bot, the simplest alternative is a
Personal Access Token (PAT) generated from the Deriv website.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import secrets
import urllib.parse
import urllib.request
from typing import Any

from . import _constants as C
from .exceptions import DerivAPIError

# Longitud recomendada por RFC 7636 (43-128 caracteres).
_CODE_VERIFIER_BYTES = 32


def _b64url(raw: bytes) -> str:
    """URL-safe Base64 without padding."""
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def generate_pkce_pair() -> tuple[str, str]:
    """Return the ``(code_verifier, code_challenge)`` pair for the PKCE flow."""
    verifier = _b64url(secrets.token_bytes(_CODE_VERIFIER_BYTES))
    challenge = _b64url(hashlib.sha256(verifier.encode()).digest())
    return verifier, challenge


def build_authorize_url(
    client_id: str,
    redirect_uri: str,
    scopes: list[str] | None = None,
    state: str | None = None,
) -> tuple[str, str]:
    """Build the OAuth2 login URL with PKCE.

    Args:
        client_id: App ID created at https://home.deriv.com/dashboard/profile/api-tokens.
        redirect_uri: redirect URI registered for the application.
        scopes: subset of ``payment``, ``trade``, ``account_manage``,
            ``application_read``. Request **all** the scopes you need: a token
            cannot gain scopes later without going through OAuth again.
        state: random anti-CSRF value; auto-generated if omitted.

    Returns:
        ``(authorize_url, code_verifier)`` — keep the verifier to later exchange
        the code for a token.
    """
    verifier, challenge = generate_pkce_pair()
    params = {
        "client_id": client_id,
        "response_type": "code",
        "redirect_uri": redirect_uri,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
        "state": state or _b64url(secrets.token_bytes(16)),
    }
    if scopes:
        params["scope"] = " ".join(scopes)
    url = C.OAUTH_AUTHORIZE_URL + "?" + urllib.parse.urlencode(params)
    return url, verifier


def parse_callback_url(callback_url: str) -> dict[str, str]:
    """Extract ``code``/``state`` (or ``error``) from the redirect URL.

    Note: the caller must verify that ``state`` matches the value generated
    before the redirect (CSRF protection).
    """
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(callback_url).query)
    flat = {k: v[0] for k, v in query.items()}
    if "error" in flat:
        raise DerivAPIError(flat["error"], flat.get("error_description", "OAuth error"))
    if "code" not in flat:
        raise DerivAPIError(None, f"No se encontró 'code' en la URL: {callback_url}")
    return flat


def _exchange_code_sync(client_id: str, redirect_uri: str, code: str, verifier: str) -> dict[str, Any]:
    """Synchronously exchange the authorization code for an access token."""
    data = urllib.parse.urlencode(
        {
            "grant_type": "authorization_code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code": code,
            "code_verifier": verifier,
        }
    ).encode()
    req = urllib.request.Request(
        C.OAUTH_TOKEN_URL,
        data=data,
        headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:  # pragma: no cover - depende de la red
        body = exc.read().decode(errors="replace")
        raise DerivAPIError(str(exc.code), f"Fallo al intercambiar el código OAuth: {body}", exc.code) from exc
    except (urllib.error.URLError, OSError) as exc:  # pragma: no cover
        raise DerivAPIError(None, f"Fallo de red contra el endpoint de tokens: {exc}") from exc

    if "access_token" not in payload:
        raise DerivAPIError(None, f"Respuesta sin access_token: {payload}")
    return payload


async def exchange_code(client_id: str, redirect_uri: str, code: str, verifier: str) -> dict[str, Any]:
    """Exchange the ``code`` for a token. Async version (runs in a thread).

    Returns:
        The token endpoint JSON: ``{"access_token", "expires_in", ...}``.
    """
    return await asyncio.to_thread(_exchange_code_sync, client_id, redirect_uri, code, verifier)
