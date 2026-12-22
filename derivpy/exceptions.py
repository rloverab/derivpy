"""Exceptions for the ``derivpy`` library.

Hierarchy::

    DerivError                  # base for everything
    ├── DerivAPIError           # any structured error returned by the API
    │   ├── DerivAuthError      # token/OTP problems (401/403, InvalidToken…)
    │   └── DerivRateLimitError # too many requests (429 / RateLimit)
    ├── DerivConnectionError    # network failure / WebSocket down
    └── DerivTimeoutError       # reserved (request timeouts currently raise
                                # DerivConnectionError)
"""

from __future__ import annotations

class DerivError(Exception):
    """Base error for the library."""

class DerivAPIError(DerivError):
    """The API returned an error (``error`` object on WebSocket, ``errors`` on REST).

    Attributes:
        code: error code returned by Deriv, e.g. ``InputValidationFailed``,
            ``InsufficientBalance``, ``ContractNotFound``…
        message: human-readable error description.
        status: HTTP status (REST only) or ``None`` on WebSocket.
    """

    def __init__(self, code: str | None, message: str, status: int | None = None) -> None:
        super().__init__(f"[{code}] {message}" if code else message)
        self.code = code
        self.message = message
        self.status = status

class DerivAuthError(DerivAPIError):
    """Invalid/expired token, expired OTP, or insufficient scope."""

class DerivRateLimitError(DerivAPIError):
    """An API rate limit was exceeded (``RateLimit`` code / HTTP 429)."""

class DerivConnectionError(DerivError):
    """The connection to the server could not be established or maintained."""

class DerivTimeoutError(DerivError):
    """The API did not respond within the maximum expected time."""