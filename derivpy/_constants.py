"""Single source of truth for Deriv API constants.

All values come from the official documentation:
https://developers.deriv.com/llms.txt
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# Base URLs
# ---------------------------------------------------------------------------

#: Base URL for all REST calls.
REST_BASE_URL = "https://api.derivws.com"

#: PUBLIC market-data WebSocket gateway (no authentication).
PUBLIC_WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

#: OAuth2 authorization endpoint (user login).
OAUTH_AUTHORIZE_URL = "https://auth.deriv.com/oauth2/auth"

#: OAuth2 token endpoint (code-for-token exchange).
OAUTH_TOKEN_URL = "https://auth.deriv.com/oauth2/token"

# ---------------------------------------------------------------------------
# Timeouts and retries
# ---------------------------------------------------------------------------

#: How often ``ping`` is sent to keep the connection alive (docs recommend ~30 s).
DEFAULT_PING_INTERVAL = 30.0

#: Default timeout when waiting for a response to a request.
DEFAULT_REQUEST_TIMEOUT = 30.0

#: Maximum reconnection attempts before giving up.
DEFAULT_MAX_RECONNECT_ATTEMPTS = 5

#: ``duration_unit`` values accepted by the API.
DURATION_UNITS = ("t", "s", "m", "h", "d")

#: Valid ``granularity`` values (seconds) for candles in ticks_history.
CANDLE_GRANULARITIES = (60, 120, 180, 300, 600, 900, 1800, 3600, 7200, 14400, 28800, 86400)

#: Documented OAuth2 scopes.
OAUTH_SCOPES = ("payment", "trade", "account_manage", "application_read")

# Maps request types to their streaming response types in the Deriv API.
REQUEST_TO_RESPONSE_TYPE = {
    "ticks": "tick",
    "ticks_history": "ohlc",
    "balance": "balance",
    "proposal": "proposal",
    "proposal_open_contract": "proposal_open_contract",
    "transaction": "transaction",
}