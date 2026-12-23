"""derivpy — a lightweight, readable Python client for the Deriv API (www.deriv.com).

Designed for personal use (e.g. your own bot). Python >= 3.12, fully asynchronous
(asyncio), with minimal core dependencies: `websockets <https://pypi.org/project/websockets/>`_
and `pydantic <https://pypi.org/project/pydantic/>`_.

Three surfaces, following the official docs (https://developers.deriv.com/llms.txt):

* :class:`~derivpy.market_data.MarketDataClient` — public market data
  (ticks, candles, symbols), **no authentication**.
* :class:`~derivpy.trading.TradingClient` — authenticated trading over the OTP
  WebSocket gateway (propose, buy, sell, balance, portfolio…).
* :class:`~derivpy.rest.RestClient` — REST (list accounts, request OTP URLs,
  reset demo balance).

Getting credentials
-------------------
1. Create an app at https://home.deriv.com/dashboard/profile/api-tokens → get an
   ``App ID`` and a ``Personal Access Token`` (PAT) with the scopes you need
   (``trade`` to trade). A PAT is the simplest path for a personal bot.
2. OAuth2 alternative (Authorization Code + PKCE) in :mod:`derivpy.auth`.

Quick start
-----------
::

    import asyncio, os
    from derivpy import MarketDataClient, TradingClient

    async def main() -> None:
        # Public data, no token:
        async with MarketDataClient() as market:
            candles = await market.get_candles("R_100", granularity=60, count=10)
            print(candles[-1].close)

        # Authenticated trading (PAT + App ID + account_id):
        async with TradingClient(
            "DOT90004580",
            token=os.environ["DERIV_TOKEN"],
            app_id=os.environ["DERIV_APP_ID"],
        ) as api:
            balance = await api.get_balance()
            receipt = await api.trade(
                contract_type="CALL", underlying_symbol="R_100",
                amount=10, duration=5, duration_unit="t", currency="USD",
            )
            async for state in api.watch_contract(receipt.contract_id):
                print(state.status, state.profit)

    asyncio.run(main())
"""

from __future__ import annotations

from .auth import build_authorize_url, exchange_code, parse_callback_url
from .exceptions import (
    DerivAPIError,
    DerivAuthError,
    DerivConnectionError,
    DerivError,
    DerivRateLimitError,
    DerivTimeoutError,
)
from .market_data import MarketDataClient
from .models import (
    Account,
    Balance,
    BuyReceipt,
    Candle,
    Contract,
    OpenContract,
    Proposal,
    SellReceipt,
    Symbol,
    Tick,
    Transaction,
)
from .rest import RestClient
from .trading import TradingClient

__version__ = "0.1.0"

__all__ = [
    # Clientes
    "MarketDataClient",
    "TradingClient",
    "RestClient",
    # Auth OAuth2
    "build_authorize_url",
    "exchange_code",
    "parse_callback_url",
    # Excepciones
    "DerivError",
    "DerivAPIError",
    "DerivAuthError",
    "DerivRateLimitError",
    "DerivConnectionError",
    "DerivTimeoutError",
    # Modelos
    "Account",
    "Balance",
    "BuyReceipt",
    "Candle",
    "Contract",
    "OpenContract",
    "Proposal",
    "SellReceipt",
    "Symbol",
    "Tick",
    "Transaction",
]
