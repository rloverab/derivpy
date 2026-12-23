"""PUBLIC market-data client (WebSocket, no authentication).

Connects to ``wss://api.derivws.com/trading/v1/options/ws/public`` and offers:

* active symbols, tick/candle history,
* live streams as async iterators (``async for tick in api.stream_ticks(...)``).

No token required.

Example::

    async with MarketDataClient() as api:
        candles = await api.get_candles("R_100", granularity=60, count=50)
        async for tick in api.stream_ticks("R_100"):
            print(tick.quote)
"""

from __future__ import annotations

import logging
from typing import AsyncIterator, Literal
from typing_extensions import deprecated

from derivpy.models import Candle, Symbol, Tick
from derivpy.reconnection import ReconnectionConfig
from ._base_client import BaseDerivWSClient


from . import _constants as C

logger = logging.getLogger("derivpy.marketdata")


class MarketDataClient(BaseDerivWSClient):
    """Connection to the public market-data gateway.

    Args:
        url: alternative gateway if the public one changes in the future.
        request_timeout: maximum seconds to wait for a one-shot response.
        ping_interval: seconds between keep-alive pings.
        reconnection_config: reconnection strategy configuration.
    """

    def __init__(
        self,
        url: str = C.PUBLIC_WS_URL,
        *,
        request_timeout: float = C.DEFAULT_REQUEST_TIMEOUT,
        ping_interval: float = C.DEFAULT_PING_INTERVAL,
        reconnection_config: ReconnectionConfig | None = None,
    ) -> None:
        super().__init__(
            url,
            request_timeout=request_timeout,
            ping_interval=ping_interval,
            reconnection_config=reconnection_config
        )

    async def _fetch_history(
        self,
        symbol: str,
        style: Literal["ticks", "candles"],
        *,
        adjust_start_time: Literal[1] | None = None,
        count: int | None = None,
        end: str | int = "latest",
        start: int | None = None,
        granularity: int | None = None,
        passthrough: dict | None = None,
        req_id: int | None = None,
    ) -> dict:
        """Build and send the request to the 'ticks_history' endpoint."""
        payload = {
            "ticks_history": symbol,
            "style": style, # Aquí se inyecta dinámicamente "ticks" o "candles"
        }

        if adjust_start_time is not None:
            payload["adjust_start_time"] = adjust_start_time
        if count is not None:
            payload["count"] = min(max(1, count), 1000)
        if end is not None:
            payload["end"] = end
        if start is not None:
            payload["start"] = min(max(0, start), 9999999999)
        if granularity is not None:
            payload["granularity"] = granularity
        if passthrough is not None:
            payload["passthrough"] = passthrough
        if req_id is not None:
            payload["req_id"] = req_id

        return await self.request(payload)
        

    # ------------------------------------------------------------------ #
    # High-level API
    # ------------------------------------------------------------------ #
    async def active_symbols(
        self, 
        active_symbols: Literal['full', 'brief'] = 'brief', 
        contract_type: str | None = None,
        passthrough: dict | None = None,
        req_id: int | None = None
    ) -> list[Symbol]:
        """``active_symbols`` — instruments available for trading."""
        payload = {"active_symbols": active_symbols}

        if contract_type is not None:
            payload["contract_type"] = contract_type

        if passthrough is not None:
            payload["passthrough"] = passthrough

        if req_id is not None:
            payload["req_id"] = req_id

        resp = await self.request(payload)
        key = "active_symbols" if "active_symbols" in resp else "underlying"
        return [Symbol.model_validate(d) for d in resp.get(key, [])]

    async def get_ticks(
        self,
        symbol: str,
        *,
        count: int = 10,
        end: str | int = "latest",
        start: int | None = None,
        passthrough: dict | None = None,
        req_id: int | None = None,
    ) -> tuple[list[Tick], int]:
        """Fetch the tick history for a symbol.

        Returns:
            Tuple of (list of Tick objects, pip size).
        """
        resp = await self._fetch_history(
            symbol=symbol,
            style="ticks", # Forzamos el estilo correcto
            count=count,
            end=end,
            start=start,
            passthrough=passthrough,
            req_id=req_id,
        )
        
        history = resp.get("history") or {}
        prices = history.get("prices") or []
        times = history.get("times") or []
        pip_size = int(resp.get("pip_size", 2))
        
        ticks = [
            Tick(symbol=symbol, epoch=int(t), quote=float(p), pip_size=pip_size)
            for t, p in zip(times, prices)
        ]
        return ticks, pip_size

    @deprecated("Use 'get_ticks()' instead. Will be removed in v1.0.")
    async def ticks_history(
        self,
        symbol: str,
        *,
        adjust_start_time: Literal[1] | None = None,
        count: int | None = None,
        end: str | int = "latest",
        start: int | None = None,
        passthrough: dict | None = None,
        req_id: int | None = None
    ) -> tuple[list[Tick], int]:
        """``ticks_history`` (style=ticks) — price ticks.
        
        .. deprecated:: Use ``get_ticks()`` instead. Will be removed in v1.0.

        Args:
            granularity: candle size in seconds (see ``CANDLE_GRANULARITIES``).
        """
        payload = {
            "ticks_history": symbol,
            "style": "ticks"
        }

        if adjust_start_time is not None:
            payload["adjust_start_time"] = adjust_start_time

        if count is not None:
            payload["count"] = min(max(1, count), 1000)

        if end is not None:
            payload["end"] = end

        if start is not None:
            payload["start"] = min(max(0, start), 9999999999)

        if passthrough is not None:
            payload["passthrough"] = passthrough

        if req_id is not None:
            payload["req_id"] = req_id

        resp = await self.request(payload)
        history = resp.get("history") or {}
        prices = history.get("prices") or []
        times = history.get("times") or []
        pip_size = int(resp.get("pip_size", 2))
        ticks = [
            Tick(symbol=symbol, epoch=int(t), quote=float(p), pip_size=pip_size)
            for t, p in zip(times, prices)
        ]
        return ticks, pip_size

    async def get_candles(
        self,
        symbol: str,
        *,
        granularity: Literal[60, 120, 180, 300, 600, 900, 1800, 3600, 7200, 14400, 28800, 86400],
        count: int = 10,
        end: str | int = "latest",
        start: int | None = None,
        passthrough: dict | None = None,
        req_id: int | None = None,
    ) -> list[Candle]:
        """Fetch OHLC candle history for a symbol.

        Args:
            granularity: candle size in seconds (required; see ``CANDLE_GRANULARITIES``).
            count: number of candles to return (1–1000).
            end: ``"latest"`` or an epoch cutoff.
            start: optional epoch lower bound.
        """
        if granularity not in C.CANDLE_GRANULARITIES:
            raise ValueError(
                f"granularity={granularity} no válido; usa uno de {C.CANDLE_GRANULARITIES}"
            )

        resp = await self._fetch_history(
            symbol=symbol,
            style="candles", # Forzamos el estilo correcto (aquí estaba el bug)
            granularity=granularity,
            count=count,
            end=end,
            start=start,
            passthrough=passthrough,
            req_id=req_id,
        )
        
        return [Candle.model_validate(c) for c in resp.get("candles", [])]

    @deprecated("Use 'get_candles()' instead. Will be removed in v1.0.")
    async def candles(
        self,
        symbol: str,
        *,
        adjust_start_time: Literal[1] | None = None,
        count: int | None = None,
        end: str | int = "latest",
        granularity: Literal[60, 120, 180, 300, 600, 900, 1800, 3600, 7200, 14400, 28800, 86400] = 60,
        start: int | None = None,
        passthrough: dict | None = None,
        req_id: int | None = None
    ) -> list[Candle]:
        """``ticks_history`` (style=candles) — OHLC candles.

        .. deprecated:: Use ``get_candles()`` instead. Will be removed in v1.0.

        Args:
            granularity: candle size in seconds (see ``CANDLE_GRANULARITIES``).
        """
        if granularity not in C.CANDLE_GRANULARITIES:
            raise ValueError(
                f"granularity={granularity} no válido; usa uno de {C.CANDLE_GRANULARITIES}"
            )
        payload = {
            "ticks_history": symbol,
            "style": "candles"
        }
        
        if adjust_start_time is not None:
            payload["adjust_start_time"] = adjust_start_time
        
        if count is not None:
            payload["count"] = min(max(1, count), 1000)
        
        if end is not None:
            payload["end"] = end

        if granularity is not None:
            payload["granularity"] = granularity
        
        if start is not None:
            payload["start"] = min(max(0, start), 9999999999)
        
        if passthrough is not None:
            payload["passthrough"] = passthrough
        
        if req_id is not None:
            payload["req_id"] = req_id

        resp = await self.request(payload)
        return [
            Candle.model_validate(c)
            for c in resp.get("candles", [])
        ]

    async def stream_ticks(self, symbol: str) -> AsyncIterator[Tick]:
        """Live tick stream for a symbol (``ticks`` + ``subscribe``)."""
        async for msg in self._stream({"ticks": symbol}):
            if msg.get("tick"):
                yield Tick.model_validate(msg["tick"])

    async def stream_candles(
            self, 
            symbol: str, 
            *, 
            granularity: Literal[60, 120, 180, 300, 600, 900, 1800, 3600, 7200, 14400, 28800, 86400] = 60) -> AsyncIterator[Candle]:
        """Live OHLC candle stream (``ohlc`` + ``subscribe``)."""
        async for msg in self._stream(
            {"ticks_history": symbol, "end": "latest", "style": "candles", "granularity": granularity}
        ):
            ohlc = msg.get("ohlc")
            if ohlc:
                yield Candle.model_validate(ohlc)

    async def get_server_time(self) -> int:
        """``time`` — server time (epoch seconds)."""
        resp = await self.request({"time": 1})
        return int(resp["time"])