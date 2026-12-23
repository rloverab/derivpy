#!/usr/bin/env python3
"""Example: PUBLIC market data (no token required).

Shows available symbols, the latest candles and a few live ticks from a
synthetic index. Run::

    python examples/market_data.py [SYMBOL]
"""

from __future__ import annotations

import asyncio
import sys

from derivpy import MarketDataClient

async def main(symbol: str = "R_100") -> None:
    async with MarketDataClient() as market:
        # 1) Synthetic-market symbols (brief)
        symbols = await market.active_symbols()
        synth = [s for s in symbols if s.market == "synthetic_index"][:5]
        print("Synthetic indices:", ", ".join(f"{s.underlying_symbol} ({s.underlying_symbol_name})" for s in synth))

        # 2) Last 10 one-minute candles
        candles = await market.get_candles(symbol, granularity=60, count=10)
        last = candles[-1]
        print(
            f"Last candle {symbol}: open={last.open} high={last.high} "
            f"low={last.low} close={last.close}"
        )

        # 3) Tick history
        ticks, pip_size = await market.get_ticks(symbol, count=5)
        print(f"Last {len(ticks)} ticks (pip_size={pip_size}):", [t.quote for t in ticks])

        # 4) Live stream: read 5 ticks and exit
        print(f"Receiving 5 live ticks for {symbol}…")
        count = 0
        async for tick in market.stream_ticks(symbol):
            count += 1
            print(f"  tick #{count}: {tick.quote} @ {tick.datetime.time()}")
            if count >= 5:
                break

if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "R_100"))