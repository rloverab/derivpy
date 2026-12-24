#!/usr/bin/env python3
"""Example: minimal trading bot on a Deriv DEMO account.

You need a Personal Access Token (PAT) with the ``trade`` scope and your App ID:

* Create them at https://home.deriv.com/dashboard/profile/api-tokens
* Copy ``.env.example`` to ``.env`` and fill in DERIV_TOKEN / DERIV_APP_ID
  (or export them as environment variables).

The script:

1. Lists your accounts via REST and picks the first demo account.
2. Opens the authenticated WebSocket (OTP flow) and prints the balance.
3. Quotes and buys a 5-tick CALL contract on R_100.
4. Monitors the contract until it settles and prints the result.

⚠️  ALWAYS use a demo account to test strategies. Run::

    python examples/trading_bot.py
"""

from __future__ import annotations

import asyncio
import logging
import os

from dotenv import load_dotenv

from derivpy import RestClient, TradingClient

load_dotenv()

async def main() -> None:
    token = os.environ["DERIV_TOKEN"]      # PAT (or OAuth2 access token)
    app_id = os.environ.get("DERIV_APP_ID")  # required with a PAT

    # 1) REST: discover the token holder's accounts.
    rest = RestClient(token=token, app_id=app_id)
    accounts = await rest.list_accounts()
    for a in accounts:
        print(f"Account {a.account_id:>10} | {a.account_type:<4} | "
              f"{a.balance} {a.currency}")

    demo = next((a for a in accounts if a.account_type == "demo"), None)
    if demo is None:
        raise SystemExit("No demo account found; create one on the Deriv website.")

    # 2) Authenticated WebSocket via an OTP URL for that account.
    async with TradingClient(demo.account_id, token=token, app_id=app_id) as api:
        balance = await api.get_balance()
        print(f"Balance: {balance.balance} {balance.currency}")

        # 3) Propose → buy (official workflow).
        receipt = await api.trade(
            contract_type="CALL",       # wins if the price is higher at expiry
            underlying_symbol="R_100",
            amount=10.0,                # stake
            basis="stake",
            duration=5,
            duration_unit="t",          # 5 ticks
            currency=demo.currency,
        )
        print(f"Bought contract {receipt.contract_id} for {receipt.buy_price} "
              f"(potential payout {receipt.payout})")

        # 4) Monitor until the contract closes.
        async for state in api.watch_contract(receipt.contract_id):
            print(f"  state={state.status:>8} profit={state.profit}")

        final = await api.get_balance()
        print(f"Final balance: {final.balance} {final.currency}")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    asyncio.run(main())