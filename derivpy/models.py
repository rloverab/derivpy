"""Pydantic data models for the most common Deriv API responses.

These models are *optional*: client calls also expose the raw API ``dict``.
The models simply provide convenient, typed access to the fields a bot cares
about, with validation and type coercion (e.g. string → float).
"""

from __future__ import annotations

from typing import Annotated, Any, Literal
from pydantic import BaseModel, BeforeValidator, Field, model_validator, ConfigDict


def _f(value: Any) -> float | None:
    """Convert to ``float``, tolerating ``None``/empty strings."""
    if value is None or value == "":
        return None
    return float(value)

FloatTolerante = Annotated[float | None, BeforeValidator(_f)]


class Account(BaseModel):
    """Trading account returned by ``REST GET /trading/v1/options/accounts``."""

    account_id: str 
    balance: float = 0.0
    currency: str = ""
    group: str = ""
    status: str = ""
    account_type: str = Field(default="", description="Account type (e.g., 'demo', 'real')")

    @property
    def is_demo(self) -> bool:
        """True if this is a demo account."""
        return self.account_type == "demo"

    @classmethod
    def from_api(cls, d: dict[str, Any]) -> Account:
        """Construct an Account instance from a raw API dictionary."""
        return cls(
            account_id=str(d["account_id"]),
            balance=float(d.get("balance", 0)),
            currency=d.get("currency", ""),
            group=d.get("group", ""),
            status=d.get("status", ""),
            account_type=d.get("account_type", ""),
        )


class Tick(BaseModel):
    """A tick (price update) from the ``ticks`` stream or ``history``."""
    model_config = ConfigDict(
        frozen=True
    )

    symbol: str = ""
    epoch: int
    quote: float
    bid: FloatTolerante = Field(default=None, exclude=True)
    ask: FloatTolerante = Field(default=None, exclude=True)
    pip_size: int = 2
    subscription_id: str | None = Field(default=None, exclude=True, description="ID for ``forget``")

    @property
    def datetime(self):
        """The ``epoch`` as a local ``datetime`` (stdlib only)."""
        from datetime import datetime

        return datetime.fromtimestamp(self.epoch)


class Candle(BaseModel):
    """An OHLC candle from ``ticks_history`` with ``style='candles'``."""

    id: str = Field(default="", exclude=True)
    epoch: int = Field(description="It is an epoch value")
    open: float = Field(description="It is the open price value for the given time")
    high: float = Field(description="It is the high price value for the given time")
    low: float = Field(description="It is the low price value for the given time")
    close: float = Field(description="It is the close price value for the given time")
    granularity: int = Field(default=0, exclude=True)
    open_time: int = Field(default=0, exclude=False)
    pip_size: int = Field(default=1, exclude=True)
    symbol: str = Field(default="", exclude=True)


class Proposal(BaseModel):
    """Response to ``proposal``: a quote for buying a contract."""

    id: str = Field(description="ID to be passed to ``buy``")
    ask_price: float = Field(default=0.0, description="Maximum price to pay")
    payout: float = Field(default=0.0, description="Potential payout")
    spot: float = Field(default=0.0, description="Current spot of the underlying")
    longcode: str = ""
    raw: dict[str, Any] = Field(default_factory=dict, repr=False, exclude=True)

    @model_validator(mode='before')
    @classmethod
    def save_raw_data(cls, data: Any) -> Any:
        """Capture the original payload before Pydantic validation, for debugging."""
        if isinstance(data, dict):
            data['raw'] = data.copy()
        return data


class BuyReceipt(BaseModel):
    """Purchase receipt (response to ``buy``)."""

    contract_id: int
    transaction_id: int = 0
    buy_price: float = 0.0
    payout: float = 0.0
    balance_after: float = 0.0
    longcode: str = ""
    start_time: int = 0
    purchase_time: int = 0


class SellReceipt(BaseModel):
    """Sale receipt (response to ``sell``)."""

    contract_id: int = 0
    sold_for: float = 0.0
    profit: float = 0.0
    balance_after: float = 0.0


class OpenContract(BaseModel):
    """Live contract state (response to ``proposal_open_contract``)."""

    contract_id: int = 0
    status: str = ""                # e.g. "open", "settled", "sold", "expired"
    current_spot: FloatTolerante = None
    bid_price: FloatTolerante = None
    ask_price: FloatTolerante = None
    buy_price: FloatTolerante = None
    payout: FloatTolerante = None
    profit: FloatTolerante = None
    entry_spot: FloatTolerante = None
    exit_spot: FloatTolerante = None
    date_start: int | None = None
    date_expiry: int | None = None
    is_sold: bool = False
    is_expired: bool = False
    is_settled: bool = False
    raw: dict[str, Any] = Field(default_factory=dict, repr=False, exclude=True)

    @property
    def is_open(self) -> bool:
        """True while the contract is still open (sellable / not yet expired)."""
        return not (self.is_sold or self.is_expired or self.is_settled)

    @model_validator(mode='before')
    @classmethod
    def save_raw_data(cls, data: Any) -> Any:
        """Capture the original payload before Pydantic validation, for debugging."""
        if isinstance(data, dict):
            data['raw'] = data.copy()
        return data


class Balance(BaseModel):
    """Balance reported by the ``balance`` stream.

    The API may return a single balance (fields at the root) or an ``accounts``
    list when the token covers multiple accounts.
    """

    balance: float = 0.0
    currency: str = ""
    loginid: str = ""
    accounts: list[dict[str, Any]] = Field(default_factory=list, repr=False)

    @classmethod
    def from_api(cls, d: dict[str, Any]) -> Balance:
        """Construct a Balance from a raw API dictionary, handling the multi-account form."""
        accounts = d.get("accounts") or []
        first = accounts[0] if accounts else d
        return cls(
            balance=float(first.get("balance", 0)),
            currency=first.get("currency", d.get("currency", "")),
            loginid=str(first.get("loginid", d.get("loginid", ""))),
            accounts=accounts,
        )


class Symbol(BaseModel):
    """Instrument returned by ``active_symbols``."""

    exchange_is_open: Literal[0, 1] = Field(description="1 if market is currently open, 0 if closed.")
    is_trading_suspended: Literal[0, 1] = Field(description="1 indicates that trading is currently suspended, 0 if not.")
    market: str = Field(description="Market category (forex, indices, etc).")
    pip_size: float = Field(description="ip size (i.e. minimum fluctuation amount).")
    subgroup: str = Field(description="Subgroup name")
    submarket: str = Field(description="Submarket name.")
    trade_count: int = Field(description="Trade count.")
    underlying_symbol: str = Field(description="The symbol code for this underlying.")
    underlying_symbol_name: str = Field(description="Symbol display name.")
    underlying_symbol_type: str = Field(description="Symbol type (forex, commodities, etc).")


class Contract(BaseModel):
    """Open contract returned by ``portfolio``."""

    auto_run_id: str = Field(default="", description="Identifier of the automated run that purchased this contract", exclude=True)
    buy_price: float = Field(default=0.0, description="Buy price")
    contract_id: int = Field(default=0, description="Internal contract identifier number (to be used in a proposal_open_contract API call)")
    contract_type: str = Field(default="", description="Contract type")
    currency: str = Field(default="", description="Contract currency")
    date_start: int = Field(default=0, description="Epoch of start date")
    expiry_time: int = Field(default=0, description="Epoch of expiry time")
    longcode: str = Field(default="", description="Contract description")
    payout: float = Field(default=0.0, description="Payout price")
    purchase_time: int = Field(default=0, description="Epoch of purchase time")
    shortcode: str = Field(default="", description="Contract short code description")
    transaction_id: int = Field(default=0, description="It is the transaction ID. Every contract (buy or sell) and every payment has a unique ID")
    underlying_symbol: str = Field(default="", description="Symbol code")


class Transaction(BaseModel):
    """Transaction entry returned by ``statement`` / ``profit_table``."""

    action_type: Literal["buy", "sell", "deposit", "withdrawal", "adjustment", "transfer", "hold"] = Field(description="It is the type of action.")
    amount: float = Field(default=0.0, description="It is the amount of transaction.")
    app_id: str | None = Field(default=None, description="ID of the application where this contract was purchased.")
    balance_after: float = Field(default=0.0, description="It is the remaining balance.")
    contract_id: int | None = Field(default=None, description="It is the contract ID.")
    longcode: str = Field(default="", description="The description of contract purchased if description is set to 1.")
    payout: float | None = Field(default=None, description="Payout price")
    purchase_time: int = Field(default=0, description="Time at which contract was purchased, present only for sell transaction")
    reference_id: int | None = Field(default=None, description="Internal transaction identifier for the corresponding buy transaction ( set only for contract selling )")
    shortcode: str | None = Field(default=None, description="Compact description of the contract purchased if description is set to 1.")
    transaction_id: int = Field(default=0, description="It is the transaction ID. In statement every contract (buy or sell) and every payment has a unique ID.")
    transaction_time: int = Field(default=0, description="It is the time of transaction.")