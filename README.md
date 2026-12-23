# derivpy

**English** | [Español](#español)

A lightweight, readable **Python ≥ 3.12** library for the Deriv API (market data,
authentication and options trading). Built for personal use — e.g. your own bot —
prioritizing simplicity over exhaustiveness.

- **Asynchronous** (`asyncio`) end to end.
- **Minimal core dependencies**: `websockets` and `pydantic`. REST uses stdlib `urllib`.
- **Typed, validated models** with Pydantic v2 (`Tick`, `Candle`, `Symbol`, `Balance`,
  `Proposal`, `BuyReceipt`, `SellReceipt`, `OpenContract`, `Contract`, `Transaction`, `Account`).
- **Built-in resilient reconnection**: exponential backoff with jitter, zombie-connection
  watchdog, proactive session rotation before the server TTL, and event callbacks for your engine.
- Based on the official documentation: <https://developers.deriv.com/llms.txt>.

## Installation

```bash
git clone https://github.com/rloverab/derivpy.git
cd derivpy
pip install -e .

# Optional extras:
pip install -e ".[examples]"  # python-dotenv for the examples
pip install -e ".[dev]"       # pytest + pytest-asyncio for the test suite
```

Requires Python 3.12 or newer.

## Credentials

1. Go to <https://home.deriv.com> → API tokens.
2. Create an application: note the **App ID**.
3. Generate a **Personal Access Token (PAT)** with the scopes you need.
   Documented scopes: `trade` (trading and demo balance reset), `payment` (wallets),
   `account_manage` (create accounts), `application_read` (your apps' markup statistics).
4. Copy the template and fill in your values (never hardcode them):

```bash
cp .env.example .env
```

```ini
DERIV_TOKEN=your-pat-with-trade-scope
DERIV_APP_ID=12345
```

The library does **not** load `.env` automatically: that decision belongs to your
application. The examples use `python-dotenv` (`load_dotenv()`).

> OAuth2 alternative (Authorization Code + PKCE) available in `derivpy.auth`:
> `build_authorize_url()` → redirect the user → `parse_callback_url()` →
> `exchange_code()`. Deriv **does not issue refresh tokens**: when the access
> token expires, repeat the flow. For a personal bot, a PAT is the simplest path.

## Quick start

### Market data (public, no token)

```python
import asyncio
from derivpy import MarketDataClient

async def main():
    async with MarketDataClient() as market:
        # Last 10 one-minute candles of the Volatility 100 index
        candles = await market.get_candles("R_100", granularity=60, count=10)
        print(candles[-1].close)

        # Tick history
        ticks, pip_size = await market.get_ticks("R_100", count=5)

        # Live stream
        async for tick in market.stream_ticks("R_100"):
            print(tick.epoch, tick.quote)
            break

asyncio.run(main())
```

### Trading (authenticated, via OTP gateway)

```python
import asyncio, os
from derivpy import TradingClient

async def main():
    async with TradingClient(
        "DOT90004580",                      # your account_id (discover it via RestClient)
        token=os.environ["DERIV_TOKEN"],
        app_id=os.environ["DERIV_APP_ID"],
    ) as api:
        balance = await api.get_balance()
        print(balance.balance, balance.currency)

        # Quote and buy in one step (proposal → buy)
        receipt = await api.trade(
            contract_type="CALL", underlying_symbol="R_100",
            amount=10, duration=5, duration_unit="t", currency="USD",
        )
        # Monitor the contract until it settles
        async for state in api.watch_contract(receipt.contract_id):
            print(state.status, state.profit)

asyncio.run(main())
```

### Reset the demo account balance

```python
# Via REST (discovering accounts):
from derivpy import RestClient

rest = RestClient(token=..., app_id=...)
accounts = await rest.list_accounts()
demo = next(a for a in accounts if a.is_demo)
await rest.reset_demo_balance(demo.account_id)   # back to 10,000 USD

# Or directly from a TradingClient connected to that account:
await api.reset_demo_balance()
```

Requires the `trade` scope. **Demo accounts only** (the API returns 400 for real accounts).

### Reconnection & resilience

```python
from derivpy import TradingClient
from derivpy.reconnection import ReconnectionConfig, ReconnectionMode

cfg = ReconnectionConfig(
    mode=ReconnectionMode.LIMITED_RETRY,  # or INFINITE_RETRY / STOP_ON_FATAL
    max_attempts=5,
    base_delay=1.0, max_delay=300.0,      # exponential backoff with ±25% jitter
    zombie_timeout=300.0,                 # no traffic → forced reconnection
    session_max_age=3300.0,               # rotate before the server TTL (~3600 s)
)
api = TradingClient("DOT...", token=..., app_id=..., reconnection_config=cfg)

# Event callback for your engine: (client_name, event, failure_count) -> bool
async def on_event(name, event, failures):
    return True   # False stops retries in INFINITE_RETRY mode

api.set_event_callback(on_event)
```

In `TradingClient`, session rotation waits if a trade is in flight
(`async with api.trading_section(): ...`), and the OTP is automatically
re-requested on every reconnection.

Full runnable examples in `examples/`:

- `examples/market_data.py` — symbols, candles, ticks and live streams.
- `examples/trading_bot.py` — full cycle: accounts → balance → quote → buy → track the contract.

## API surfaces

| Class / module | Methods | Token? |
|---|---|---|
| `MarketDataClient` | `active_symbols`, `get_ticks`, `get_candles`, `stream_ticks`, `stream_candles`, `get_server_time` | No |
| `TradingClient` | `get_balance`, `watch_balance`, `propose`, `buy`, `sell`, `trade`, `get_contract`, `watch_contract`, `get_portfolio`, `get_statement`, `get_profit_table`, `reset_demo_balance`, `subscribe`/`forget`/`forget_all`, `request()` for raw payloads | Yes |
| `RestClient` | `list_accounts`, `get_otp_ws_url`, `reset_demo_balance`, `health` | Yes |
| `derivpy.auth` | `build_authorize_url`, `parse_callback_url`, `exchange_code` (OAuth2 + PKCE) | — |

> **Deprecations**: `MarketDataClient.candles()` and `ticks_history()` are kept for
> compatibility but **will be removed in v1.0**. Use `get_candles()` and `get_ticks()`.

Results arrive as Pydantic models (`Tick` is immutable; `Proposal` and
`OpenContract` keep the original JSON in `.raw`).

## Error handling

All exceptions inherit from `DerivError`:

- `DerivAPIError` — the API returned an error (exposes `.code`, `.message`, `.status`).
- `DerivAuthError` — invalid/expired token or missing scope (REST: 401/403). Inherits `DerivAPIError`.
- `DerivRateLimitError` — rate limit exceeded (REST: 429). Inherits `DerivAPIError`.
- `DerivConnectionError` — network failure, WebSocket down, or request timeout.
- `DerivTimeoutError` — reserved in the hierarchy (request timeouts currently
  surface as `DerivConnectionError`).

## Project structure

```
derivpy/
├── __init__.py        # Public API
├── _constants.py      # URLs and defaults (single point of change)
├── _base_client.py    # WebSocket plumbing: req_id, streams, pings, watchdog, rotation
├── reconnection.py    # ReconnectionConfig/Mode/Event: backoff, jitter, callbacks
├── exceptions.py      # Error hierarchy
├── models.py          # Pydantic v2 models + tolerant parsing
├── market_data.py     # Public market-data WebSocket
├── rest.py            # REST client (stdlib urllib) + demo reset
├── auth.py            # OAuth2 Authorization Code + PKCE
└── trading.py         # Authenticated trading WebSocket (OTP flow)
examples/              # Runnable example scripts
tests/                 # Offline tests with a fake WebSocket server
```

## Running the tests

The tests never touch the network: they spin up a local WebSocket server that
mimics Deriv's JSON protocol.

```bash
pip install -e ".[dev]"
python -m pytest -q
```

## Notes & warnings

- ⚠️ **Always use a DEMO account** to test strategies. Real-money derivatives can
  lead to the total loss of the invested capital. This library is a technical
  tool, not financial advice.
- Tokens are sensitive credentials: use environment variables or a secrets
  manager. `.env*` is excluded in `.gitignore` (except `.env.example`).
- The library is deliberately simple: it does not cover the whole Deriv API.
  For unwrapped calls, use `TradingClient.request({...})` with the raw JSON
  payload documented at <https://developers.deriv.com>.
- Personal project, no guarantee of ongoing maintenance. Contributions welcome.

## License

[MIT](LICENSE) — use, modify and distribute freely, keeping the copyright
notice. No warranty of any kind.

---

# Español

[English](#derivpy) | [Español](#español)

Librería ligera y legible en **Python ≥ 3.12** para interactuar con la API de Deriv
(datos de mercado, autenticación y trading de opciones). Pensada para consumo
personal — por ejemplo, un bot propio — priorizando simplicidad sobre exhaustividad.

- **Asíncrona** (`asyncio`) de principio a fin.
- **Dependencias core mínimas**: `websockets` y `pydantic`. El REST usa `urllib` de la stdlib.
- **Modelos tipados y validados** con Pydantic v2.
- **Reconexión resiliente integrada**: backoff exponencial con jitter, watchdog de
  conexiones zombie, rotación proactiva de sesión antes del TTL del servidor y
  callbacks de eventos para tu motor.
- Basada en la documentación oficial: <https://developers.deriv.com/llms.txt>.

## Instalación

```bash
git clone https://github.com/rloverab/derivpy.git
cd derivpy
pip install -e .

# Opcionales:
pip install -e ".[examples]"  # python-dotenv para los ejemplos
pip install -e ".[dev]"       # pytest + pytest-asyncio para los tests
```

## Credenciales

1. Entra en <https://home.deriv.com> → API tokens y crea una aplicación (**App ID**).
2. Genera un **PAT** con los escopos necesarios: `trade` (operar y resetear saldo
   demo), `payment` (wallets), `account_manage` (crear cuentas), `application_read`.
3. Copia la plantilla y rellena tus valores (nunca los escribas en el código):

```bash
cp .env.example .env
```

La librería **no** carga `.env` automáticamente: esa decisión pertenece a tu
aplicación. Los ejemplos usan `python-dotenv` (`load_dotenv()`).

> Alternativa OAuth2 (Authorization Code + PKCE) en `derivpy.auth`. Deriv **no
> emite refresh tokens**: al expirar el token hay que repetir el flujo. Para un
> bot personal, el PAT es la vía más simple.

## Uso rápido

Los ejemplos de código de la sección en inglés son válidos tal cual (el código
es idéntico en ambos idiomas):

- **Datos públicos**: `get_candles()`, `get_ticks()`, `stream_ticks()` con `MarketDataClient`.
- **Trading**: `TradingClient(account_id, token=..., app_id=...)` → `get_balance()` →
  `trade()` → `watch_contract()`.
- **Reset demo**: `rest.reset_demo_balance(account_id)` o `api.reset_demo_balance()`
  (solo cuentas demo, scope `trade`, vuelve a 10.000 USD).
- **Reconexión**: `ReconnectionConfig(mode=..., max_attempts=..., zombie_timeout=...,
  session_max_age=...)` + `set_event_callback()`.

Ejemplos completos y ejecutables en `examples/`.

## Superficies de la API

| Clase / módulo | Métodos | ¿Token? |
|---|---|---|
| `MarketDataClient` | `active_symbols`, `get_ticks`, `get_candles`, `stream_ticks`, `stream_candles`, `get_server_time` | No |
| `TradingClient` | `get_balance`, `watch_balance`, `propose`, `buy`, `sell`, `trade`, `get_contract`, `watch_contract`, `get_portfolio`, `get_statement`, `get_profit_table`, `reset_demo_balance`, `subscribe`/`forget`/`forget_all`, `request()` | Sí |
| `RestClient` | `list_accounts`, `get_otp_ws_url`, `reset_demo_balance`, `health` | Sí |
| `derivpy.auth` | `build_authorize_url`, `parse_callback_url`, `exchange_code` | — |

> **Deprecaciones**: `candles()` y `ticks_history()` se eliminarán en la v1.0.
> Usa `get_candles()` y `get_ticks()`.

## Manejo de errores

Todas heredan de `DerivError`: `DerivAPIError` (`.code`, `.message`, `.status`),
`DerivAuthError` (401/403), `DerivRateLimitError` (429), `DerivConnectionError`
(red/timeout) y `DerivTimeoutError` (reservada; los timeouts se emiten hoy como
`DerivConnectionError`).

## Tests

```bash
pip install -e ".[dev]"
python -m pytest -q
```

Los tests no tocan la red: levantan un servidor WebSocket local que imita el
protocolo JSON de Deriv.

## Notas y advertencias

- ⚠️ **Usa siempre una cuenta DEMO** para probar estrategias. Los derivados con
  dinero real pueden provocar la pérdida total del capital invertido. Esta
  librería es una herramienta técnica, no asesoramiento financiero.
- Los tokens son credenciales sensibles: variables de entorno o gestor de secretos.
- Proyecto de uso personal, sin garantías de mantenimiento continuo.
  Contribuciones bienvenidas.

## Licencia

[MIT](LICENSE) — úsala, modifícala y distribúyela libremente, conservando el
aviso de copyright. Sin garantía de ningún tipo.