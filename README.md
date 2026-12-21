# derivpy

Librería ligera y legible en **Python ≥ 3.12** para interactuar con la API de Deriv
(datos de mercado, autenticación y trading de opciones). Pensada para consumo
personal — por ejemplo, un bot propio — priorizando simplicidad sobre exhaustividad.

- **Asíncrona** (`asyncio`) de principio a fin.
- **Dependencias core mínimas**: `websockets` y `pydantic`. El REST usa `urllib` de la stdlib.
- **Modelos tipados y validados** con Pydantic v2 (`Tick`, `Candle`, `Symbol`, `Balance`,
  `Proposal`, `BuyReceipt`, `SellReceipt`, `OpenContract`, `Contract`, `Transaction`, `Account`).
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
pip install -e ".[dev]"       # pytest + pytest-asyncio para la suite de tests
```

Requiere Python 3.12 o superior.

## Credenciales

1. Entra en <https://home.deriv.com> → API tokens.
2. Crea una aplicación: anota el **App ID**.
3. Genera un **Personal Access Token (PAT)** con los escopos que necesites.
   Escopos documentados: `trade` (operar y resetear saldo demo), `payment`
   (wallets), `account_manage` (crear cuentas), `application_read` (estadísticas
   de markup de tus apps).
4. Copia la plantilla y rellena tus valores (nunca los escribas en el código):

```bash
cp .env.example .env
```

```ini
DERIV_TOKEN=tu-pat-con-scope-trade
DERIV_APP_ID=12345
```

La librería **no** carga `.env` automáticamente: esa decisión pertenece a tu
aplicación. Los ejemplos usan `python-dotenv` (`load_dotenv()`).

> Alternativa OAuth2 (Authorization Code + PKCE) disponible en `derivpy.auth`:
> `build_authorize_url()` → redirigir al usuario → `parse_callback_url()` →
> `exchange_code()`. Deriv **no emite refresh tokens**: al expirar el access
> token hay que repetir el flujo. Para un bot personal, el PAT es la vía más simple.

## Uso rápido

### Datos de mercado (públicos, sin token)

```python
import asyncio
from derivpy import MarketDataClient

async def main():
    async with MarketDataClient() as market:
        # Últimas 10 velas de 1 minuto del índice Volatility 100
        candles = await market.get_candles("R_100", granularity=60, count=10)
        print(candles[-1].close)

        # Historial de ticks
        ticks, pip_size = await market.get_ticks("R_100", count=5)

        # Stream en vivo
        async for tick in market.stream_ticks("R_100"):
            print(tick.epoch, tick.quote)
            break

asyncio.run(main())
```

### Trading (autenticado, vía gateway OTP)

```python
import asyncio, os
from derivpy import TradingClient

async def main():
    async with TradingClient(
        "DOT90004580",                      # tu account_id (descúbrelo con RestClient)
        token=os.environ["DERIV_TOKEN"],
        app_id=os.environ["DERIV_APP_ID"],
    ) as api:
        balance = await api.get_balance()
        print(balance.balance, balance.currency)

        # Cotiza y compra en un solo paso (proposal → buy)
        receipt = await api.trade(
            contract_type="CALL", underlying_symbol="R_100",
            amount=10, duration=5, duration_unit="t", currency="USD",
        )
        # Monitoriza el contrato hasta que liquide
        async for state in api.watch_contract(receipt.contract_id):
            print(state.status, state.profit)

asyncio.run(main())
```

### Resetear el saldo de la cuenta demo

```python
# Vía REST (descubriendo cuentas):
from derivpy import RestClient

rest = RestClient(token=..., app_id=...)
accounts = await rest.list_accounts()
demo = next(a for a in accounts if a.is_demo)
await rest.reset_demo_balance(demo.account_id)   # vuelve a 10.000 USD

# O directamente desde el TradingClient conectado a esa cuenta:
await api.reset_demo_balance()
```

Requiere scope `trade`. Solo cuentas **demo** (la API responde 400 en cuentas reales).

### Reconexión y resiliencia

```python
from derivpy import TradingClient
from derivpy.reconnection import ReconnectionConfig, ReconnectionMode

cfg = ReconnectionConfig(
    mode=ReconnectionMode.LIMITED_RETRY,  # o INFINITE_RETRY / STOP_ON_FATAL
    max_attempts=5,
    base_delay=1.0, max_delay=300.0,      # backoff exponencial con jitter ±25 %
    zombie_timeout=300.0,                 # sin tráfico → reconexión forzada
    session_max_age=3300.0,               # rota antes del TTL del servidor (~3600 s)
)
api = TradingClient("DOT...", token=..., app_id=..., reconnection_config=cfg)

# Callback de eventos para tu motor: (client_name, event, failure_count) -> bool
async def on_event(name, event, failures):
    return True   # False detiene los reintentos en modo INFINITE_RETRY

api.set_event_callback(on_event)
```

En `TradingClient`, la rotación de sesión espera si hay una operación en curso
(`async with api.trading_section(): ...`) y el OTP se re-solicita automáticamente
en cada reconexión.

Ejemplos completos y ejecutables en `examples/`:

- `examples/market_data.py` — símbolos, velas, ticks y streams en vivo.
- `examples/trading_bot.py` — ciclo completo: cuentas → saldo → cotizar → comprar → seguir el contrato.

## Superficies de la API

| Clase / módulo | Métodos | ¿Token? |
|---|---|---|
| `MarketDataClient` | `active_symbols`, `get_ticks`, `get_candles`, `stream_ticks`, `stream_candles`, `get_server_time` | No |
| `TradingClient` | `get_balance`, `watch_balance`, `propose`, `buy`, `sell`, `trade`, `get_contract`, `watch_contract`, `get_portfolio`, `get_statement`, `get_profit_table`, `reset_demo_balance`, `subscribe`/`forget`/`forget_all`, `request()` para payloads crudos | Sí |
| `RestClient` | `list_accounts`, `get_otp_ws_url`, `reset_demo_balance`, `health` | Sí |
| `derivpy.auth` | `build_authorize_url`, `parse_callback_url`, `exchange_code` (OAuth2 + PKCE) | — |

> **Deprecaciones**: `MarketDataClient.candles()` y `ticks_history()` se mantienen
> por compatibilidad pero **se eliminarán en la v1.0**. Usa `get_candles()` y `get_ticks()`.

Los resultados llegan como modelos Pydantic (`Tick` es inmutable; `Proposal` y
`OpenContract` conservan el JSON original en `.raw`).

## Manejo de errores

Todas las excepciones heredan de `DerivError`:

- `DerivAPIError` — la API devolvió un error (expone `.code`, `.message`, `.status`).
- `DerivAuthError` — token inválido/expirado o sin escopo (REST: 401/403). Hereda de `DerivAPIError`.
- `DerivRateLimitError` — límite de peticiones superado (REST: 429). Hereda de `DerivAPIError`.
- `DerivConnectionError` — fallo de red, WebSocket caído o timeout de petición.
- `DerivTimeoutError` — reservada en la jerarquía (los timeouts de petición se
  emiten actualmente como `DerivConnectionError`).

## Estructura del proyecto

```
derivpy/
├── __init__.py        # API pública
├── _constants.py      # URLs y valores por defecto (único punto de cambio)
├── _base_client.py    # Fontanería WebSocket: req_id, streams, pings, watchdog, rotación
├── reconnection.py    # ReconnectionConfig/Mode/Event: backoff, jitter, callbacks
├── exceptions.py      # Jerarquía de errores
├── models.py          # Modelos Pydantic v2 + parsing tolerante
├── market_data.py     # WebSocket público de datos de mercado
├── rest.py            # Cliente REST (stdlib urllib) + reset demo
├── auth.py            # OAuth2 Authorization Code + PKCE
└── trading.py         # WebSocket autenticado de trading (flujo OTP)
examples/              # Scripts ejecutables de ejemplo
tests/                 # Tests offline con servidor WebSocket falso (6 archivos)
```

## Ejecutar los tests

Los tests no tocan la red: levantan un servidor WebSocket local que imita el
protocolo JSON de Deriv.

```bash
pip install -e ".[dev]"
python -m pytest -q
```

## Notas y advertencias

- ⚠️ **Usa siempre una cuenta DEMO** para probar estrategias. Los derivados con
  dinero real pueden provocar la pérdida total del capital invertido. Esta
  librería es una herramienta técnica, no asesoramiento financiero.
- Los tokens son credenciales sensibles: variables de entorno o gestor de
  secretos. `.env*` está excluido en `.gitignore` (salvo `.env.example`).
- La librería es deliberadamente simple: no cubre toda la API de Deriv. Para
  llamadas no envueltas, usa `TradingClient.request({...})` con el payload JSON
  crudo documentado en <https://developers.deriv.com>.
- Proyecto de uso personal, sin garantías de mantenimiento continuo.
  Contribuciones bienvenidas.

## Licencia

[MIT](LICENSE) — úsala, modifícala y distribúyela libremente, conservando el
aviso de copyright. Sin garantía de ningún tipo.