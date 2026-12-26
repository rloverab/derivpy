"""Internal WebSocket plumbing shared by all Deriv clients.

Handles request/response correlation (req_id), stream routing, application
pings, zombie detection (watchdog), proactive session rotation and the
reconnection state machine. Not part of the public API.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
from abc import ABC
from collections.abc import AsyncIterator
from typing import Any

import websockets
from websockets import State

from . import _constants as C
from .exceptions import DerivAPIError, DerivConnectionError
from .reconnection import (
    EventCallback,
    ReconnectionConfig,
    ReconnectionEvent,
    ReconnectionMode,
)

logger = logging.getLogger("derivpy.base")


class BaseDerivWSClient(ABC):
    """Base class managing the Deriv WebSocket plumbing (internal)."""

    def __init__(
        self,
        url: str,
        *,
        request_timeout: float = 10.0,
        ping_interval: float = 30.0,
        reconnection_config: ReconnectionConfig | None = None,
    ) -> None:
        """Initializes the base configuration for the Deriv WebSocket client."""
        self._url = url
        self.request_timeout = request_timeout
        self.ping_interval = ping_interval

        self._ws: websockets.ClientConnection | None = None
        self._recv_task: asyncio.Task[None] | None = None
        self._ping_task: asyncio.Task[None] | None = None
        self._reconnect_task: asyncio.Task[None] | None = None
        self._req_counter = 0
        self._req_id_floor: int | None = None
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._streams: dict[int, tuple[set[str], asyncio.Queue]] = {}
        self._active_subscriptions: dict[int, dict[str, Any]] = {}
        self._closing = False

        # Robust reconnection system
        self._reconnection_config = reconnection_config or ReconnectionConfig()
        self._reconnect_lock = asyncio.Lock()
        self._connection_event = asyncio.Event()
        self._consecutive_failures = 0
        self._event_callback: EventCallback | None = None
        self._event_callback_timeout: float = (
            self._reconnection_config.event_callback_timeout
        )
        
        # Proactive rotation and watchdog
        self._connected_at: float = 0.0          # cuándo se abrió el socket actual
        self._last_msg_ts: float = 0.0           # último mensaje recibido (incluye pongs)
        self._rotation_task: asyncio.Task[None] | None = None
        self._watchdog_task: asyncio.Task[None] | None = None
        self._planned_rotation: bool = False     # la desconexión fue decidida por nosotros
        self._graceful_close: bool = False       # el servidor cerró con código 1000/1001

    @property
    def is_connection_stable(self) -> bool:
        """True if the connection event is set and the socket is open."""
        return self._connection_event.is_set() and self.is_connected

    @property
    def is_connected(self) -> bool:
        """True if the WebSocket connection is active and has not been closed."""
        return self._ws is not None and self._ws.state == State.OPEN

    @property
    def is_reconnecting(self) -> bool:
        """True if a reconnection cycle is in progress."""
        return self._reconnect_lock.locked() or (
            self._reconnect_task is not None and not self._reconnect_task.done()
        )

    @property
    def reconnection_config(self) -> ReconnectionConfig:
        """Configuración de reconexión efectiva (solo lectura). API pública."""
        return self._reconnection_config
    
    def set_event_callback(
        self,
        callback: EventCallback,
        timeout: float | None = None,
    ) -> None:
        """Register a robust event callback with timeout and error handling."""
        self._event_callback = callback
        if timeout is not None:
            self._event_callback_timeout = timeout

    async def _invoke_event_callback(
        self,
        event: ReconnectionEvent,
        failure_count: int,
    ) -> bool:
        """Invoke the callback safely with timeout and error handling."""
        if not self._event_callback:
            return event != ReconnectionEvent.FATAL_FAILURE

        client_name = self.__class__.__name__

        try:
            result = await asyncio.wait_for(
                asyncio.shield(self._event_callback(client_name, event, failure_count)),
                timeout=self._event_callback_timeout,
            )
            return bool(result)

        except asyncio.TimeoutError:
            logger.error(
                "[%s] ⏱️ Callback timeout tras %.1fs para evento %s. "
                "Asumiendo comportamiento por defecto.",
                client_name,
                self._event_callback_timeout,
                event.name,
            )
            return event != ReconnectionEvent.FATAL_FAILURE

        except Exception as exc:
            logger.error(
                "[%s] ❌ Excepción en callback para evento %s: %s. "
                "Continuando con comportamiento por defecto.",
                client_name,
                event.name,
                exc,
                exc_info=True,
            )
            return event != ReconnectionEvent.FATAL_FAILURE

    async def _cancel_background_tasks(self) -> None:
        """Cancel background tasks cleanly, avoiding self-cancellation."""
        current = asyncio.current_task()
        for attr in ("_ping_task", "_recv_task", "_rotation_task", "_watchdog_task"):
            task: asyncio.Task[None] | None = getattr(self, attr)
            setattr(self, attr, None)
            if task and task is not current and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    async def _close_socket(self) -> None:
        """Close the current WebSocket safely."""
        ws = self._ws
        self._ws = None
        if ws is not None:
            with contextlib.suppress(Exception):
                await ws.close()

    def _fail_pending_requests(self, reason: str) -> None:
        """Fail all in-flight pending requests with a connection error."""
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(DerivConnectionError(reason))
        self._pending.clear()

    async def _open_socket(self) -> None:
        """Open the WebSocket and start internal loops without marking the connection stable yet."""
        self._connection_event.clear()
        await self._cancel_background_tasks()
        await self._close_socket()

        try:
            self._ws = await websockets.connect(
                self._url,
                open_timeout=self.request_timeout,
                close_timeout=5,
                ping_interval=None,
                ping_timeout=None,
            )
        except (OSError, asyncio.TimeoutError, websockets.WebSocketException) as exc:
            raise DerivConnectionError(f"Fallo de conexión a {self._url}: {exc}") from exc

        client_name = self.__class__.__name__  # ← de aquí sale client_name (variable local)
        self._connected_at = time.monotonic()
        self._last_msg_ts = time.monotonic()

        self._recv_task = asyncio.create_task(
            self._recv_loop(), name=f"{client_name}-recv"
        )

        if self.ping_interval > 0:
            self._ping_task = asyncio.create_task(
                self._ping_loop(), name=f"{client_name}-ping"
            )

        self._rotation_task = asyncio.create_task(
            self._rotation_loop(), name=f"{client_name}-rotation"
        )
        self._watchdog_task = asyncio.create_task(
            self._watchdog_loop(), name=f"{client_name}-watchdog"
        )

        await self._on_connected()

    async def connect(self) -> None:
        """Connect to the WebSocket and mark the connection as stable."""
        self._closing = False
        await self._open_socket()
        self._connection_event.set()

    async def disconnect(self) -> None:
        """Close the connection gracefully and stop any reconnection in progress."""
        self._connection_event.clear()
        self._closing = True

        current = asyncio.current_task()
        if (
            self._reconnect_task
            and self._reconnect_task is not current
            and not self._reconnect_task.done()
        ):
            self._reconnect_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reconnect_task
        self._reconnect_task = None

        await self._cancel_background_tasks()
        await self._close_socket()
        self._fail_pending_requests("Conexión cerrada")

        for _, (_, q) in list(self._streams.items()):
            q.put_nowait(None)

        await self._on_disconnected()

    async def wait_until_stable(self, timeout: float | None = None) -> bool:
        """Wait until the connection becomes stable again. Returns False on timeout."""
        if self.is_connection_stable:
            return True
        try:
            if timeout is None:
                await self._connection_event.wait()
            else:
                await asyncio.wait_for(self._connection_event.wait(), timeout=timeout)
            return self.is_connection_stable
        except asyncio.TimeoutError:
            return False

    async def force_reconnect(self, reason: str = "Forzada por monitor de salud") -> None:
        """Force a controlled drop of the current socket and trigger the reconnection manager."""
        if self._closing:
            return
        logger.warning("[%s] 🔄 Reconexión forzada: %s", self.__class__.__name__, reason)
        self._connection_event.clear()
        await self._close_socket()
        self._trigger_disconnect_handler()
    
    def _rotation_allowed(self) -> bool:
        """Subclasses decide whether rotating now is safe (TradingClient: only when flat)."""
        return True

    async def _rotation_loop(self) -> None:
        """Rotate the connection before the server closes it by TTL (~3600 s)."""
        cfg = self._reconnection_config
        if cfg.session_max_age <= 0:
            return
        target = cfg.session_max_age + random.uniform(-cfg.rotation_jitter, cfg.rotation_jitter)
        while not self._closing:
            await asyncio.sleep(5.0)
            if self._closing or not self.is_connected or self.is_reconnecting:
                continue
            age = time.monotonic() - self._connected_at
            if age >= target and self._rotation_allowed():
                self._planned_rotation = True
                logger.info(
                    "[%s] ♻️ Rotación programada de sesión (edad %.0fs, objetivo %.0fs).",
                    self.__class__.__name__, age, target,
                )
                await self.force_reconnect("rotación programada de sesión")
                return

    async def _watchdog_loop(self) -> None:
        """Detect zombie connections: open but silent for too long."""
        cfg = self._reconnection_config
        if cfg.zombie_timeout <= 0:
            return
        check_every = max(5.0, min(30.0, cfg.zombie_timeout / 3))
        while not self._closing:
            await asyncio.sleep(check_every)
            if self._closing or not self.is_connected or self.is_reconnecting:
                continue
            silent_for = time.monotonic() - self._last_msg_ts
            if silent_for > cfg.zombie_timeout:
                logger.warning(
                    "[%s] 🧟 Sin tráfico durante %.0fs (zombie_timeout=%.0fs). Forzando reconexión.",
                    self.__class__.__name__, silent_for, cfg.zombie_timeout,
                )
                await self.force_reconnect("conexión zombie detectada por watchdog")
                return
    async def __aenter__(self):
        """Enable usage as an async context manager (``async with``)."""
        await self.connect()
        return self

    async def __aexit__(self, *exc_info):
        """Ensure a clean disconnection when exiting the async context."""
        await self.disconnect()

    def _next_req_id(self) -> int:
        """Generate a unique, sequential request id, skipping the reserved floor."""
        self._req_counter += 1
        if self._req_id_floor is not None and self._req_counter == self._req_id_floor:
            self._req_counter += 1
        return self._req_counter

    async def send(self, payload: dict[str, Any]) -> None:
        """Send a raw JSON payload over the WebSocket. Triggers reconnection on failure."""
        if not self.is_connected or self._ws is None:
            raise DerivConnectionError("No conectado.")
        try:
            await self._ws.send(json.dumps(payload))
        except websockets.WebSocketException as exc:
            self._connection_event.clear()
            self._trigger_disconnect_handler()
            raise DerivConnectionError(f"Error enviando mensaje: {exc}") from exc

    async def request(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Send a request and await its response, with timeout and API-error mapping."""
        req_id = self._next_req_id()
        fut = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut

        try:
            await self.send({**payload, "req_id": req_id})
            resp = await asyncio.wait_for(fut, self.request_timeout)
        except asyncio.TimeoutError as exc:
            raise DerivConnectionError(f"Timeout en petición: {payload}") from exc
        finally:
            self._pending.pop(req_id, None)

        if "error" in resp:
            err = resp["error"]
            raise DerivAPIError(err.get("code"), err.get("message", ""))
        return resp

    def _trigger_disconnect_handler(self) -> None:
        """Schedule _handle_disconnect as an independent task to avoid self-cancellation."""
        if self._closing:
            return
        if self._reconnect_task is None or self._reconnect_task.done():
            self._reconnect_task = asyncio.create_task(
                self._handle_disconnect(),
                name=f"{self.__class__.__name__}-reconnect",
            )

    async def _recv_loop(self) -> None:
        """Main receive loop: reads server messages, resolves pending requests and routes streams."""
        try:
            while not self._closing:
                ws = self._ws
                if ws is None:
                    break
                try:
                    raw = await ws.recv()
                    self._last_msg_ts = time.monotonic()  # cualquier mensaje cuenta (incluido pong)
                    msg = json.loads(raw)
                except asyncio.CancelledError:
                    raise
                except websockets.ConnectionClosed as exc:
                    if not self._closing:
                        rcvd = exc.rcvd  # frame Close que envió el servidor (o None)
                        code = rcvd.code if rcvd else None
                        reason = rcvd.reason if rcvd else ""
                        self._graceful_close = code in (1000, 1001)
                        logger.warning(
                            "[%s] Conexión cerrada por el servidor (code=%s, reason=%r, edad=%.0fs).",
                            self.__class__.__name__,
                            code,
                            reason,
                            time.monotonic() - self._connected_at,
                        )
                        self._connection_event.clear()
                        self._trigger_disconnect_handler()
                    return
                except json.JSONDecodeError:
                    continue
                except Exception as exc:
                    if not self._closing:
                        logger.error(
                            "[%s] Error inesperado en _recv_loop: %s",
                            self.__class__.__name__,
                            exc,
                        )
                        self._connection_event.clear()
                        self._trigger_disconnect_handler()
                    return

                req_id = msg.get("req_id")
                if req_id is not None:
                    if self._req_id_floor is None:
                        self._req_id_floor = int(req_id)
                    fut = self._pending.get(req_id)
                    if fut and not fut.done():
                        fut.set_result(msg)

                await self._process_stream_message(msg)
        except asyncio.CancelledError:
            pass

    async def _ping_loop(self) -> None:
        """Send application-level pings to keep the Deriv session alive."""
        client_name = self.__class__.__name__
        logger.info(
            "✅ [%s] Bucle de ping iniciado. Intervalo: %s segundos.",
            client_name,
            self.ping_interval,
        )

        while not self._closing:
            try:
                await asyncio.sleep(self.ping_interval)

                if self._closing:
                    break

                ws = self._ws
                if ws is None or ws.state != State.OPEN:
                    if self.is_reconnecting:
                        logger.debug(
                            "[%s] Ping: socket caído pero la reconexión ya está en curso.",
                            client_name,
                        )
                    else:
                        logger.warning(
                            "⚠️ [%s] WebSocket no abierto en ping. Disparando reconexión.",
                            client_name,
                        )
                        self._connection_event.clear()
                        self._trigger_disconnect_handler()
                    break

                payload = {"ping": 1}
                logger.debug("📤 [%s] Enviando ping de aplicación: %s", client_name, payload)
                await asyncio.wait_for(ws.send(json.dumps(payload)), timeout=self.request_timeout)

            except asyncio.CancelledError:
                logger.info("🛑 [%s] Bucle de ping cancelado limpiamente.", client_name)
                break
            except (websockets.ConnectionClosed, asyncio.TimeoutError, OSError) as exc:
                logger.warning(
                    "⚠️ [%s] Fallo enviando ping (%s). Disparando reconexión.",
                    client_name,
                    exc,
                )
                if not self._closing:
                    self._connection_event.clear()
                    self._trigger_disconnect_handler()
                break
            except Exception as exc:
                logger.error(
                    "❌ [%s] Error inesperado en bucle de ping: %s",
                    client_name,
                    exc,
                )
                if not self._closing:
                    self._connection_event.clear()
                    self._trigger_disconnect_handler()
                break

    async def _reconnect(self) -> bool:
        """Retry the connection with a full cleanup of internal state."""
        try:
            self._fail_pending_requests("Reconectando...")
            await self._open_socket()
            await self._resubscribe_all()
            self._connection_event.set()
            return True
        except Exception as exc:
            logger.warning(
                "[%s] Fallo en intento de reconexión: %s",
                self.__class__.__name__,
                exc,
            )
            self._connection_event.clear()
            await self._cancel_background_tasks()
            await self._close_socket()
            return False

    async def _resubscribe_all(self) -> None:
        """Resubscribe all active streams after a reconnection."""
        for token, payload in list(self._active_subscriptions.items()):
            try:
                logger.debug(
                    "[%s] Resuscribiendo stream %s...",
                    self.__class__.__name__,
                    token,
                )
                await self.request({**payload, "subscribe": 1})
            except Exception as exc:
                logger.error(
                    "[%s] Error al resuscribir %s: %s",
                    self.__class__.__name__,
                    token,
                    exc,
                )
                raise

    async def _should_continue_retrying(self) -> bool:
        """Evaluate whether to keep retrying according to the configured strategy."""
        cfg = self._reconnection_config

        if cfg.mode == ReconnectionMode.STOP_ON_FATAL:
            return False

        if cfg.mode == ReconnectionMode.LIMITED_RETRY:
            return self._consecutive_failures < cfg.max_attempts

        if cfg.mode == ReconnectionMode.INFINITE_RETRY:
            return await self._invoke_event_callback(
                ReconnectionEvent.FATAL_FAILURE,
                self._consecutive_failures,
            )

        return False

    async def _handle_disconnect(self) -> None:
        """Reconnection state machine: backoff, retries, event callbacks and final shutdown."""
        if self._closing:
            for _, (_, q) in list(self._streams.items()):
                q.put_nowait(None)
            return

        async with self._reconnect_lock:
            if self.is_connection_stable:
                return

            self._connection_event.clear()
            logger.warning(
                "[%s] Conexión caída. Modo: %s | Fallos consecutivos: %d",
                self.__class__.__name__,
                self._reconnection_config.mode.name,
                self._consecutive_failures,
            )

            while not self._closing:
                planned = self._planned_rotation or self._graceful_close
                self._planned_rotation = False
                self._graceful_close = False

                if planned:
                    delay = 0.2
                    logger.info(
                        "[%s] ♻️ Reconexión planificada/graceful (sin backoff).",
                        self.__class__.__name__,
                    )
                else:
                    self._consecutive_failures += 1
                    delay = self._reconnection_config.calculate_backoff_delay(
                        self._consecutive_failures
                    )
                    logger.info(
                        "[%s] Intento de reconexión (fallo #%d) en %.1fs...",
                        self.__class__.__name__,
                        self._consecutive_failures,
                        delay,
                    )

                await asyncio.sleep(delay)

                if self._closing:
                    return

                if await self._reconnect():
                    needs_history_reload = (
                        self._consecutive_failures
                        >= self._reconnection_config.force_history_reload_after
                    )
                    self._consecutive_failures = 0

                    event = (
                        ReconnectionEvent.REQUIRES_HISTORY_RELOAD
                        if needs_history_reload
                        else ReconnectionEvent.HEALTH_CHECK_PASSED
                    )

                    logger.info(
                        "[%s] ✅ Reconexión exitosa. Evento: %s",
                        self.__class__.__name__,
                        event.name,
                    )
                    await self._invoke_event_callback(event, 0)
                    return

                should_continue = await self._should_continue_retrying()
                if not should_continue:
                    logger.critical(
                        "[%s] 💀 Deteniendo tras %d intentos.",
                        self.__class__.__name__,
                        self._consecutive_failures,
                    )
                    if self._reconnection_config.mode != ReconnectionMode.INFINITE_RETRY:
                        await self._invoke_event_callback(
                            ReconnectionEvent.FATAL_FAILURE,
                            self._consecutive_failures,
                        )
                    await self.disconnect()
                    return

    async def _process_stream_message(self, msg: dict[str, Any]) -> None:
        """Generic router: deliver the message to the registered queues."""
        msg_type = msg.get("msg_type")
        if msg_type:
            for _, (types, q) in list(self._streams.items()):
                if msg_type in types:
                    q.put_nowait(msg)

    async def _stream(self, payload: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        """Generic subscription generator backed by an async queue."""
        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        msg_type = next(iter(payload))

        response_type = C.REQUEST_TO_RESPONSE_TYPE.get(msg_type, msg_type)
        loop_msg_types = {msg_type, response_type}

        token = id(queue)
        self._streams[token] = (loop_msg_types, queue)
        self._active_subscriptions[token] = dict(payload)

        try:
            initial = await self.request({**payload, "subscribe": 1})
        except BaseException:
            self._streams.pop(token, None)
            self._active_subscriptions.pop(token, None)
            raise

        yield initial

        try:
            while True:
                item = await queue.get()
                if item is None:
                    break
                yield item
        finally:
            self._streams.pop(token, None)
            self._active_subscriptions.pop(token, None)

    async def _on_connected(self) -> None:
        """Hook for subclasses to run custom logic upon connection."""
        pass

    async def _on_disconnected(self) -> None:
        """Hook for subclasses to run cleanup logic upon disconnection."""
        pass
