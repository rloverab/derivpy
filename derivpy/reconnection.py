"""
Reconnection & Resilience Module
================================

Centralizes all connection-failure handling for the Deriv WebSocket clients.
Provides:

1. ReconnectionMode: strategies for fatal-failure behavior
2. ReconnectionEvent: lifecycle events notified to the engine
3. ReconnectionConfig: granular configuration of the system
"""

from enum import Enum, auto
from typing import Callable, Awaitable
import random

from pydantic import BaseModel, Field


class ReconnectionMode(Enum):
    """Behavior strategy on fatal connection failures."""
    STOP_ON_FATAL = auto()       
    """Stop the engine (safe default)."""
    INFINITE_RETRY = auto()      
    """Retry forever (24/7)."""
    LIMITED_RETRY = auto()       
    """N attempts then stop (hybrid))."""


class ReconnectionEvent(Enum):
    """Lifecycle events the client notifies to the engine.

    Communication contract
    ======================

    The CLIENT emits events. The ENGINE handles them quickly and without
    blocking (recommended timeout: 5 seconds).

    RESPONSIBILITIES:
    - The client must NEVER wait indefinitely for the callback
    - The engine must NEVER raise exceptions back into the client
    - On timeout, default behavior is assumed
    """

    # Failure events
    FATAL_FAILURE = "fatal_failure"
    """Definitive failure after exhausting attempts. The engine decides whether to stop."""

    # Recovery events
    REQUIRES_HISTORY_RELOAD = "requires_history_reload"
    """Successful reconnection after N failures. Local buffer may be inconsistent."""
    
    HEALTH_CHECK_PASSED = "health_check_passed"
    """Simple successful reconnection. Streams restored normally."""
    
    EMERGENCY_CLEANUP = "emergency_cleanup"
    """The client requests a deep cleanup of local state."""
    
    CONNECTION_DEGRADED = "connection_degraded"
    """Connection unstable but operational. Monitor closely."""
    
    RATE_LIMITED = "rate_limited"
    """The broker is throttling. Increase backoff."""


class ReconnectionConfig(BaseModel):
    """Granular configuration for the reconnection system.

    Attributes:
        mode: behavior strategy on failures
        max_attempts: maximum attempts (LIMITED_RETRY only)
        base_delay: initial seconds between attempts
        max_delay: cap for the exponential backoff
        backoff_multiplier: exponential growth factor
        jitter: add randomness to avoid thundering herd
        force_history_reload_after: reload history after N consecutive failures
        zombie_timeout: seconds without traffic before a clean restart
        health_check_interval: watchdog frequency
        event_callback_timeout: maximum seconds for the engine callback
        session_max_age: rotate the connection at this age (s), before the
            server TTL (~3600 s). 0 disables rotation.
        rotation_jitter: randomness (+/- s) so MarketData and Trading do not
            rotate at the same time.
    """
    mode: ReconnectionMode = Field(default=ReconnectionMode.STOP_ON_FATAL, description="Estrategia de comportamiento ante fallos")
    max_attempts: int = Field(default=5, description="Máximo de intentos (solo para LIMITED_RETRY)")
    base_delay: float = Field(default=1.0, description="Segundos iniciales entre intentos")
    max_delay: float = Field(default=300.0, description="Techo del backoff exponencial")
    backoff_multiplier: float = Field(default=2.0, description="Factor de crecimiento exponencial")
    jitter: bool = Field(default=True, description="Añadir aleatoriedad para evitar thundering herd")
    force_history_reload_after: int = Field(default=3, description="Recargar histórico tras N fallos consecutivos")
    zombie_timeout: float = Field(default=300.0, description="Segundos sin ticks = reinicio limpio")
    health_check_interval: float = Field(default=30.0, description="Frecuencia del watchdog")
    event_callback_timeout: float = Field(default=5.0, description="Segundos máximos para el callback del motor")
    session_max_age: float = Field(
        default=3300.0,
        ge=0,
        description="Rotar la conexión a esta edad (s) antes del TTL del servidor (~3600 s). 0 = desactivado.",
    )
    rotation_jitter: float = Field(
        default=60.0,
        ge=0,
        description="Aleatoriedad (+/- s) para que MarketData y Trading no roten a la vez.",
    )
    
    def calculate_backoff_delay(self, attempt_number: int) -> float:
        """Compute the delay for a given attempt using exponential backoff (±25% jitter)."""
        delay = min(
            self.base_delay * (self.backoff_multiplier ** (attempt_number - 1)),
            self.max_delay
        )
        if self.jitter:
            # Jitter uniforme: +/- 25% para evitar sincronización
            delay *= random.uniform(0.75, 1.25)
        return delay


# Type alias for the event callback
EventCallback = Callable[[str, ReconnectionEvent, int], Awaitable[bool]]
"""Callback signature: (client_name, event, failure_count) -> should_continue"""