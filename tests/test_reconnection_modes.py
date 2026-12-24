# tests/test_reconnection_modes.py
import pytest
import asyncio
from unittest.mock import AsyncMock, patch
from derivpy._base_client import BaseDerivWSClient
from derivpy.reconnection import ReconnectionMode, ReconnectionConfig

class TestReconnectionModes:
    """Validates the behavior of the three reconnection modes."""

    @pytest.fixture
    def mock_websocket(self):
        """WebSocket mock that simulates failures."""
        ws = AsyncMock()
        ws.recv = AsyncMock(side_effect=Exception("Connection closed"))
        return ws

    @pytest.mark.asyncio
    async def test_stop_on_fatal_mode(self, mock_websocket):
        """STOP_ON_FATAL stops after the first failure."""
        config = ReconnectionConfig(
            mode=ReconnectionMode.STOP_ON_FATAL,
            max_attempts=5  # Should not matter
        )

        client = BaseDerivWSClient("wss://test.com", reconnection_config=config)

        # Mock connect so it always fails
        with patch.object(client, 'connect', side_effect=Exception("Connection failed")):
            # Must return False immediately
            should_continue = await client._should_continue_retrying()
            assert should_continue is False

    @pytest.mark.asyncio
    async def test_limited_retry_mode_respects_max_attempts(self):
        """LIMITED_RETRY honors max_attempts."""
        config = ReconnectionConfig(
            mode=ReconnectionMode.LIMITED_RETRY,
            max_attempts=3
        )

        client = BaseDerivWSClient("wss://test.com", reconnection_config=config)

        # Simulate consecutive failures
        client._consecutive_failures = 1
        assert await client._should_continue_retrying() is True

        client._consecutive_failures = 2
        assert await client._should_continue_retrying() is True

        client._consecutive_failures = 3
        assert await client._should_continue_retrying() is False  # Limit reached

        client._consecutive_failures = 4
        assert await client._should_continue_retrying() is False

    @pytest.mark.asyncio
    async def test_infinite_retry_mode_uses_callback(self):
        """INFINITE_RETRY consults the callback."""
        config = ReconnectionConfig(mode=ReconnectionMode.INFINITE_RETRY)
        client = BaseDerivWSClient("wss://test.com", reconnection_config=config)

        # Callback that decides to continue
        async def continue_callback(*args):
            return True

        client.set_event_callback(continue_callback)
        client._consecutive_failures = 100  # Large number

        assert await client._should_continue_retrying() is True

        # Callback that decides to stop
        async def stop_callback(*args):
            return False

        client.set_event_callback(stop_callback)
        assert await client._should_continue_retrying() is False