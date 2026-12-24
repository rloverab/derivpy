# tests/test_client_coordination.py
from unittest.mock import MagicMock

import pytest
from websockets import State
from derivpy.market_data import MarketDataClient
from derivpy.trading import TradingClient
from derivpy.reconnection import ReconnectionConfig, ReconnectionMode

class TestClientCoordination:
    """Validates coordination between MarketDataClient and TradingClient."""

    @pytest.mark.asyncio
    async def test_both_clients_accept_reconnection_config(self):
        """Both clients accept and store the reconnection configuration."""
        config = ReconnectionConfig(
            mode=ReconnectionMode.INFINITE_RETRY,
            max_delay=120.0,
            zombie_timeout=180.0
        )

        # MarketDataClient
        md_client = MarketDataClient(reconnection_config=config)
        assert md_client._reconnection_config.mode == ReconnectionMode.INFINITE_RETRY
        assert md_client._reconnection_config.max_delay == 120.0

        # TradingClient
        trading_client = TradingClient(
            account_id="test123",
            token="test_token",
            app_id="test_app",
            reconnection_config=config
        )
        assert trading_client._reconnection_config.mode == ReconnectionMode.INFINITE_RETRY
        assert trading_client._reconnection_config.max_delay == 120.0

    @pytest.mark.asyncio
    async def test_is_connection_stable_property(self):
        """is_connection_stable reflects BOTH the event and the socket state."""
        client = MarketDataClient()

        # 1. Initially unstable
        assert client.is_connection_stable is False
        assert client._connection_event.is_set() is False
        assert client.is_connected is False

        # 2. Simulate an open WebSocket (mock)
        mock_ws = MagicMock()
        mock_ws.state = State.OPEN
        client._ws = mock_ws

        # 3. Simulate a successful connection (set the event)
        client._connection_event.set()

        # 4. Now both conditions hold
        assert client.is_connected is True
        assert client.is_connection_stable is True