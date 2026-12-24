# tests/test_base_client_callback.py
import pytest
import asyncio
from derivpy._base_client import BaseDerivWSClient
from derivpy.reconnection import ReconnectionEvent, ReconnectionConfig

class TestInvokeEventCallback:
    """Validates callback robustness: timeout and error handling."""

    @pytest.fixture
    def client(self):
        """Create a test client."""
        config = ReconnectionConfig(event_callback_timeout=2.0)
        client = BaseDerivWSClient("wss://test.com", reconnection_config=config)
        return client

    @pytest.mark.asyncio
    async def test_callback_timeout_protection(self, client):
        """The callback never blocks beyond the timeout."""
        async def slow_callback(*args):
            await asyncio.sleep(10)  # Far longer than the timeout
            return True

        client.set_event_callback(slow_callback, timeout=1.0)

        start = asyncio.get_event_loop().time()
        result = await client._invoke_event_callback(
            ReconnectionEvent.FATAL_FAILURE,
            1
        )
        elapsed = asyncio.get_event_loop().time() - start

        # Must return False (safe fallback) in ~1 second, not 10
        assert elapsed < 2.0
        assert result is False  # Fallback for FATAL_FAILURE

    @pytest.mark.asyncio
    async def test_callback_exception_handling(self, client):
        """Exceptions inside the callback never propagate."""
        async def failing_callback(*args):
            raise RuntimeError("Unexpected callback error")

        client.set_event_callback(failing_callback, timeout=1.0)

        # Must not raise
        result = await client._invoke_event_callback(
            ReconnectionEvent.HEALTH_CHECK_PASSED,
            0
        )

        # Safe fallback: True for non-fatal events
        assert result is True

    @pytest.mark.asyncio
    async def test_callback_returns_correct_value(self, client):
        """The callback's return value is honored."""
        async def custom_callback(client_name, event, failure_count):
            if event == ReconnectionEvent.RATE_LIMITED:
                return False  # Do not continue
            return True  # Continue

        client.set_event_callback(custom_callback, timeout=1.0)

        # Must return False for RATE_LIMITED
        result1 = await client._invoke_event_callback(
            ReconnectionEvent.RATE_LIMITED,
            5
        )
        assert result1 is False

        # Must return True for other events
        result2 = await client._invoke_event_callback(
            ReconnectionEvent.HEALTH_CHECK_PASSED,
            0
        )
        assert result2 is True

    @pytest.mark.asyncio
    async def test_callback_receives_correct_arguments(self, client):
        """The callback receives the correct arguments."""
        received_args = []

        async def tracking_callback(client_name, event, failure_count):
            received_args.append((client_name, event, failure_count))
            return True

        client.set_event_callback(tracking_callback, timeout=1.0)

        await client._invoke_event_callback(
            ReconnectionEvent.REQUIRES_HISTORY_RELOAD,
            3
        )

        assert len(received_args) == 1
        client_name, event, failure_count = received_args[0]

        assert client_name == "BaseDerivWSClient"
        assert event == ReconnectionEvent.REQUIRES_HISTORY_RELOAD
        assert failure_count == 3

    @pytest.mark.asyncio
    async def test_no_callback_uses_default_behavior(self, client):
        """Default behavior when no callback is registered."""
        # No callback registered
        assert client._event_callback is None

        # FATAL_FAILURE must return False (stop)
        result1 = await client._invoke_event_callback(
            ReconnectionEvent.FATAL_FAILURE,
            1
        )
        assert result1 is False

        # Other events must return True (continue)
        result2 = await client._invoke_event_callback(
            ReconnectionEvent.HEALTH_CHECK_PASSED,
            0
        )
        assert result2 is True