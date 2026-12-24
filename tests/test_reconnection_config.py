# tests/test_reconnection_config.py
import pytest
from derivpy.reconnection import ReconnectionConfig, ReconnectionMode

class TestReconnectionConfig:
    """Validates configuration defaults and backoff calculations."""

    def test_default_values(self):
        """Default values are sensible."""
        config = ReconnectionConfig()

        assert config.mode == ReconnectionMode.STOP_ON_FATAL
        assert config.max_attempts == 5
        assert config.base_delay == 1.0
        assert config.max_delay == 300.0
        assert config.backoff_multiplier == 2.0
        assert config.jitter is True

    def test_calculate_backoff_delay_exponential(self):
        """Backoff grows exponentially."""
        config = ReconnectionConfig(
            base_delay=1.0,
            max_delay=60.0,
            backoff_multiplier=2.0,
            jitter=False  # Disable jitter for deterministic tests
        )

        # Attempt 1: 1.0 * 2^0 = 1.0
        assert config.calculate_backoff_delay(1) == 1.0

        # Attempt 2: 1.0 * 2^1 = 2.0
        assert config.calculate_backoff_delay(2) == 2.0

        # Attempt 3: 1.0 * 2^2 = 4.0
        assert config.calculate_backoff_delay(3) == 4.0

        # Attempt 7: 1.0 * 2^6 = 64.0, capped at max_delay=60.0
        assert config.calculate_backoff_delay(7) == 60.0

    def test_calculate_backoff_delay_with_jitter(self):
        """Jitter adds controlled randomness."""
        config = ReconnectionConfig(
            base_delay=10.0,
            jitter=True
        )

        # Run many times to verify the range
        delays = [config.calculate_backoff_delay(1) for _ in range(100)]

        # With ±25% jitter the range must be 7.5 to 12.5
        assert all(7.5 <= d <= 12.5 for d in delays)

        # There must be variation (not all equal)
        assert len(set(delays)) > 1

    def test_calculate_backoff_delay_respects_max(self):
        """The delay never exceeds max_delay."""
        config = ReconnectionConfig(
            base_delay=1.0,
            max_delay=10.0,
            backoff_multiplier=10.0,
            jitter=False
        )

        # Attempt 5: 1.0 * 10^4 = 10000, capped at 10.0
        assert config.calculate_backoff_delay(5) == 10.0