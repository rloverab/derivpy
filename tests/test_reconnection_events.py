# tests/test_reconnection_events.py
import pytest
from derivpy.reconnection import ReconnectionEvent

class TestReconnectionEvents:
    """Validates that every event in the Enum is correctly defined."""

    def test_all_events_defined(self):
        """All expected events exist."""
        expected_events = {
            'FATAL_FAILURE',
            'REQUIRES_HISTORY_RELOAD',
            'HEALTH_CHECK_PASSED',
            'EMERGENCY_CLEANUP',
            'CONNECTION_DEGRADED',
            'RATE_LIMITED',
        }

        actual_events = {event.name for event in ReconnectionEvent}
        assert actual_events == expected_events

    def test_events_have_string_values(self):
        """Values are strings, suitable for serialization."""
        for event in ReconnectionEvent:
            assert isinstance(event.value, str)
            assert event.value == event.value.lower().replace('_', '_')

    def test_event_exhaustiveness_in_callback(self):
        """
        Validates that an event handler covers every case.
        This prevents bugs when new events are added to the Enum.
        """
        def event_handler(event: ReconnectionEvent) -> str:
            """Handler that must cover every event."""
            if event == ReconnectionEvent.FATAL_FAILURE:
                return "fatal"
            elif event == ReconnectionEvent.REQUIRES_HISTORY_RELOAD:
                return "reload"
            elif event == ReconnectionEvent.HEALTH_CHECK_PASSED:
                return "ok"
            elif event == ReconnectionEvent.EMERGENCY_CLEANUP:
                return "cleanup"
            elif event == ReconnectionEvent.CONNECTION_DEGRADED:
                return "degraded"
            elif event == ReconnectionEvent.RATE_LIMITED:
                return "throttled"
            else:
                # If we get here, an event is not being handled
                raise AssertionError(f"Unhandled event: {event}")

        # Must process every event without errors
        for event in ReconnectionEvent:
            result = event_handler(event)
            assert isinstance(result, str)