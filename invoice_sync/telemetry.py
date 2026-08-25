from dataclasses import dataclass, field


@dataclass
class MetricsSink:
    """Collect in-memory counters so worker reliability transitions are observable and testable."""

    _counters: dict[str, int] = field(default_factory=dict)

    def incr(self, name: str, value: int = 1) -> None:
        """Increment one named counter so transitions can feed monitoring backends consistently."""
        self._counters[name] = self._counters.get(name, 0) + value

    def counter(self, name: str) -> int:
        """Read one counter value so tests and diagnostics can assert emitted telemetry."""
        return self._counters.get(name, 0)
