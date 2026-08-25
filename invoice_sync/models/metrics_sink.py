from pydantic import BaseModel, Field


class MetricsSink(BaseModel):
    """Collect in-memory counters so worker reliability transitions are observable and testable."""

    counters: dict[str, int] = Field(default_factory=dict)

    def incr(self, name: str, value: int = 1) -> None:
        """Increment one named counter so transitions can feed monitoring backends consistently."""
        self.counters[name] = self.counters.get(name, 0) + value

    def counter(self, name: str) -> int:
        """Read one counter value so tests and diagnostics can assert emitted telemetry."""
        return self.counters.get(name, 0)
