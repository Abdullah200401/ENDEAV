
import asyncio

from .errors import (
    PermanentServiceError,
    TransientServiceError,
)


class SimulatedProfileClient:
    """Simulate an asynchronous external profile API."""

    def __init__(
        self,
        latency: float = 0.05,
        transient_failures: dict[str, int] | None = None,
        permanent_users: set[str] | None = None,
        slow_users: set[str] | None = None,
    ) -> None:
        self.latency = latency
        self.transient_failures = dict(transient_failures or {})
        self.permanent_users = set(permanent_users or set())
        self.slow_users = set(slow_users or set())

        self.total_calls = 0
        self.current_in_flight = 0
        self.peak_in_flight = 0

        self._closed = True
        self._lock = asyncio.Lock()

    async def __aenter__(self) -> "SimulatedProfileClient":
        """Open the client context."""
        self._closed = False
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object,
    ) -> None:
        """Close the client even when an exception occurs."""
        await self.close()

    async def close(self) -> None:
        """Close the client idempotently."""
        self._closed = True

    async def fetch_profile(
        self,
        username: str,
    ) -> dict[str, str]:
        """Fetch a simulated user profile."""

        if self._closed:
            raise RuntimeError("Profile client is closed")

        async with self._lock:
            self.total_calls += 1
            self.current_in_flight += 1

            self.peak_in_flight = max(
                self.peak_in_flight,
                self.current_in_flight,
            )

        try:
            if username in self.permanent_users:
                raise PermanentServiceError(
                    f"Permanent failure for {username}"
                )

            if self.transient_failures.get(username, 0) > 0:
                self.transient_failures[username] -= 1

                raise TransientServiceError(
                    f"Temporary failure for {username}"
                )

            delay = (
                self.latency * 10
                if username in self.slow_users
                else self.latency
            )

            await asyncio.sleep(delay)

            return {
                "source": "simulated_profile_api",
                "username": username,
                "description": f"Profile for {username}",
            }

        finally:
            async with self._lock:
                self.current_in_flight -= 1
