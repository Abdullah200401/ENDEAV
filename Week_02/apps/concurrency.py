
import asyncio

from collections.abc import Awaitable, Callable
from typing import TypeVar

from .errors import RetriesExhaustedError


T = TypeVar("T")


async def retry_async(
    operation: Callable[[], Awaitable[T]],
    max_attempts: int,
    base_delay: float,
    retryable_errors: tuple[type[Exception], ...],
) -> tuple[T, int]:
    """Retry an asynchronous operation with exponential backoff."""

    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")

    if base_delay < 0:
        raise ValueError("base_delay cannot be negative")

    for attempt in range(1, max_attempts + 1):

        try:
            result = await operation()
            return result, attempt

        except retryable_errors as error:

            if attempt == max_attempts:
                raise RetriesExhaustedError(
                    max_attempts
                ) from error

            delay = base_delay * (2 ** (attempt - 1))

            await asyncio.sleep(delay)

    raise RuntimeError("Unreachable retry state")
