
import asyncio
import time


# ============================================================
# CUSTOM EXCEPTION
# ============================================================

class DuplicateNameError(Exception):
    """Raised when a username is already registered."""


# ============================================================
# UNSAFE REGISTRY
# ============================================================

class UnsafeRegistry:
    """A registry that allows race conditions."""

    def __init__(self) -> None:
        self.users: set[str] = set()

    async def register(self, name: str) -> None:
        """Register a username without protecting shared state."""

        normalized_name = name.strip().casefold()

        # Step 1: Check whether username exists.
        if normalized_name in self.users:
            raise DuplicateNameError(
                f"{normalized_name} already exists"
            )

        # Step 2: Simulate an asynchronous database write.
        # Other registrations can run during this await.
        await asyncio.sleep(0.01)

        # Step 3: Add username.
        self.users.add(normalized_name)


# ============================================================
# SAFE REGISTRY
# ============================================================

class SafeRegistry:
    """A registry that prevents race conditions using a lock."""

    def __init__(self) -> None:
        self.users: set[str] = set()
        self.lock = asyncio.Lock()

    async def register(self, name: str) -> None:
        """Register a username safely."""

        normalized_name = name.strip().casefold()

        # Protect the entire check-and-write operation.
        async with self.lock:

            # Step 1: Check whether username exists.
            if normalized_name in self.users:
                raise DuplicateNameError(
                    f"{normalized_name} already exists"
                )

            # Step 2: Simulate an asynchronous database write.
            await asyncio.sleep(0.01)

            # Step 3: Add username.
            self.users.add(normalized_name)


# ============================================================
# REGISTRATION HELPERS
# ============================================================

async def attempt_registration(
    registry: UnsafeRegistry | SafeRegistry,
    name: str
) -> str:
    """Attempt registration and return its outcome."""

    try:
        await registry.register(name)
        return "success"

    except DuplicateNameError:
        return "duplicate"


async def run_same_name_test(
    registry: UnsafeRegistry | SafeRegistry,
    number_of_users: int
) -> tuple[int, int]:
    """Run concurrent registrations using the same username."""

    outcomes = await asyncio.gather(
        *[
            attempt_registration(registry, "Abdullah")
            for _ in range(number_of_users)
        ]
    )

    succeeded = outcomes.count("success")
    duplicates = outcomes.count("duplicate")

    return succeeded, duplicates


# ============================================================
# PERFORMANCE BENCHMARK
# ============================================================

async def benchmark(
    registry: UnsafeRegistry | SafeRegistry,
    number_of_users: int
) -> float:
    """Measure registration time for different usernames."""

    start_time = time.perf_counter()

    await asyncio.gather(
        *[
            attempt_registration(registry, f"user_{i}")
            for i in range(number_of_users)
        ]
    )

    elapsed = time.perf_counter() - start_time

    return elapsed


# ============================================================
# MAIN
# ============================================================

async def main() -> None:
    """Run unsafe, safe and performance experiments."""

    number_of_users = 50

    # --------------------------------------------------------
    # TEST 1: UNSAFE REGISTRY
    # --------------------------------------------------------

    print("\n========== UNSAFE REGISTRY ==========")

    unsafe_registry = UnsafeRegistry()

    unsafe_success, unsafe_duplicates = await run_same_name_test(
        unsafe_registry,
        number_of_users
    )

    print(f"Total registrations: {number_of_users}")
    print(f"Successful registrations: {unsafe_success}")
    print(f"Duplicate failures: {unsafe_duplicates}")
    print(f"Stored usernames: {len(unsafe_registry.users)}")

    # --------------------------------------------------------
    # TEST 2: SAFE REGISTRY
    # --------------------------------------------------------

    print("\n========== SAFE REGISTRY ==========")

    safe_registry = SafeRegistry()

    safe_success, safe_duplicates = await run_same_name_test(
        safe_registry,
        number_of_users
    )

    print(f"Total registrations: {number_of_users}")
    print(f"Successful registrations: {safe_success}")
    print(f"Duplicate failures: {safe_duplicates}")
    print(f"Stored usernames: {len(safe_registry.users)}")

    # --------------------------------------------------------
    # TEST 3: PERFORMANCE COMPARISON
    # --------------------------------------------------------

    print("\n========== PERFORMANCE COMPARISON ==========")

    unsafe_benchmark = UnsafeRegistry()
    safe_benchmark = SafeRegistry()

    unsafe_time = await benchmark(
        unsafe_benchmark,
        number_of_users
    )

    safe_time = await benchmark(
        safe_benchmark,
        number_of_users
    )

    print(f"Different usernames: {number_of_users}")
    print(f"Unsafe registry: {unsafe_time:.4f} seconds")
    print(f"Safe registry:   {safe_time:.4f} seconds")

    print(
        f"Safe/Unsafe time ratio: "
        f"{safe_time / unsafe_time:.2f}x"
    )

    # --------------------------------------------------------
    # VALIDATION
    # --------------------------------------------------------

    assert unsafe_success > 1, (
        "Unsafe registry did not demonstrate the race condition"
    )

    assert safe_success == 1, (
        "Safe registry should allow exactly one registration"
    )

    assert safe_duplicates == 49

    assert len(safe_registry.users) == 1

    print("\nAll race condition checks passed.")


if __name__ == "__main__":
    asyncio.run(main())
    