
import asyncio
import logging
import time

from contextlib import aclosing

from .clients import SimulatedProfileClient
from .errors import UserNotFoundError
from .models import OnboardingConfig, OnboardingStatus
from .repositories import InMemoryAsyncUserRepository
from .services import UserService


logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s: %(name)s: %(message)s",
)


async def run_demo() -> None:
    """Run the complete onboarding demonstration."""

    config = OnboardingConfig(
        max_concurrency=5,
        per_item_timeout=0.2,
        max_attempts=3,
        base_delay=0.02,
    )

    repository = InMemoryAsyncUserRepository(
        latency=0.01
    )

    async with SimulatedProfileClient(
        latency=0.03,
        transient_failures={"bilal": 1},
        permanent_users={"danial"},
        slow_users={"farhan"},
    ) as client:

        service = UserService(
            repository,
            client,
            config,
        )

        # ------------------------------------------------
        # 1. SUCCESSFUL BATCH
        # ------------------------------------------------

        print("\n========== SUCCESSFUL BATCH ==========")

        users = [
            {"username": "abdullah", "age": 22},
            {"username": "ali", "age": 23},
            {"username": "hassan", "age": 24},
        ]

        outcomes = await service.onboard_many(users)

        for outcome in outcomes:
            print(outcome)

        # ------------------------------------------------
        # 2. INVALID RECORDS
        # ------------------------------------------------

        print("\n========== INVALID RECORDS ==========")

        invalid_users: list[dict[str, object]] = [
            {"username": "ab", "age": 22},
            {"username": "fatima", "age": 15},
            {"username": "ahmed", "age": "twenty"},
        ]

        outcomes = await service.onboard_many(
            invalid_users
        )

        for outcome in outcomes:
            print(outcome)

        # ------------------------------------------------
        # 3. SEQUENTIAL DUPLICATE
        # ------------------------------------------------

        print("\n========== SEQUENTIAL DUPLICATE ==========")

        duplicate = await service.onboard_many(
            [{"username": "abdullah", "age": 22}]
        )

        print(duplicate[0])

        # ------------------------------------------------
        # 4. CONCURRENT DUPLICATES
        # ------------------------------------------------

        print("\n========== CONCURRENT DUPLICATES ==========")

        concurrent_duplicates = [
            {"username": "sameuser", "age": 22}
            for _ in range(10)
        ]

        outcomes = await service.onboard_many(
            concurrent_duplicates
        )

        created = sum(
            outcome.status == OnboardingStatus.CREATED
            for outcome in outcomes
        )

        rejected = sum(
            outcome.status == OnboardingStatus.REJECTED_DUPLICATE
            for outcome in outcomes
        )

        print(f"Created: {created}")
        print(f"Rejected as duplicate: {rejected}")

        # ------------------------------------------------
        # 5. TRANSIENT FAILURE
        # ------------------------------------------------

        print("\n========== TRANSIENT FAILURE ==========")

        outcomes = await service.onboard_many(
            [{"username": "bilal", "age": 25}]
        )

        for outcome in outcomes:
            print(outcome)

        # ------------------------------------------------
        # 6. PERMANENT FAILURE
        # ------------------------------------------------

        print("\n========== PERMANENT FAILURE ==========")

        outcomes = await service.onboard_many(
            [{"username": "daniel", "age": 26}]
        )

        for outcome in outcomes:
            print(outcome)

        # ------------------------------------------------
        # 7. TIMEOUT
        # ------------------------------------------------

        print("\n========== TIMEOUT ==========")

        outcomes = await service.onboard_many(
            [{"username": "farhan", "age": 27}]
        )

        for outcome in outcomes:
            print(outcome)

        # ------------------------------------------------
        # 8. REPEATED DEACTIVATION
        # ------------------------------------------------

        print("\n========== REPEATED DEACTIVATION ==========")

        first_user = await service.get(1)

        print("Before:", first_user.active)

        await service.deactivate(1)
        await service.deactivate(1)

        updated_user = await service.get(1)

        print("After:", updated_user.active)

        # ------------------------------------------------
        # 9. UNKNOWN USER ID
        # ------------------------------------------------

        print("\n========== UNKNOWN USER ID ==========")

        try:
            await service.get(9999)

        except UserNotFoundError as error:
            print(f"Expected error: {error}")

        # ------------------------------------------------
        # 10. STREAMING ACTIVE USERS
        # ------------------------------------------------

        print("\n========== STREAM ACTIVE USERS ==========")

        async with aclosing(
            service.stream_active_users(batch_size=2)
        ) as stream:

            async for batch in stream:
                print("Batch:", [user.username for user in batch])

                # Demonstrate early termination.
                break

        print("Stream closed successfully.")

        print(
            "Client total calls:",
            client.total_calls,
        )

        print(
            "Client peak in-flight:",
            client.peak_in_flight,
        )


async def benchmark_concurrency(
    max_concurrency: int,
) -> float:
    """Measure onboarding with a particular concurrency setting."""

    config = OnboardingConfig(
        max_concurrency=max_concurrency,
        per_item_timeout=2.0,
        max_attempts=1,
        base_delay=0,
    )

    repository = InMemoryAsyncUserRepository(
        latency=0.03
    )

    async with SimulatedProfileClient(
        latency=0.03
    ) as client:

        service = UserService(
            repository,
            client,
            config,
        )

        records = [
            {
                "username": f"benchmark_user_{i}",
                "age": 22,
            }
            for i in range(10)
        ]

        start = time.perf_counter()

        outcomes = await service.onboard_many(records)

        elapsed = time.perf_counter() - start

        created = sum(
            outcome.status == OnboardingStatus.CREATED
            for outcome in outcomes
        )

        assert created == 10

        print(
            f"Concurrency {max_concurrency}: "
            f"{elapsed:.4f} seconds"
        )

        return elapsed


async def demonstrate_cancellation() -> None:
    """Demonstrate cancellation and cleanup of a whole batch."""

    print("\n========== BATCH CANCELLATION ==========")

    config = OnboardingConfig(
        max_concurrency=3,
        per_item_timeout=5.0,
        max_attempts=1,
        base_delay=0,
    )

    repository = InMemoryAsyncUserRepository()

    async with SimulatedProfileClient(
        latency=2.0
    ) as client:

        service = UserService(
            repository,
            client,
            config,
        )

        records = [
            {"username": f"cancel_user_{i}", "age": 22}
            for i in range(10)
        ]

        try:
            async with asyncio.timeout(0.1):
                await service.onboard_many(records)

        except TimeoutError:
            print("Entire onboarding batch cancelled.")

        print("Client in-flight:", client.current_in_flight)

        assert client.current_in_flight == 0

        print("All client operations cleaned up.")


async def main() -> None:
    """Execute all demonstrations."""

    await run_demo()
    await demonstrate_cancellation()

    print("\n========== CONCURRENCY BENCHMARK ==========")

    sequential_time = await benchmark_concurrency(1)
    concurrent_time = await benchmark_concurrency(5)

    print(
        f"Speedup: {sequential_time / concurrent_time:.2f}x"
    )


if __name__ == "__main__":
    asyncio.run(main())
