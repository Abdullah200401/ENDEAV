import asyncio
from contextlib import aclosing

import pytest
from pydantic import ValidationError

from apps.clients import SimulatedProfileClient
from apps.concurrency import retry_async
from apps.errors import UserNotFoundError
from apps.models import OnboardingConfig, OnboardingStatus, User
from apps.repositories import InMemoryAsyncUserRepository
from apps.services import UserService


class OrderedGateClient(SimulatedProfileClient):
    """Force the first record to finish after later records."""

    def __init__(self, expected_fast_users: int) -> None:
        super().__init__(latency=0.0)
        self.expected_fast_users = expected_fast_users
        self.fast_completed = 0
        self.all_fast_done = asyncio.Event()
        self.completion_order: list[str] = []

    async def fetch_profile(self, username: str) -> dict[str, str]:
        if username == "first_slow":
            async with asyncio.timeout(1.0):
                await self.all_fast_done.wait()
            profile = await super().fetch_profile(username)
            self.completion_order.append(username)
            return profile

        profile = await super().fetch_profile(username)
        self.completion_order.append(username)
        async with self._lock:
            self.fast_completed += 1
            if self.fast_completed >= self.expected_fast_users:
                self.all_fast_done.set()
        return profile


class ConcurrencyBarrierClient(SimulatedProfileClient):
    """Hold initial requests until target concurrency is reached."""

    def __init__(self, target_concurrency: int) -> None:
        super().__init__(latency=0.0)
        self.target_concurrency = target_concurrency
        self.barrier_reached = asyncio.Event()

    async def fetch_profile(self, username: str) -> dict[str, str]:
        if self._closed:
            raise RuntimeError("Profile client is closed")

        async with self._lock:
            self.total_calls += 1
            self.current_in_flight += 1
            self.peak_in_flight = max(
                self.peak_in_flight,
                self.current_in_flight,
            )
            if self.current_in_flight >= self.target_concurrency:
                self.barrier_reached.set()

        try:
            async with asyncio.timeout(1.0):
                await self.barrier_reached.wait()
            return {
                "source": "simulated_profile_api",
                "username": username,
                "description": f"Profile for {username}",
            }
        finally:
            async with self._lock:
                self.current_in_flight -= 1


class SlowGateClient(SimulatedProfileClient):
    """Block a designated slow user indefinitely until timeout/cancellation."""

    def __init__(self, slow_username: str) -> None:
        super().__init__(latency=0.0)
        self.slow_username = slow_username
        self.never_set = asyncio.Event()

    async def fetch_profile(self, username: str) -> dict[str, str]:
        if username != self.slow_username:
            return await super().fetch_profile(username)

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
            await self.never_set.wait()
            return {}
        finally:
            async with self._lock:
                self.current_in_flight -= 1


class CancellableGateClient(SimulatedProfileClient):
    """Signal once a threshold of calls are in-flight, then wait for cancellation."""

    def __init__(self, signal_at_in_flight: int) -> None:
        super().__init__(latency=0.0)
        self.signal_at_in_flight = signal_at_in_flight
        self.in_flight_ready = asyncio.Event()
        self.never_set = asyncio.Event()
        self.cancelled_calls = 0

    async def fetch_profile(self, username: str) -> dict[str, str]:
        if self._closed:
            raise RuntimeError("Profile client is closed")

        async with self._lock:
            self.total_calls += 1
            self.current_in_flight += 1
            self.peak_in_flight = max(
                self.peak_in_flight,
                self.current_in_flight,
            )
            if self.current_in_flight >= self.signal_at_in_flight:
                self.in_flight_ready.set()

        try:
            await self.never_set.wait()
            return {}
        except asyncio.CancelledError:
            self.cancelled_calls += 1
            raise
        finally:
            async with self._lock:
                self.current_in_flight -= 1


def make_config(
    *,
    max_concurrency: int = 4,
    per_item_timeout: float = 1.0,
    max_attempts: int = 3,
    base_delay: float = 0.0,
) -> OnboardingConfig:
    """Create a fast, deterministic test configuration."""
    return OnboardingConfig(
        max_concurrency=max_concurrency,
        per_item_timeout=per_item_timeout,
        max_attempts=max_attempts,
        base_delay=base_delay,
    )


async def test_single_onboarding_success() -> None:
    """Valid input is normalized, enriched, stored, and returned as CREATED."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config()

    async with SimulatedProfileClient(latency=0.0) as client:
        service = UserService(repository, client, config)
        outcome = await service.onboard_one(
            {"username": "  Alice  ", "age": 25},
            index=0,
        )

        assert outcome.input_index == 0
        assert outcome.status == OnboardingStatus.CREATED
        assert outcome.user_id == 1
        assert outcome.error_message is None
        assert outcome.attempts_used == 1

        stored = await service.get(1)
        assert stored.username == "alice"
        assert stored.age == 25
        assert stored.active is True
        assert stored.profile == {
            "source": "simulated_profile_api",
            "username": "alice",
            "description": "Profile for alice",
        }


async def test_sequential_duplicates_after_normalization_including_inactive() -> None:
    """Normalized duplicates are rejected even after the original user is deactivated."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config()

    async with SimulatedProfileClient(latency=0.0) as client:
        service = UserService(repository, client, config)

        first = await service.onboard_one({"username": "Alice", "age": 25}, 0)
        assert first.status == OnboardingStatus.CREATED
        assert first.user_id == 1

        second = await service.onboard_one({"username": "  alice  ", "age": 30}, 1)
        assert second.status == OnboardingStatus.REJECTED_DUPLICATE
        assert second.user_id is None
        assert second.attempts_used == 0

        await service.deactivate(1)

        third = await service.onboard_one({"username": "ALICE", "age": 28}, 2)
        assert third.status == OnboardingStatus.REJECTED_DUPLICATE
        assert third.user_id is None
        assert client.total_calls == 1


async def test_concurrent_duplicates_produce_exactly_one_created() -> None:
    """Twenty concurrent duplicate registrations create exactly one user."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(max_concurrency=5)
    variants = [
        "sameuser",
        "  SameUser ",
        "SAMEUSER",
        "\tsameuser\n",
    ]
    records: list[dict[str, object]] = [
        {"username": variants[i % len(variants)], "age": 20 + (i % 10)}
        for i in range(20)
    ]

    async with SimulatedProfileClient(latency=0.0) as client:
        service = UserService(repository, client, config)
        outcomes = await service.onboard_many(records)

        assert len(outcomes) == 20
        created = [o for o in outcomes if o.status == OnboardingStatus.CREATED]
        duplicates = [
            o for o in outcomes if o.status == OnboardingStatus.REJECTED_DUPLICATE
        ]
        assert len(created) == 1
        assert len(duplicates) == 19
        assert len(await service.list_active()) == 1


@pytest.mark.parametrize(
    "raw_record",
    [
        {"username": "ab", "age": 25},
        {"username": "a" * 31, "age": 25},
        {"username": "valid_user", "age": 17},
        {"username": "valid_user", "age": 121},
        {"username": "valid_user", "age": "25"},
        {"username": "valid_user", "age": True},
        {"username": "valid_user"},
    ],
)
async def test_invalid_input_produces_rejected_invalid(
    raw_record: dict[str, object],
) -> None:
    """Invalid input fails validation with REJECTED_INVALID and never calls client."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config()

    async with SimulatedProfileClient(latency=0.0) as client:
        service = UserService(repository, client, config)
        outcome = await service.onboard_one(raw_record, index=3)

        assert outcome.input_index == 3
        assert outcome.status == OnboardingStatus.REJECTED_INVALID
        assert outcome.user_id is None
        assert outcome.error_message is not None
        assert outcome.attempts_used == 0
        assert client.total_calls == 0


async def test_outcomes_returned_in_input_order_when_earlier_record_slower() -> None:
    """onboard_many preserves input order even when index 0 finishes last."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(max_concurrency=4)
    records: list[dict[str, object]] = [
        {"username": "first_slow", "age": 22},
        {"username": "second_fast", "age": 23},
        {"username": "third_fast", "age": 24},
        {"username": "fourth_fast", "age": 25},
    ]

    client = OrderedGateClient(expected_fast_users=3)
    async with client:
        service = UserService(repository, client, config)
        outcomes = await service.onboard_many(records)

        assert [o.input_index for o in outcomes] == [0, 1, 2, 3]
        assert all(o.status == OnboardingStatus.CREATED for o in outcomes)
        assert client.completion_order[-1] == "first_slow"


async def test_peak_concurrency_bounded_and_greater_than_one() -> None:
    """Peak concurrency deterministically reaches > 1 and never exceeds max_concurrency."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(max_concurrency=3)
    records: list[dict[str, object]] = [
        {"username": f"user_{i}", "age": 22}
        for i in range(6)
    ]

    async with ConcurrencyBarrierClient(target_concurrency=3) as client:
        service = UserService(repository, client, config)
        outcomes = await service.onboard_many(records)

        assert all(o.status == OnboardingStatus.CREATED for o in outcomes)
        assert client.peak_in_flight > 1
        assert client.peak_in_flight <= config.max_concurrency
        assert client.peak_in_flight == 3
        assert client.current_in_flight == 0


async def test_transient_failure_retried_and_succeeds() -> None:
    """Transient errors are retried and record the exact attempt count on success."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(max_attempts=3, base_delay=0.0)

    async with SimulatedProfileClient(
        latency=0.0,
        transient_failures={"flaky": 2},
    ) as client:
        service = UserService(repository, client, config)
        outcome = await service.onboard_one({"username": "flaky", "age": 25}, 0)

        assert outcome.status == OnboardingStatus.CREATED
        assert outcome.user_id == 1
        assert outcome.attempts_used == 3
        assert client.total_calls == 3


async def test_exhausted_retries_produce_failed_enrichment() -> None:
    """Exhausting all retry attempts produces FAILED_ENRICHMENT without storing user."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(max_attempts=3, base_delay=0.0)

    async with SimulatedProfileClient(
        latency=0.0,
        transient_failures={"always_flaky": 5},
    ) as client:
        service = UserService(repository, client, config)
        outcome = await service.onboard_one(
            {"username": "always_flaky", "age": 25},
            0,
        )

        assert outcome.status == OnboardingStatus.FAILED_ENRICHMENT
        assert outcome.user_id is None
        assert outcome.attempts_used == 3
        assert outcome.error_message is not None
        assert client.total_calls == 3
        assert await service.list_active() == []


async def test_permanent_failure_not_retried() -> None:
    """Permanent errors fail immediately on attempt 1 without retrying."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(max_attempts=4, base_delay=0.0)

    async with SimulatedProfileClient(
        latency=0.0,
        permanent_users={"blocked"},
    ) as client:
        service = UserService(repository, client, config)
        outcome = await service.onboard_one(
            {"username": "blocked", "age": 25},
            0,
        )

        assert outcome.status == OnboardingStatus.FAILED_ENRICHMENT
        assert outcome.user_id is None
        assert outcome.attempts_used == 1
        assert client.total_calls == 1


async def test_slow_record_times_out_while_others_unaffected() -> None:
    """A record exceeding per_item_timeout returns TIMED_OUT; siblings still succeed."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(
        max_concurrency=3,
        per_item_timeout=0.02,
        max_attempts=1,
        base_delay=0.0,
    )
    records: list[dict[str, object]] = [
        {"username": "fast_one", "age": 22},
        {"username": "slow_one", "age": 23},
        {"username": "fast_two", "age": 24},
    ]

    async with SlowGateClient(slow_username="slow_one") as client:
        service = UserService(repository, client, config)
        outcomes = await service.onboard_many(records)

        assert outcomes[0].status == OnboardingStatus.CREATED
        assert outcomes[1].status == OnboardingStatus.TIMED_OUT
        assert outcomes[2].status == OnboardingStatus.CREATED
        assert client.current_in_flight == 0
        assert [u.username for u in await service.list_active()] == [
            "fast_one",
            "fast_two",
        ]


async def test_cancellation_of_onboard_many_leaves_no_pending_tasks_and_closes_client() -> None:
    """Cancelling an active onboard_many batch cancels children and closes the client."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config(max_concurrency=2, per_item_timeout=5.0, max_attempts=1)
    records: list[dict[str, object]] = [
        {"username": f"cancel_user_{i}", "age": 22}
        for i in range(4)
    ]

    client = CancellableGateClient(signal_at_in_flight=2)
    baseline_tasks = set(asyncio.all_tasks())

    async def run_batch() -> None:
        async with client:
            service = UserService(repository, client, config)
            await service.onboard_many(records)

    batch_task = asyncio.create_task(run_batch())

    async with asyncio.timeout(1.0):
        await client.in_flight_ready.wait()

    batch_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await batch_task

    await asyncio.sleep(0)

    assert client.cancelled_calls == 2
    assert client.current_in_flight == 0

    remaining_tasks = {
        task
        for task in asyncio.all_tasks() - baseline_tasks
        if not task.done()
    }
    assert remaining_tasks == set()

    with pytest.raises(RuntimeError, match="closed"):
        await client.fetch_profile("after_cancel")


async def test_client_close_idempotent_and_runs_when_body_raises() -> None:
    """Client closes on exception inside async with and allows repeated close calls."""
    client = SimulatedProfileClient(latency=0.0)

    with pytest.raises(RuntimeError, match="unopened|closed"):
        await client.fetch_profile("before_open")

    with pytest.raises(ValueError, match="boom"):
        async with client:
            profile = await client.fetch_profile("inside_open")
            assert profile["username"] == "inside_open"
            raise ValueError("boom")

    with pytest.raises(RuntimeError, match="closed"):
        await client.fetch_profile("after_exception")

    await client.close()
    await client.close()

    with pytest.raises(RuntimeError, match="closed"):
        await client.fetch_profile("still_closed")


async def test_repository_isolation_between_instances() -> None:
    """Separate repository instances do not share state, and returned models are deep-copied."""
    repo_a = InMemoryAsyncUserRepository(latency=0.0)
    repo_b = InMemoryAsyncUserRepository(latency=0.0)

    saved_a = await repo_a.add(User(id=0, username="alice", age=25))
    assert saved_a.id == 1

    assert await repo_b.find_by_username("alice") is None
    assert await repo_b.list_active() == []

    saved_b = await repo_b.add(User(id=0, username="alice", age=30))
    assert saved_b.id == 1

    saved_a.username = "mutated"
    saved_a.active = False

    stored_a = await repo_a.get_by_id(1)
    assert stored_a.username == "alice"
    assert stored_a.active is True


async def test_repeated_deactivation_unknown_ids_and_active_filtering() -> None:
    """Deactivation is idempotent, unknown IDs raise UserNotFoundError, and list_active filters."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config()

    async with SimulatedProfileClient(latency=0.0) as client:
        service = UserService(repository, client, config)
        await service.onboard_many(
            [
                {"username": "alice", "age": 25},
                {"username": "bob", "age": 26},
            ]
        )

        first_deact = await service.deactivate(1)
        second_deact = await service.deactivate(1)
        assert first_deact.active is False
        assert second_deact.active is False

        active_users = await service.list_active()
        assert [u.username for u in active_users] == ["bob"]

        with pytest.raises(UserNotFoundError):
            await service.get(9999)

        with pytest.raises(UserNotFoundError):
            await service.deactivate(9999)


async def test_stream_active_users_batching_snapshot_and_early_exit() -> None:
    """stream_active_users yields active snapshot batches and closes cleanly on early exit."""
    repository = InMemoryAsyncUserRepository(latency=0.0)
    config = make_config()

    async with SimulatedProfileClient(latency=0.0) as client:
        service = UserService(repository, client, config)
        await service.onboard_many(
            [
                {"username": f"user_{i}", "age": 20 + i}
                for i in range(5)
            ]
        )
        await service.deactivate(3)

        batches: list[list[str]] = []
        async with aclosing(service.stream_active_users(batch_size=2)) as stream:
            async for batch in stream:
                batches.append([u.username for u in batch])

        assert batches == [["user_0", "user_1"], ["user_3", "user_4"]]

        # Snapshot isolation: deactivating user_4 mid-stream does not alter remaining yield.
        snapshot_batches: list[list[str]] = []
        async with aclosing(service.stream_active_users(batch_size=2)) as stream:
            async for batch in stream:
                snapshot_batches.append([u.username for u in batch])
                if len(snapshot_batches) == 1:
                    await service.deactivate(5)

        assert snapshot_batches == [["user_0", "user_1"], ["user_3", "user_4"]]

        # Early exit closes the async generator cleanly.
        early_batches: list[list[str]] = []
        stream_gen = service.stream_active_users(batch_size=1)
        async with aclosing(stream_gen) as stream:
            async for batch in stream:
                early_batches.append([u.username for u in batch])
                break

        assert early_batches == [["user_0"]]
        with pytest.raises(StopAsyncIteration):
            await anext(stream_gen)

        for invalid_size in (0, -1, True):
            with pytest.raises(ValueError, match="positive integer"):
                async with aclosing(
                    service.stream_active_users(batch_size=invalid_size)
                ) as invalid_stream:
                    async for _ in invalid_stream:
                        pass


async def test_retry_async_rejects_invalid_parameters() -> None:
    """retry_async validates max_attempts and base_delay before executing."""
    async def noop() -> str:
        return "ok"

    with pytest.raises(ValueError, match="max_attempts"):
        await retry_async(noop, max_attempts=0, base_delay=0.0, retryable_errors=(RuntimeError,))

    with pytest.raises(ValueError, match="base_delay"):
        await retry_async(noop, max_attempts=1, base_delay=-0.1, retryable_errors=(RuntimeError,))


def test_onboarding_config_is_frozen_and_validated() -> None:
    """OnboardingConfig enforces bounds and rejects mutation."""
    config = make_config()

    with pytest.raises(ValidationError):
        config.max_concurrency = 10

    with pytest.raises(ValidationError):
        OnboardingConfig(max_concurrency=0)

    with pytest.raises(ValidationError):
        OnboardingConfig(per_item_timeout=0.0)
