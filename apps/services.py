
import asyncio
import logging

from collections.abc import AsyncGenerator

from pydantic import ValidationError

from .clients import SimulatedProfileClient
from .concurrency import retry_async
from .errors import (
    DuplicateUsernameError,
    PermanentServiceError,
    RetriesExhaustedError,
    TransientServiceError,
    UserNotFoundError,
)
from .models import (
    OnboardingConfig,
    OnboardingOutcome,
    OnboardingStatus,
    User,
    UserInput,
)
from .repositories import InMemoryAsyncUserRepository


class BaseService:
    """Provide shared application logging."""

    def __init__(self) -> None:
        self.logger = logging.getLogger(
            self.__class__.__name__
        )


class UserService(BaseService):
    """Coordinate user onboarding and repository operations."""

    def __init__(
        self,
        repository: InMemoryAsyncUserRepository,
        client: SimulatedProfileClient,
        config: OnboardingConfig,
    ) -> None:
        super().__init__()

        self.repository = repository
        self.client = client
        self.config = config

    async def onboard_one(
        self,
        raw: dict[str, object],
        index: int,
    ) -> OnboardingOutcome:
        """Validate, enrich and create one user."""

        try:
            validated = UserInput.model_validate(raw)

        except ValidationError as error:
            self.logger.info(
                "Input %s rejected: %s",
                index,
                error,
            )

            return OnboardingOutcome(
                input_index=index,
                status=OnboardingStatus.REJECTED_INVALID,
                error_message=str(error),
            )

        username = validated.username

        # Step 1: Duplicate pre-check.
        existing = await self.repository.find_by_username(
            username
        )

        if existing is not None:
            return OnboardingOutcome(
                input_index=index,
                status=OnboardingStatus.REJECTED_DUPLICATE,
                error_message=f"{username} already exists",
            )

        attempts = 0

        try:
            # Step 2: Enrichment with retries inside timeout.
            async with asyncio.timeout(
                self.config.per_item_timeout
            ):
                profile, attempts = await retry_async(
                    lambda: self.client.fetch_profile(username),
                    max_attempts=self.config.max_attempts,
                    base_delay=self.config.base_delay,
                    retryable_errors=(TransientServiceError,),
                )

        except TimeoutError:
            self.logger.warning(
                "Enrichment timed out for %s",
                username,
            )

            return OnboardingOutcome(
                input_index=index,
                status=OnboardingStatus.TIMED_OUT,
                error_message="Profile enrichment timed out",
                attempts_used=attempts,
            )

        except RetriesExhaustedError as error:
            self.logger.warning(
                "Retries exhausted for %s",
                username,
            )

            return OnboardingOutcome(
                input_index=index,
                status=OnboardingStatus.FAILED_ENRICHMENT,
                error_message=str(error),
                attempts_used=error.attempts,
            )

        except PermanentServiceError as error:
            self.logger.warning(
                "Permanent enrichment failure for %s",
                username,
            )

            return OnboardingOutcome(
                input_index=index,
                status=OnboardingStatus.FAILED_ENRICHMENT,
                error_message=str(error),
                attempts_used=1,
            )

        # Step 3: Construct user and save.
        user = User(
            id=0,
            username=username,
            age=validated.age,
            profile=profile,
        )

        try:
            saved_user = await self.repository.add(user)

        except DuplicateUsernameError as error:
            # The pre-check is only an optimization.
            # The repository is the final authority.
            return OnboardingOutcome(
                input_index=index,
                status=OnboardingStatus.REJECTED_DUPLICATE,
                error_message=str(error),
                attempts_used=attempts,
            )

        self.logger.info(
            "User created: %s",
            saved_user.username,
        )

        return OnboardingOutcome(
            input_index=index,
            status=OnboardingStatus.CREATED,
            user_id=saved_user.id,
            attempts_used=attempts,
        )

    async def onboard_many(
        self,
        raws: list[dict[str, object]],
    ) -> list[OnboardingOutcome]:
        """Onboard multiple users with bounded concurrency."""

        semaphore = asyncio.Semaphore(
            self.config.max_concurrency
        )

        async def bounded_onboard(
            raw: dict[str, object],
            index: int,
        ) -> OnboardingOutcome:
            """Run one onboarding operation inside the semaphore."""

            async with semaphore:
                return await self.onboard_one(raw, index)

        tasks: list[asyncio.Task[OnboardingOutcome]] = []

        async with asyncio.TaskGroup() as group:

            for index, raw in enumerate(raws):
                task = group.create_task(
                    bounded_onboard(raw, index)
                )

                tasks.append(task)

        # Task creation order equals input order.
        return [task.result() for task in tasks]

    async def get(self, user_id: int) -> User:
        """Retrieve one user."""
        return await self.repository.get_by_id(user_id)

    async def list_active(self) -> list[User]:
        """List all active users."""
        return await self.repository.list_active()

    async def deactivate(self, user_id: int) -> User:
        """Deactivate a user."""
        return await self.repository.deactivate(user_id)

    async def stream_active_users(
        self,
        batch_size: int,
    ) -> AsyncGenerator[list[User], None]:
        """Yield active users in batches from a snapshot."""

        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or batch_size < 1
        ):
            raise ValueError(
                "batch_size must be a positive integer"
            )

        # Fetch a snapshot so changes during streaming
        # do not alter the current iteration.
        snapshot = await self.repository.list_active()

        for start in range(0, len(snapshot), batch_size):
            yield snapshot[start:start + batch_size]
