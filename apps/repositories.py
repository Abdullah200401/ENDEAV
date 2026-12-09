
import asyncio

from .errors import (
    DuplicateUsernameError,
    UserNotFoundError,
)
from .models import User


class InMemoryAsyncUserRepository:
    """An asynchronous in-memory user repository."""

    def __init__(self, latency: float = 0.01) -> None:
        self.latency = latency

        # State belongs to this repository instance.
        self._users: dict[int, User] = {}
        self._next_id = 1

        self._lock = asyncio.Lock()

    async def add(self, user: User) -> User:
        """Add a user with atomic username uniqueness checking."""

        async with self._lock:

            # Simulate separate database lookup.
            await asyncio.sleep(self.latency)

            for existing in self._users.values():
                if existing.username == user.username:
                    raise DuplicateUsernameError(
                        f"{user.username} already exists"
                    )

            # Simulate database write.
            await asyncio.sleep(self.latency)

            assigned_user = user.model_copy(
                update={"id": self._next_id}
            )

            self._users[self._next_id] = assigned_user
            self._next_id += 1

            return assigned_user.model_copy(deep=True)

    async def find_by_username(
        self,
        username: str,
    ) -> User | None:
        """Find a user by normalized username."""

        await asyncio.sleep(self.latency)

        for user in self._users.values():
            if user.username == username:
                return user.model_copy(deep=True)

        return None

    async def get_by_id(self, user_id: int) -> User:
        """Retrieve a user by ID."""

        await asyncio.sleep(self.latency)

        user = self._users.get(user_id)

        if user is None:
            raise UserNotFoundError(
                f"User ID {user_id} not found"
            )

        return user.model_copy(deep=True)

    async def list_active(self) -> list[User]:
        """Return all active users."""

        await asyncio.sleep(self.latency)

        return [
            user.model_copy(deep=True)
            for user in self._users.values()
            if user.active
        ]

    async def deactivate(self, user_id: int) -> User:
        """Deactivate a user; repeated deactivation is safe."""

        async with self._lock:
            await asyncio.sleep(self.latency)

            user = self._users.get(user_id)

            if user is None:
                raise UserNotFoundError(
                    f"User ID {user_id} not found"
                )

            if user.active:
                updated_user = user.model_copy(
                    update={"active": False}
                )

                self._users[user_id] = updated_user

            return self._users[user_id].model_copy(deep=True)
