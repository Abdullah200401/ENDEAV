
class AppError(Exception):
    """Base exception for the application."""


class UserNotFoundError(AppError):
    """Raised when a requested user does not exist."""


class TransientServiceError(AppError):
    """Raised for temporary external service failures."""


class DuplicateUsernameError(AppError):
    """Raised when a username already exists."""


class PermanentServiceError(AppError):
    """Raised for non-retryable external service failures."""


class RetriesExhaustedError(AppError):
    """Raised when all retry attempts have failed."""

    def __init__(self, attempts: int) -> None:
        self.attempts = attempts
        super().__init__(
            f"All {attempts} retry attempts were exhausted"
        )
