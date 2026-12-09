
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator


Username = Annotated[
    str,
    Field(min_length=3, max_length=30)
]

Age = Annotated[
    int,
    Field(strict=True, ge=18, le=120)
]


class UserInput(BaseModel):
    """Validate and normalize incoming user information."""

    username: Username
    age: Age

    @field_validator("username", mode="before")
    @classmethod
    def normalize_username(cls, value: object) -> object:
        """Trim whitespace and convert username to lowercase."""

        if isinstance(value, str):
            return value.strip().lower()

        return value


class User(BaseModel):
    """Represent a stored user."""

    id: int
    username: str
    age: int
    active: bool = True
    profile: dict[str, str] | None = None
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )


class OnboardingStatus(str, Enum):
    """Possible onboarding outcomes."""

    CREATED = "created"
    REJECTED_INVALID = "rejected_invalid"
    REJECTED_DUPLICATE = "rejected_duplicate"
    FAILED_ENRICHMENT = "failed_enrichment"
    TIMED_OUT = "timed_out"


@dataclass(frozen=True)
class OnboardingOutcome:
    """Immutable result of one onboarding operation."""

    input_index: int
    status: OnboardingStatus
    user_id: int | None = None
    error_message: str | None = None
    attempts_used: int = 0


class OnboardingConfig(BaseModel):
    """Validated and immutable application configuration."""

    model_config = ConfigDict(frozen=True)

    max_concurrency: Annotated[
        int,
        Field(strict=True, ge=1)
    ] = 5

    per_item_timeout: Annotated[
        float,
        Field(gt=0)
    ] = 2.0

    max_attempts: Annotated[
        int,
        Field(strict=True, ge=1)
    ] = 3

    base_delay: Annotated[
        float,
        Field(ge=0)
    ] = 0.05
