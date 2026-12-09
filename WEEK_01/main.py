
from dataclasses import dataclass
from typing import Annotated
from pydantic import BaseModel, Field, field_validator


class UserCreate(BaseModel):
    username: Annotated[str, Field(min_length=3, max_length=30)]
    age: Annotated[int, Field(ge=18, le=120, strict=True)]

    @field_validator("username")
    @classmethod
    def normalize_username(cls, v: object) -> object:
        return v.strip() if isinstance(v, str) else v


user_info = {"username": "Abdullah", "age": 30}

user1 = UserCreate(**user_info)

print(user1)


@dataclass
class User:
    id: int
    username: str
    age: int
    is_active: bool = True
user = User(
    id=1,
    username=user1.username,
    age=user1.age
)

print(user)
