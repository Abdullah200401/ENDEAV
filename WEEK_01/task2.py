# class BaseService:
#     def log(self, msg):
#         print(f"LOG: {msg}")


# class InMemoryUserRepository:
#     def __init__(self):
#         self.users = []

#     def save(self, user):
#         self.users.append(user)

#     def find_all(self):
#         return self.users


# class UserService(BaseService):
#     def __init__(self, repo):
#         self.repo = repo

#     def add_user(self, name):
#         if not name or name in self.repo.find_all():
#             self.log(f"Could not add '{name}'")
#             return

#         self.repo.save(name)
#         self.log(f"Added '{name}'")

# repo = InMemoryUserRepository()
# service = UserService(repo)

# service.add_user("Ali")
# service.add_user("Ali")
# service.add_user("Ahmed")
# service.add_user("Ahmed")
# service.add_user("")

# print(repo.find_all())








from dataclasses import dataclass, field
from datetime import datetime, timezone


class TimestampMixin:
    """Narrow reusable behavior: knows how to report its creation time."""

    def age_in_seconds(self) -> float:
        return (datetime.now(timezone.utc) - self.created_at).total_seconds()


@dataclass
class Note(TimestampMixin):
    text: str
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class Task(TimestampMixin):
    title: str
    done: bool = False
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


note = Note(text="Buy milk")
task = Task(title="Write tests")

print(note.created_at, note.age_in_seconds())
print(task.created_at, task.age_in_seconds())