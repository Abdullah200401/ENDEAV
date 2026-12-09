
import asyncio
import time
from collections.abc import Coroutine
from typing import Any


# One clock for the entire program.
PROGRAM_START: float = time.perf_counter()

# Strong references for background tasks.
background_tasks: set[asyncio.Task[Any]] = set()


def timestamp() -> float:
    """Return elapsed time since the program started."""
    return time.perf_counter() - PROGRAM_START


async def step(name: str, delay: float) -> str:
    """Simulate a step and log its start and completion timestamps."""
    print(f"+{timestamp():.2f}s start {name}")

    await asyncio.sleep(delay)

    print(f"+{timestamp():.2f}s end   {name}")

    return f"{name} completed"


# ============================================================
# PREDICTIONS - Commit these before running the experiment.
# ============================================================

# A. Sequential await:
# Expected completion order: A -> B -> C
# Expected total time: 0.6 seconds

# B. asyncio.gather:
# Expected completion order: C -> B -> A
# Expected total time: 0.3 seconds

# C. asyncio.create_task:
# Create all three tasks before awaiting them.
# Expected completion order: C -> B -> A
# Expected total time: 0.3 seconds

# D. asyncio.TaskGroup:
# Schedule all three tasks inside the group.
# Expected completion order: C -> B -> A
# Expected total time: 0.3 seconds


async def sequential_await() -> float:
    """Execute three steps sequentially."""
    print("\n========== SEQUENTIAL AWAIT ==========")

    start = time.perf_counter()

    await step("A", 0.3)
    await step("B", 0.2)
    await step("C", 0.1)

    total = time.perf_counter() - start

    print(f"Sequential total: {total:.3f}s")
    return total


async def using_gather() -> float:
    """Execute three coroutines concurrently using gather."""
    print("\n========== ASYNCIO GATHER ==========")

    start = time.perf_counter()

    await asyncio.gather(
        step("A", 0.3),
        step("B", 0.2),
        step("C", 0.1),
    )

    total = time.perf_counter() - start

    print(f"Gather total: {total:.3f}s")
    return total


async def using_create_task() -> float:
    """Create all tasks first, then await each task."""
    print("\n========== CREATE TASK ==========")

    start = time.perf_counter()

    task_a = asyncio.create_task(step("A", 0.3))
    task_b = asyncio.create_task(step("B", 0.2))
    task_c = asyncio.create_task(step("C", 0.1))

    # All three tasks are already scheduled.
    # Awaiting them in this order does not make their work sequential.
    await task_a
    await task_b
    await task_c

    total = time.perf_counter() - start

    print(f"Create_task total: {total:.3f}s")
    return total


async def using_task_group() -> float:
    """Execute three tasks using asyncio.TaskGroup."""
    print("\n========== ASYNCIO TASKGROUP ==========")

    start = time.perf_counter()

    async with asyncio.TaskGroup() as group:
        group.create_task(step("A", 0.3))
        group.create_task(step("B", 0.2))
        group.create_task(step("C", 0.1))

    # Exiting the TaskGroup waits for all tasks.
    total = time.perf_counter() - start

    print(f"TaskGroup total: {total:.3f}s")
    return total


# ============================================================
# BACKGROUND TASK MANAGEMENT
# ============================================================

def create_background_task(
    coroutine: Coroutine[Any, Any, Any]
) -> asyncio.Task[Any]:
    """Create and retain a background task."""
    task = asyncio.create_task(coroutine)

    # Keep a strong reference to prevent premature garbage collection.
    background_tasks.add(task)

    # Remove the reference once the task completes.
    task.add_done_callback(background_tasks.discard)

    return task


async def background_demo() -> None:
    """Demonstrate safe background task management."""
    print("\n========== BACKGROUND TASK DEMO ==========")

    task = create_background_task(step("Background", 0.1))

    await task

    print(f"Remaining background tasks: {len(background_tasks)}")


async def main() -> None:
    """Run all four scheduling strategies."""
    results: list[tuple[str, float]] = []

    results.append(("Sequential", await sequential_await()))
    results.append(("Gather", await using_gather()))
    results.append(("Create_task", await using_create_task()))
    results.append(("TaskGroup", await using_task_group()))

    await background_demo()

    print("\n========== FINAL SUMMARY ==========")

    for strategy, total in results:
        print(f"{strategy:15} : {total:.3f}s")


if __name__ == "__main__":
    asyncio.run(main())
