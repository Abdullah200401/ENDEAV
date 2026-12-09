
import asyncio
import time
import argparse


def blocking_database_call(call_id: int) -> str:
    """Simulate a blocking database call."""
    time.sleep(1)
    return f"Call {call_id} completed"


async def database_call(call_id: int) -> str:
    """Offload blocking database work to a separate thread."""
    return await asyncio.to_thread(
        blocking_database_call,
        call_id
    )


async def heartbeat(
    gaps: list[float],
    stop_event: asyncio.Event
) -> None:
    """Record the time gap between heartbeat ticks."""
    previous_tick: float = time.perf_counter()

    while not stop_event.is_set():
        await asyncio.sleep(0.1)

        current_tick: float = time.perf_counter()
        gaps.append(current_tick - previous_tick)
        previous_tick = current_tick


async def run_calls(
    number_of_calls: int
) -> tuple[float, float, list[str]]:
    """Run blocking calls in threads alongside a heartbeat."""
    gaps: list[float] = []
    stop_event = asyncio.Event()

    heartbeat_task = asyncio.create_task(
        heartbeat(gaps, stop_event)
    )

    start_time: float = time.perf_counter()

    results: list[str] = await asyncio.gather(
        *[
            database_call(call_id)
            for call_id in range(1, number_of_calls + 1)
        ]
    )

    total_time: float = time.perf_counter() - start_time

    await asyncio.sleep(0)

    stop_event.set()
    await heartbeat_task

    max_gap: float = max(gaps, default=0.0)

    return total_time, max_gap, results


async def main() -> None:
    """Run the thread-offloading experiment."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=5)
    args = parser.parse_args()

    total_time, max_gap, results = await run_calls(args.n)

    print("\nTO THREAD FIX RESULTS")
    print(f"Number of calls: {len(results)}")
    print(f"Total time: {total_time:.3f} seconds")
    print(f"Maximum heartbeat gap: {max_gap:.3f} seconds")


if __name__ == "__main__":
    asyncio.run(main())
