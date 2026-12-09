
import asyncio
import time
import argparse


async def database_call(call_id: int) -> str:
    """Simulate one non-blocking asynchronous database call."""
    await asyncio.sleep(1)
    return f"Call {call_id} completed"


async def run_calls(number_of_calls: int) -> tuple[float, list[str]]:
    """Execute database calls concurrently and measure total time."""
    start_time: float = time.perf_counter()

    results: list[str] = await asyncio.gather(
        *[
            database_call(call_id)
            for call_id in range(1, number_of_calls + 1)
        ]
    )

    total_time: float = time.perf_counter() - start_time

    return total_time, results


async def main() -> None:
    """Run the asynchronous database simulation."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=5)
    args = parser.parse_args()

    total_time, results = await run_calls(args.n)

    print("\nASYNC GATHER RESULTS")
    print(f"Number of calls: {len(results)}")
    print(f"Total time: {total_time:.3f} seconds")


if __name__ == "__main__":
    asyncio.run(main())
