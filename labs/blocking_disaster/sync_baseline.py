
import time
import argparse


def database_call(call_id: int) -> str:
    """Simulate one blocking database call."""
    time.sleep(1)
    return f"Call {call_id} completed"


def run_calls(number_of_calls: int) -> tuple[float, list[str]]:
    """Execute database calls sequentially and measure total time."""
    results: list[str] = []

    start_time: float = time.perf_counter()

    for call_id in range(1, number_of_calls + 1):
        results.append(database_call(call_id))

    total_time: float = time.perf_counter() - start_time

    return total_time, results


def main() -> None:
    """Run the synchronous database simulation."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=5)
    args = parser.parse_args()

    total_time, results = run_calls(args.n)

    print("\nSYNC BASELINE RESULTS")
    print(f"Number of calls: {len(results)}")
    print(f"Total time: {total_time:.3f} seconds")


if __name__ == "__main__":
    main()
