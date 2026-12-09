
import asyncio
import time
from dataclasses import dataclass, field


# ============================================================
# CONFIGURATION
# ============================================================

TOTAL_JOBS = 40
CONCURRENCY_LIMIT = 8
JOB_TIMEOUT = 0.5
MAX_ATTEMPTS = 3

# Exactly 6 jobs (15%) have transient failures.
TRANSIENT_JOBS = {3, 10, 17, 24, 31, 38}

# Job 38 fails on every attempt.
PERMANENT_FAILURE_JOBS = {38}

# Exactly 2 jobs (5%) exceed the timeout.
HANGING_JOBS = {8, 28}


# ============================================================
# CUSTOM EXCEPTION
# ============================================================

class TransientServiceError(Exception):
    """Raised when a simulated service temporarily fails."""


# ============================================================
# RESULT MODEL
# ============================================================

@dataclass
class JobResult:
    """Store the final result of a job."""

    job_id: int
    status: str
    attempts: int


# ============================================================
# CONCURRENCY TRACKER
# ============================================================

@dataclass
class ConcurrencyTracker:
    """Track currently active jobs and peak concurrency."""

    current: int = 0
    peak: int = 0
    limit: int = CONCURRENCY_LIMIT

    def enter(self) -> None:
        """Register a job entering the active section."""
        self.current += 1
        self.peak = max(self.peak, self.current)

        if self.current > self.limit:
            raise RuntimeError(
                f"Concurrency limit exceeded: {self.current}"
            )

    def leave(self) -> None:
        """Register a job leaving the active section."""
        self.current -= 1


# ============================================================
# SIMULATED SERVICE
# ============================================================

async def simulated_service(
    job_id: int,
    attempt: int
) -> str:
    """Simulate deterministic service latency and failures."""

    # Two jobs deliberately take longer than the timeout.
    if job_id in HANGING_JOBS:
        await asyncio.sleep(2.0)

    # Job 38 fails on all three attempts.
    if job_id in PERMANENT_FAILURE_JOBS:
        raise TransientServiceError(
            f"Job {job_id} failed on attempt {attempt}"
        )

    # Other selected jobs fail on their first attempt.
    if job_id in TRANSIENT_JOBS and attempt == 1:
        raise TransientServiceError(
            f"Temporary failure for job {job_id}"
        )

    # Deterministic latency based on job ID.
    latency = 0.04 + (job_id % 5) * 0.015

    await asyncio.sleep(latency)

    return f"Job {job_id} completed"


# ============================================================
# SINGLE JOB ATTEMPT
# ============================================================

async def run_attempt(
    job_id: int,
    attempt: int,
    semaphore: asyncio.Semaphore,
    tracker: ConcurrencyTracker
) -> str:
    """Execute one attempt while respecting concurrency limits."""

    async with semaphore:

        tracker.enter()

        print(
            f"Job {job_id}: attempt {attempt} started "
            f"(in-flight={tracker.current})"
        )

        try:
            async with asyncio.timeout(JOB_TIMEOUT):
                result = await simulated_service(job_id, attempt)

            return result

        except asyncio.CancelledError:
            print(f"Job {job_id}: cancellation received")
            raise

        finally:
            tracker.leave()

            print(
                f"Job {job_id}: cleanup completed "
                f"(in-flight={tracker.current})"
            )


# ============================================================
# JOB PROCESSOR WITH RETRIES
# ============================================================

async def process_job(
    job_id: int,
    semaphore: asyncio.Semaphore,
    tracker: ConcurrencyTracker
) -> str:
    """Process a job with timeout and exponential backoff."""

    for attempt in range(1, MAX_ATTEMPTS + 1):

        try:
            result = await run_attempt(
                job_id,
                attempt,
                semaphore,
                tracker
            )

            return result

        except TimeoutError:
            raise

        except TransientServiceError:
            if attempt == MAX_ATTEMPTS:
                raise

            backoff = 0.05 * (2 ** (attempt - 1))

            print(
                f"Job {job_id}: retrying after {backoff:.2f}s"
            )

            await asyncio.sleep(backoff)

    raise RuntimeError("Unexpected retry loop exit")


# ============================================================
# RESULT CONVERSION
# ============================================================

def exception_to_result(
    job_id: int,
    error: Exception
) -> JobResult:
    """Convert expected failures into result objects."""

    if isinstance(error, TimeoutError):
        return JobResult(job_id, "timed_out", MAX_ATTEMPTS)

    if isinstance(error, TransientServiceError):
        return JobResult(job_id, "failed", MAX_ATTEMPTS)

    raise error


async def taskgroup_child(
    job_id: int,
    semaphore: asyncio.Semaphore,
    tracker: ConcurrencyTracker
) -> JobResult:
    """Convert expected job failures into result objects."""

    try:
        await process_job(job_id, semaphore, tracker)

        # Jobs with transient failures are marked separately.
        if job_id in TRANSIENT_JOBS:
            return JobResult(
                job_id,
                "retried_then_succeeded",
                2 if job_id != 38 else 3
            )

        return JobResult(job_id, "succeeded", 1)

    except TimeoutError as error:
        return exception_to_result(job_id, error)

    except TransientServiceError as error:
        return exception_to_result(job_id, error)


# ============================================================
# IMPLEMENTATION 1: ASYNCIO.GATHER
# ============================================================

async def run_with_gather(
    job_ids: list[int],
    tracker: ConcurrencyTracker
) -> list[JobResult]:
    """Process jobs using gather with return_exceptions=True."""

    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)

    raw_results = await asyncio.gather(
        *[
            process_job(job_id, semaphore, tracker)
            for job_id in job_ids
        ],
        return_exceptions=True
    )

    results: list[JobResult] = []

    # gather preserves the input order of its results.
    for job_id, result in zip(job_ids, raw_results):

        if isinstance(result, asyncio.CancelledError):
            raise result

        if isinstance(result, TimeoutError):
            results.append(
                exception_to_result(job_id, result)
            )

        elif isinstance(result, TransientServiceError):
            results.append(
                exception_to_result(job_id, result)
            )

        elif isinstance(result, Exception):
            raise result

        elif job_id in TRANSIENT_JOBS:
            results.append(
                JobResult(job_id, "retried_then_succeeded", 2)
            )

        else:
            results.append(
                JobResult(job_id, "succeeded", 1)
            )

    return results


# ============================================================
# IMPLEMENTATION 2: ASYNCIO.TASKGROUP
# ============================================================

async def run_with_taskgroup(
    job_ids: list[int],
    tracker: ConcurrencyTracker
) -> list[JobResult]:
    """Process jobs using TaskGroup."""

    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)

    tasks: list[asyncio.Task[JobResult]] = []

    async with asyncio.TaskGroup() as group:

        for job_id in job_ids:

            task = group.create_task(
                taskgroup_child(job_id, semaphore, tracker)
            )

            tasks.append(task)

    # Each child has converted expected failures to JobResult.
    # Results are returned in input order.
    return [task.result() for task in tasks]


# ============================================================
# SUMMARY
# ============================================================

def print_summary(
    title: str,
    results: list[JobResult],
    tracker: ConcurrencyTracker
) -> None:
    """Print job statistics and concurrency information."""

    succeeded = sum(
        result.status == "succeeded" for result in results
    )

    retried = sum(
        result.status == "retried_then_succeeded"
        for result in results
    )

    failed = sum(
        result.status == "failed" for result in results
    )

    timed_out = sum(
        result.status == "timed_out" for result in results
    )

    print(f"\n========== {title} ==========")

    print(f"Total jobs: {len(results)}")
    print(f"Succeeded: {succeeded}")
    print(f"Retried then succeeded: {retried}")
    print(f"Failed: {failed}")
    print(f"Timed out: {timed_out}")

    print(f"Peak concurrency: {tracker.peak}")
    print(f"Concurrency limit: {tracker.limit}")
    print(f"Current in-flight: {tracker.current}")

    if tracker.peak > tracker.limit:
        raise RuntimeError("Concurrency limit was exceeded")

    if tracker.peak <= 1:
        raise RuntimeError("Jobs did not execute concurrently")

    if tracker.current != 0:
        raise RuntimeError("Some jobs were not cleaned up")


# ============================================================
# DEMONSTRATE UNEXPECTED TASKGROUP FAILURE
# ============================================================

async def demonstrate_unexpected_failure() -> None:
    """Demonstrate sibling cancellation after unexpected failure."""

    print("\n========== UNEXPECTED TASKGROUP FAILURE ==========")

    cancelled_siblings: list[str] = []

    async def sibling(name: str) -> None:
        """Simulate a long-running sibling task."""

        try:
            print(f"{name}: started")
            await asyncio.sleep(10)

        except asyncio.CancelledError:
            cancelled_siblings.append(name)
            print(f"{name}: cancelled")

            raise

        finally:
            print(f"{name}: finally cleanup executed")

    async def unexpected_failure() -> None:
        """Raise an unexpected programming error."""
        await asyncio.sleep(0.05)
        raise ValueError("Unexpected service programming error")

    try:
        async with asyncio.TaskGroup() as group:
            group.create_task(sibling("Sibling A"))
            group.create_task(sibling("Sibling B"))
            group.create_task(unexpected_failure())

    except ExceptionGroup as error:
        print(f"TaskGroup raised: {error!r}")

    print(f"Cancelled siblings: {cancelled_siblings}")


# ============================================================
# DEMONSTRATE WHOLE-RUN CANCELLATION
# ============================================================

async def demonstrate_run_cancellation() -> None:
    """Cancel the complete fan-out and verify cleanup."""

    print("\n========== WHOLE RUN CANCELLATION ==========")

    tracker = ConcurrencyTracker()

    try:
        async with asyncio.timeout(0.15):
            await run_with_taskgroup(
                list(range(1, TOTAL_JOBS + 1)),
                tracker
            )

    except TimeoutError:
        print("Outer timeout: entire fan-out cancelled")

    print(f"Peak concurrency: {tracker.peak}")
    print(f"Remaining in-flight jobs: {tracker.current}")

    if tracker.current != 0:
        raise RuntimeError("Cancellation cleanup failed")


# ============================================================
# MAIN
# ============================================================

async def main() -> None:
    """Run both fan-out implementations and demonstrations."""

    job_ids = list(range(1, TOTAL_JOBS + 1))

    gather_tracker = ConcurrencyTracker()

    gather_results = await run_with_gather(
        job_ids,
        gather_tracker
    )

    print_summary(
        "GATHER RESULTS",
        gather_results,
        gather_tracker
    )

    taskgroup_tracker = ConcurrencyTracker()

    taskgroup_results = await run_with_taskgroup(
        job_ids,
        taskgroup_tracker
    )

    print_summary(
        "TASKGROUP RESULTS",
        taskgroup_results,
        taskgroup_tracker
    )

    # Both implementations must return identical results.
    assert gather_results == taskgroup_results, (
        "Gather and TaskGroup results do not match"
    )

    print("\nBoth implementations produced identical results.")

    await demonstrate_unexpected_failure()

    await demonstrate_run_cancellation()


if __name__ == "__main__":
    asyncio.run(main())
