import asyncio
import random
from dataclasses import dataclass

MAX_INFLIGHT, TIMEOUT_S, MAX_ATTEMPTS, BASE_BACKOFF = 8, 0.5, 3, 0.05


class TransientServiceError(Exception):
    pass


class UnexpectedBugError(Exception):
    pass


@dataclass
class Tracker:
    inflight: int = 0
    peak: int = 0
    cancelled: list[int] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.cancelled is None:
            self.cancelled = []


async def run_job(job_id: int, sem: asyncio.Semaphore, tr: Tracker, poison: int | None = None) -> str:
    rng = random.Random(job_id)
    hangs = rng.random() < 0.05
    fail_on_first_n = 2 if rng.random() < 0.15 else 0
    async with sem:
        tr.inflight += 1
        tr.peak = max(tr.peak, tr.inflight)
        if tr.peak > MAX_INFLIGHT:
            raise AssertionError(f"Peak {tr.peak} exceeded {MAX_INFLIGHT}")
        try:
            for attempt in range(1, MAX_ATTEMPTS + 1):
                try:
                    async with asyncio.timeout(TIMEOUT_S):
                        if poison == job_id:
                            await asyncio.sleep(0.05)
                            raise UnexpectedBugError(f"boom on job {job_id}")
                        if hangs:
                            await asyncio.sleep(TIMEOUT_S + 0.5)
                        await asyncio.sleep(rng.uniform(0.02, 0.15))
                        if attempt <= fail_on_first_n:
                            raise TransientServiceError(f"transient {attempt}")
                        return "retried-then-succeeded" if attempt > 1 else "succeeded"
                except TransientServiceError:
                    if attempt == MAX_ATTEMPTS:
                        return "failed"
                    await asyncio.sleep(BASE_BACKOFF * (2 ** (attempt - 1)))
                except TimeoutError:
                    return "timed out"
        except asyncio.CancelledError:
            tr.cancelled.append(job_id)
            raise
        finally:
            tr.inflight -= 1
    return "failed"


def summarize(label: str, results: list[object], tr: Tracker) -> None:
    counts = {k: 0 for k in ("succeeded", "retried-then-succeeded", "failed", "timed out", "error")}
    for r in results:
        counts[r if isinstance(r, str) and r in counts else "error"] += 1
    print(f"[{label}] peak={tr.peak} inflight={tr.inflight} | {counts}")


async def fanout_gather(n: int = 40) -> tuple[list[object], Tracker]:
    sem, tr = asyncio.Semaphore(MAX_INFLIGHT), Tracker()
    res = await asyncio.gather(*(run_job(i, sem, tr) for i in range(n)), return_exceptions=True)
    return list(res), tr


async def fanout_taskgroup(n: int = 40, poison: int | None = None) -> tuple[list[object], Tracker]:
    sem, tr = asyncio.Semaphore(MAX_INFLIGHT), Tracker()
    out: list[object] = [None] * n

    async def worker(i: int) -> None:
        out[i] = await run_job(i, sem, tr, poison=poison)

    try:
        async with asyncio.TaskGroup() as tg:
            for i in range(n):
                tg.create_task(worker(i), name=f"job-{i}")
    except* UnexpectedBugError as eg:
        print(f"[taskgroup-error] caught {len(eg.exceptions)} bug(s); cancelled siblings={sorted(tr.cancelled)}")
    return out, tr


async def demo_outer_cancellation() -> None:
    sem, tr = asyncio.Semaphore(MAX_INFLIGHT), Tracker()
    try:
        async with asyncio.timeout(0.12):
            await asyncio.gather(*(run_job(i, sem, tr) for i in range(40)))
    except TimeoutError:
        await asyncio.sleep(0)
        print(f"[outer-cancel] cleaned up; inflight={tr.inflight}, cancelled_jobs={len(tr.cancelled)}")


async def main() -> None:
    r_g, t_g = await fanout_gather(40)
    summarize("gather", r_g, t_g)
    r_tg, t_tg = await fanout_taskgroup(40)
    summarize("taskgroup", r_tg, t_tg)
    await fanout_taskgroup(40, poison=3)
    await demo_outer_cancellation()


if __name__ == "__main__":
    asyncio.run(main())