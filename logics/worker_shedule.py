def schedule_jobs(worker_count, durations):
    if worker_count < 1:
        raise ValueError("worker_count must be at least 1")

    for d in durations:
        if d < 0:
            raise ValueError("duration cannot be negative")

    if len(durations) == 0:
        return [], 0

    worker_free_time = []
    for i in range(worker_count):
        worker_free_time.append(0)

    schedule = []
    makespan = 0

    for d in durations:
        earliest_worker = 0
        for i in range(1, worker_count):
            if worker_free_time[i] < worker_free_time[earliest_worker]:
                earliest_worker = i

        start_time = worker_free_time[earliest_worker]
        finish_time = start_time + d
        worker_free_time[earliest_worker] = finish_time

        schedule.append((earliest_worker, start_time, finish_time))

        if finish_time > makespan:
            makespan = finish_time

    return schedule, makespan


if __name__ == "__main__":
    print(schedule_jobs(2, [3, 2, 2]))
    print(schedule_jobs(3, [1, 2]))
    print(schedule_jobs(2, []))