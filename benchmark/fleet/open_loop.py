"""Fixed aggregate arrival schedule for nonblocking application event producers."""
import time


def validate(rows, rate, jobs):
    if (type(rows) is not int or not 2 <= rows <= 50000 or type(rate) is not int or not 0 <= rate <= 1000000
            or not 1 <= jobs <= 64 or rows * jobs > 200000 or (rate and rows * jobs > 120 * rate)):
        raise ValueError("invalid fleet dimensions or schedule longer than 120 seconds")


def generate(rows, rate, writers, *, clock=time.monotonic_ns, sleep=time.sleep):
    validate(rows, rate, len(writers))
    counts = [dict(planned=rows, attempted=0, sent=0, dropped=0, missed=0) for _ in writers]
    lateness, costs = [], []
    start = clock()
    for i in range(rows * len(writers)):
        seq, job = divmod(i, len(writers))
        record = counts[job]
        planned = start + (i * 10**9 // rate if rate else 0)
        now = clock()
        if now < planned:
            sleep((planned - now) / 1e9)
            now = clock()
        if rate:
            lateness.append(now - planned)
            if now - planned > max(10_000_000, 10**9 // rate):
                record["missed"] += 1
                continue
        sent = writers[job](seq)
        costs.append(clock() - now)
        record["attempted"] += 1
        record["sent" if sent else "dropped"] += 1
    elapsed = max(1, clock() - start)
    planned = rows * len(writers)
    attempts = len(costs)
    nominal = (planned - 1) * 10**9 // rate if rate else None
    within_rate = None if not rate else abs(elapsed - nominal) <= max(1_000_000, nominal // 20)

    def timing(samples):
        samples.sort()
        return {f"p{p}_ns": samples[(p * len(samples) - 1) // 100] if samples else None for p in (50, 95, 99)}

    return dict(jobs=counts, planned=planned, attempted=attempts, sent=sum(r["sent"] for r in counts),
                schedule_lag=timing(lateness), send_cost=timing(costs), duration_ns=elapsed,
                attempts_per_second=attempts * 1e9 / elapsed, schedule_within_tolerance=within_rate)
